// Package route resolves public capability names to dynamically ordered
// upstream candidates using ordered failover or Nginx smooth weighted
// round-robin (SWRR), combined with cooldown demotion and affinity-aware weight
// rebalancing.
package route

import (
	"cmp"
	"context"
	"log/slog"
	"slices"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/tsukisic/capgate/internal/call"
	"github.com/tsukisic/capgate/internal/config"
	"github.com/tsukisic/capgate/internal/metrics"
	"github.com/tsukisic/capgate/internal/pricing"
)

type Candidate struct {
	Upstream          config.Upstream
	Model             string
	Weight            int
	CooldownRemaining time.Duration
}

// Target identifies a specific (upstream, model) candidate for affinity hints.
type Target struct {
	Upstream string
	Model    string
}

type Capability struct {
	Kind       config.CapabilityKind
	Metadata   *config.CapabilityMetadata
	Price      pricing.Snapshot
	Routing    config.RoutingConfig
	Candidates []Candidate
}

type swrrState struct {
	mu      sync.Mutex
	current []int
}

type Router struct {
	capabilities map[string]Capability
	names        []string
	swrr         map[string]*swrrState
	cooldown     *CooldownTracker
}

func New(cfg config.Config) *Router {
	r := &Router{
		capabilities: make(map[string]Capability),
		swrr:         make(map[string]*swrrState),
		cooldown:     newCooldownTracker(nil, nil, nil),
	}
	upstreams := make(map[string]config.Upstream, len(cfg.Upstreams))
	for _, u := range cfg.Upstreams {
		upstreams[u.ID] = u
	}
	for _, cap := range cfg.Capabilities {
		r.names = append(r.names, cap.Name)
		capability := Capability{
			Kind:     cap.Kind,
			Metadata: cap.Metadata.Clone(),
			Price:    cap.Price.Snapshot(),
			Routing:  cap.Routing,
		}
		for _, c := range cap.Candidates {
			capability.Candidates = append(capability.Candidates, Candidate{
				Upstream: upstreams[c.Upstream],
				Model:    c.Model,
				Weight:   c.EffectiveWeight(),
			})
		}
		r.capabilities[cap.Name] = capability
		r.swrr[cap.Name] = &swrrState{current: make([]int, len(capability.Candidates))}
	}
	return r
}

// WithCooldown wires optional Redis-backed multi-instance cooldown sharing and
// Prometheus cooldown metrics into the router.
func (r *Router) WithCooldown(rdb *redis.Client, m *metrics.Metrics, log *slog.Logger) *Router {
	r.cooldown = newCooldownTracker(rdb, m, log)
	return r
}

func (r *Router) setNow(now func() time.Time) {
	r.cooldown.now = now
}

func (r *Router) Lookup(name string) (Capability, bool) {
	capability, ok := r.capabilities[name]
	capability.Metadata = capability.Metadata.Clone()
	capability.Candidates = slices.Clone(capability.Candidates)
	return capability, ok
}

func (r *Router) Names() []string { return slices.Clone(r.names) }

// Plan returns the ordered candidate list for one request, applying:
//  1. Cooldown demotion: healthy candidates precede cooling candidates (which
//     are ordered by shortest remaining cooldown as last-resort fallback).
//  2. Affinity pin: if hasPreferred is true and the preferred candidate is
//     healthy, it is placed first; under weighted routing, the pick is also
//     charged to that candidate's SWRR balance so subsequent new conversations
//     rebalance toward peer candidates.
//  3. Strategy selection: ordered failover or Nginx Smooth Weighted Round-Robin.
func (r *Router) Plan(ctx context.Context, name string, preferred Target, hasPreferred bool) ([]Candidate, bool) {
	capability, ok := r.capabilities[name]
	if !ok || len(capability.Candidates) == 0 {
		return nil, false
	}
	cands := capability.Candidates
	cdEnabled := capability.Routing.Cooldown.EffectiveEnabled()
	if len(cands) == 1 {
		out := slices.Clone(cands)
		if cdEnabled {
			out[0].CooldownRemaining = r.cooldown.Remaining(ctx, cands[0].Upstream.ID)
		}
		matched := hasPreferred && matchesTarget(cands[0], preferred) && out[0].CooldownRemaining == 0
		return out, matched
	}

	healthy := make([]int, 0, len(cands))
	type cooledIdx struct {
		idx int
		rem time.Duration
	}
	var cooling []cooledIdx
	for i, c := range cands {
		var rem time.Duration
		if cdEnabled {
			rem = r.cooldown.Remaining(ctx, c.Upstream.ID)
		}
		if rem > 0 {
			cooling = append(cooling, cooledIdx{idx: i, rem: rem})
		} else {
			healthy = append(healthy, i)
		}
	}
	slices.SortStableFunc(cooling, func(a, b cooledIdx) int {
		return cmp.Compare(a.rem, b.rem)
	})

	prefHealthy := -1
	if hasPreferred {
		for _, idx := range healthy {
			if matchesTarget(cands[idx], preferred) {
				prefHealthy = idx
				break
			}
		}
	}

	var orderedHealthy []int
	if len(healthy) > 0 {
		if capability.Routing.EffectiveStrategy() == config.RouteWeighted {
			orderedHealthy = r.scheduleWeighted(name, cands, healthy, prefHealthy)
		} else {
			orderedHealthy = scheduleOrdered(healthy, prefHealthy)
		}
	}

	out := make([]Candidate, 0, len(cands))
	for _, idx := range orderedHealthy {
		out = append(out, cands[idx])
	}
	for _, item := range cooling {
		c := cands[item.idx]
		c.CooldownRemaining = item.rem
		out = append(out, c)
	}
	return out, prefHealthy >= 0
}

// UpstreamCooldownRemaining reports remaining cooldown duration for upstream
// under capabilityName (0 if cooldown is disabled or upstream is healthy).
func (r *Router) UpstreamCooldownRemaining(ctx context.Context, capabilityName, upstreamID string) time.Duration {
	if r == nil || upstreamID == "" {
		return 0
	}
	capability, ok := r.capabilities[capabilityName]
	if !ok || !capability.Routing.Cooldown.EffectiveEnabled() {
		return 0
	}
	return r.cooldown.Remaining(ctx, upstreamID)
}

// ObserveAttempt updates per-upstream cooldown state after an upstream attempt finishes.
func (r *Router) ObserveAttempt(ctx context.Context, capabilityName string, attempt call.Attempt) {
	if r == nil || attempt.Upstream == "" {
		return
	}
	capability, ok := r.capabilities[capabilityName]
	if !ok || !capability.Routing.Cooldown.EffectiveEnabled() {
		return
	}
	if attempt.Status == call.StatusSucceeded {
		r.cooldown.RecordSuccess(ctx, attempt.Upstream)
		return
	}
	r.cooldown.RecordFailure(ctx, attempt.Upstream, attempt, capability.Routing.Cooldown)
}

func scheduleOrdered(healthy []int, prefHealthy int) []int {
	if prefHealthy < 0 {
		return healthy
	}
	out := make([]int, 0, len(healthy))
	out = append(out, prefHealthy)
	for _, idx := range healthy {
		if idx != prefHealthy {
			out = append(out, idx)
		}
	}
	return out
}

func (r *Router) scheduleWeighted(name string, cands []Candidate, healthy []int, prefHealthy int) []int {
	state := r.swrr[name]
	state.mu.Lock()
	defer state.mu.Unlock()

	totalWeight := 0
	for _, idx := range healthy {
		w := max(cands[idx].Weight, 1)
		state.current[idx] += w
		totalWeight += w
	}

	chosen := prefHealthy
	if chosen < 0 {
		chosen = healthy[0]
		for _, idx := range healthy[1:] {
			if state.current[idx] > state.current[chosen] {
				chosen = idx
			}
		}
	}
	state.current[chosen] -= totalWeight
	// Clamp negative balance caused by long sticky sessions so the pinned
	// candidate still recovers smoothly once the sticky conversation ends.
	if floor := -2 * totalWeight; state.current[chosen] < floor {
		state.current[chosen] = floor
	}

	// Build fallback order: chosen first, then remaining healthy candidates by
	// descending current weight (preserving config order on ties).
	rest := make([]int, 0, len(healthy)-1)
	for _, idx := range healthy {
		if idx != chosen {
			rest = append(rest, idx)
		}
	}
	slices.SortStableFunc(rest, func(a, b int) int {
		return cmp.Compare(state.current[b], state.current[a])
	})

	out := make([]int, 0, len(healthy))
	out = append(out, chosen)
	out = append(out, rest...)
	return out
}

func matchesTarget(c Candidate, t Target) bool {
	return t.Upstream != "" && t.Model != "" && c.Upstream.ID == t.Upstream && c.Model == t.Model
}
