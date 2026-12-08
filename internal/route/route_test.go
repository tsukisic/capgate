package route

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/tsukisic/capgate/internal/admission/redistest"
	"github.com/tsukisic/capgate/internal/call"
	"github.com/tsukisic/capgate/internal/config"
	"github.com/tsukisic/capgate/internal/metrics"
	"github.com/tsukisic/capgate/internal/protocol"
)

func testWeightedRouter(weights [2]int, cd config.CooldownConfig) (*Router, *time.Time, *metrics.Metrics) {
	now := time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)
	cfg := config.Config{
		Upstreams: []config.Upstream{
			{ID: "u1", BaseURL: "https://u1.test/v1", Protocol: protocol.ProtocolChat, MaxConcurrency: 4},
			{ID: "u2", BaseURL: "https://u2.test/v1", Protocol: protocol.ProtocolChat, MaxConcurrency: 4},
		},
		Capabilities: []config.Capability{
			{
				Name: "chat-pool",
				Kind: config.CapabilityChat,
				Routing: config.RoutingConfig{
					Strategy: config.RouteWeighted,
					Affinity: config.AffinityWithinTurn,
					Cooldown: cd,
				},
				Candidates: []config.Candidate{
					{Upstream: "u1", Model: "m1", Weight: weights[0]},
					{Upstream: "u2", Model: "m2", Weight: weights[1]},
				},
			},
		},
	}
	m := metrics.New()
	r := New(cfg).WithCooldown(nil, m, nil)
	r.setNow(func() time.Time { return now })
	return r, &now, m
}

func TestSmoothWeightedRoundRobinSequence(t *testing.T) {
	r, _, _ := testWeightedRouter([2]int{3, 1}, config.CooldownConfig{})
	ctx := context.Background()

	var seq []string
	for range 8 {
		cands, matched := r.Plan(ctx, "chat-pool", Target{}, false)
		if matched || len(cands) != 2 {
			t.Fatalf("unexpected plan: cands=%v matched=%v", cands, matched)
		}
		seq = append(seq, cands[0].Upstream.ID)
	}
	// Smooth WRR with weights 3:1 yields u1, u1, u2, u1 (never u1, u1, u1, u2).
	want := "u1,u1,u2,u1,u1,u1,u2,u1"
	if got := strings.Join(seq, ","); got != want {
		t.Fatalf("SWRR sequence = %s, want %s", got, want)
	}
}

func TestWeightedAffinityRebalancesNewConversations(t *testing.T) {
	r, _, _ := testWeightedRouter([2]int{1, 1}, config.CooldownConfig{})
	ctx := context.Background()

	// Sticky conversation pins u1 for 3 consecutive turns.
	for range 3 {
		cands, matched := r.Plan(ctx, "chat-pool", Target{Upstream: "u1", Model: "m1"}, true)
		if !matched || cands[0].Upstream.ID != "u1" {
			t.Fatalf("expected sticky u1, got %+v matched=%v", cands, matched)
		}
	}

	// Subsequent new conversations must rebalance toward u2 first.
	var newPicks []string
	for range 3 {
		cands, matched := r.Plan(ctx, "chat-pool", Target{}, false)
		if matched {
			t.Fatal("unpinned request should not report affinity match")
		}
		newPicks = append(newPicks, cands[0].Upstream.ID)
	}
	if newPicks[0] != "u2" || newPicks[1] != "u2" {
		t.Fatalf("expected new conversations to rebalance to u2, got %v", newPicks)
	}
}

func TestCooldownOn429RetryAfterAnd5xxBackoff(t *testing.T) {
	cd := config.CooldownConfig{
		BaseDuration:     10 * time.Second,
		MaxDuration:      60 * time.Second,
		FailureThreshold: 2,
	}
	r, now, m := testWeightedRouter([2]int{3, 1}, cd)
	ctx := context.Background()

	// 400 client error must NOT cool down upstream.
	r.ObserveAttempt(ctx, "chat-pool", call.Attempt{
		Upstream: "u1", HTTPStatus: http.StatusBadRequest, Status: call.StatusUpstreamError,
	})
	if rem := r.cooldown.Remaining(ctx, "u1"); rem != 0 {
		t.Fatalf("400 triggered cooldown: %v", rem)
	}

	// Single 503 below threshold=2 does not cool down yet.
	r.ObserveAttempt(ctx, "chat-pool", call.Attempt{
		Upstream: "u1", HTTPStatus: http.StatusServiceUnavailable, Status: call.StatusUpstreamError,
	})
	if rem := r.cooldown.Remaining(ctx, "u1"); rem != 0 {
		t.Fatalf("single 503 below threshold triggered cooldown: %v", rem)
	}

	// Second consecutive 503 activates base_duration=10s cooldown.
	r.ObserveAttempt(ctx, "chat-pool", call.Attempt{
		Upstream: "u1", HTTPStatus: http.StatusServiceUnavailable, Status: call.StatusUpstreamError,
	})
	if rem := r.cooldown.Remaining(ctx, "u1"); rem != 10*time.Second {
		t.Fatalf("second 503 cooldown = %v, want 10s", rem)
	}

	// While u1 is cooling, even a sticky u1 request must route to healthy u2 first.
	cands, matched := r.Plan(ctx, "chat-pool", Target{Upstream: "u1", Model: "m1"}, true)
	if matched || cands[0].Upstream.ID != "u2" || cands[1].Upstream.ID != "u1" {
		t.Fatalf("cooling u1 not demoted behind u2: cands=%v matched=%v", cands, matched)
	}

	// After cooldown expires, u1 returns to healthy pool; success clears failure streak.
	*now = now.Add(11 * time.Second)
	if rem := r.cooldown.Remaining(ctx, "u1"); rem != 0 {
		t.Fatalf("cooldown did not expire: %v", rem)
	}
	r.ObserveAttempt(ctx, "chat-pool", call.Attempt{Upstream: "u1", Status: call.StatusSucceeded})

	// 429 with Retry-After=999s immediately cools down, clamped to max_duration=60s.
	r.ObserveAttempt(ctx, "chat-pool", call.Attempt{
		Upstream:   "u2",
		HTTPStatus: http.StatusTooManyRequests,
		RetryAfter: 999 * time.Second,
		Status:     call.StatusUpstreamError,
	})
	if rem := r.cooldown.Remaining(ctx, "u2"); rem != 60*time.Second {
		t.Fatalf("429 clamped cooldown = %v, want 60s", rem)
	}

	// If ALL candidates are cooling, shortest remaining cooldown goes first as last resort.
	r.ObserveAttempt(ctx, "chat-pool", call.Attempt{
		Upstream:   "u1",
		HTTPStatus: http.StatusTooManyRequests,
		RetryAfter: 20 * time.Second,
		Status:     call.StatusUpstreamError,
	})
	cands, matched = r.Plan(ctx, "chat-pool", Target{}, false)
	if matched || len(cands) != 2 || cands[0].Upstream.ID != "u1" || cands[1].Upstream.ID != "u2" {
		t.Fatalf("all-cooling fallback order wrong: %+v", cands)
	}

	// Prometheus metrics recorded bounded cooldown reasons.
	rec := httptest.NewRecorder()
	m.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	body := rec.Body.String()
	for _, want := range []string{
		`capgate_upstream_cooldown_total{reason="server_error",upstream="u1"} 1`,
		`capgate_upstream_cooldown_total{reason="rate_limit",upstream="u1"} 1`,
		`capgate_upstream_cooldown_total{reason="rate_limit",upstream="u2"} 1`,
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("missing metric %q in:\n%s", want, body)
		}
	}
}

func TestRouterConcurrentPlanAndObserveRaceFree(t *testing.T) {
	r, _, _ := testWeightedRouter([2]int{2, 1}, config.CooldownConfig{
		BaseDuration:     5 * time.Second,
		MaxDuration:      30 * time.Second,
		FailureThreshold: 2,
	})
	ctx := context.Background()

	var wg sync.WaitGroup
	for g := range 8 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := range 50 {
				pref := Target{}
				hasPref := id%2 == 0 && i%3 == 0
				if hasPref {
					pref = Target{Upstream: "u1", Model: "m1"}
				}
				cands, _ := r.Plan(ctx, "chat-pool", pref, hasPref)
				if len(cands) != 2 {
					t.Errorf("unexpected candidate count: %d", len(cands))
					return
				}
				if i%7 == 0 {
					r.ObserveAttempt(ctx, "chat-pool", call.Attempt{
						Upstream: cands[0].Upstream.ID, HTTPStatus: http.StatusServiceUnavailable, Status: call.StatusUpstreamError,
					})
				} else {
					r.ObserveAttempt(ctx, "chat-pool", call.Attempt{
						Upstream: cands[0].Upstream.ID, Status: call.StatusSucceeded,
					})
				}
			}
		}(g)
	}
	wg.Wait()
}

func TestCooldownAuth408FirstOutputAndInStreamRateLimit(t *testing.T) {
	cd := config.CooldownConfig{
		BaseDuration:     10 * time.Second,
		MaxDuration:      90 * time.Second,
		FailureThreshold: 2,
	}
	r, now, m := testWeightedRouter([2]int{1, 1}, cd)
	ctx := context.Background()

	// 1. 401 immediately cools down for MaxDuration with reason="auth_error".
	r.ObserveAttempt(ctx, "chat-pool", call.Attempt{
		Upstream: "u1", HTTPStatus: http.StatusUnauthorized, Status: call.StatusUpstreamError,
	})
	if rem := r.cooldown.Remaining(ctx, "u1"); rem != 90*time.Second {
		t.Fatalf("401 cooldown = %v, want 90s", rem)
	}
	// 403 immediately cools down for MaxDuration with reason="auth_error".
	r.ObserveAttempt(ctx, "chat-pool", call.Attempt{
		Upstream: "u2", HTTPStatus: http.StatusForbidden, Status: call.StatusUpstreamError,
	})
	if rem := r.cooldown.Remaining(ctx, "u2"); rem != 90*time.Second {
		t.Fatalf("403 cooldown = %v, want 90s", rem)
	}

	// Expire and reset both via success.
	*now = now.Add(91 * time.Second)
	r.ObserveAttempt(ctx, "chat-pool", call.Attempt{Upstream: "u1", Status: call.StatusSucceeded})
	r.ObserveAttempt(ctx, "chat-pool", call.Attempt{Upstream: "u2", Status: call.StatusSucceeded})

	// 2. 408 follows regular timeout backoff (1x no cooldown, 2x base_duration).
	r.ObserveAttempt(ctx, "chat-pool", call.Attempt{
		Upstream: "u1", HTTPStatus: http.StatusRequestTimeout, Status: call.StatusUpstreamError,
	})
	if rem := r.cooldown.Remaining(ctx, "u1"); rem != 0 {
		t.Fatalf("single 408 triggered cooldown: %v", rem)
	}
	r.ObserveAttempt(ctx, "chat-pool", call.Attempt{
		Upstream: "u1", HTTPStatus: http.StatusRequestTimeout, Status: call.StatusUpstreamError,
	})
	if rem := r.cooldown.Remaining(ctx, "u1"); rem != 10*time.Second {
		t.Fatalf("second 408 cooldown = %v, want 10s", rem)
	}

	// Reset u1.
	*now = now.Add(11 * time.Second)
	r.ObserveAttempt(ctx, "chat-pool", call.Attempt{Upstream: "u1", Status: call.StatusSucceeded})

	// 3. first_output_timeout has an independent consecutive streak from 5xx/transport.
	r.ObserveAttempt(ctx, "chat-pool", call.Attempt{
		Upstream: "u1", Status: call.StatusUpstreamFirstOutputTimeout,
	})
	if rem := r.cooldown.Remaining(ctx, "u1"); rem != 0 {
		t.Fatalf("single first_output_timeout triggered cooldown: %v", rem)
	}
	// Interleaved single 503 must NOT share streak with first_output_timeout.
	r.ObserveAttempt(ctx, "chat-pool", call.Attempt{
		Upstream: "u1", HTTPStatus: http.StatusServiceUnavailable, Status: call.StatusUpstreamError,
	})
	if rem := r.cooldown.Remaining(ctx, "u1"); rem != 0 {
		t.Fatalf("1x first_output_timeout + 1x 503 unexpectedly triggered cooldown: %v", rem)
	}
	// Second consecutive first_output_timeout triggers base_duration cooldown.
	r.ObserveAttempt(ctx, "chat-pool", call.Attempt{
		Upstream: "u1", Status: call.StatusUpstreamFirstOutputTimeout,
	})
	if rem := r.cooldown.Remaining(ctx, "u1"); rem != 10*time.Second {
		t.Fatalf("second first_output_timeout cooldown = %v, want 10s", rem)
	}
	// Success resets first_output_timeout streak so a subsequent single timeout does not cool down.
	*now = now.Add(11 * time.Second)
	r.ObserveAttempt(ctx, "chat-pool", call.Attempt{Upstream: "u1", Status: call.StatusSucceeded})
	r.ObserveAttempt(ctx, "chat-pool", call.Attempt{
		Upstream: "u1", Status: call.StatusUpstreamFirstOutputTimeout,
	})
	if rem := r.cooldown.Remaining(ctx, "u1"); rem != 0 {
		t.Fatalf("post-success single first_output_timeout triggered cooldown: %v", rem)
	}

	// 4. HTTP 200 SSE in-stream rate_limit_error (RateLimited=true) triggers immediate rate_limit cooldown.
	r.ObserveAttempt(ctx, "chat-pool", call.Attempt{
		Upstream: "u2", HTTPStatus: http.StatusOK, RateLimited: true, Status: call.StatusUpstreamError,
	})
	if rem := r.cooldown.Remaining(ctx, "u2"); rem != 10*time.Second {
		t.Fatalf("in-stream rate_limit_error cooldown = %v, want 10s", rem)
	}

	// 5. Plan populates CooldownRemaining on cooling candidates.
	cands, _ := r.Plan(ctx, "chat-pool", Target{}, false)
	if cands[0].Upstream.ID != "u1" || cands[0].CooldownRemaining != 0 || cands[1].Upstream.ID != "u2" || cands[1].CooldownRemaining != 10*time.Second {
		t.Fatalf("unexpected plan cooldown remaining: %+v", cands)
	}

	// 6. Verify bounded Prometheus metrics labels include auth_error, timeout, first_output_timeout, rate_limit.
	rec := httptest.NewRecorder()
	m.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	body := rec.Body.String()
	for _, want := range []string{
		`capgate_upstream_cooldown_total{reason="auth_error",upstream="u1"} 1`,
		`capgate_upstream_cooldown_total{reason="auth_error",upstream="u2"} 1`,
		`capgate_upstream_cooldown_total{reason="timeout",upstream="u1"} 1`,
		`capgate_upstream_cooldown_total{reason="first_output_timeout",upstream="u1"} 1`,
		`capgate_upstream_cooldown_total{reason="rate_limit",upstream="u2"} 1`,
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("missing metric %q in:\n%s", want, body)
		}
	}
}

func TestCooldownRedisMonotonicExtendPreservesAuthErrorTTL(t *testing.T) {
	rdb, _ := redistest.Start(t)
	ctx := t.Context()

	cdCfg := config.CooldownConfig{
		BaseDuration:     5 * time.Second,
		MaxDuration:      60 * time.Second,
		FailureThreshold: 2,
	}
	trA := newCooldownTracker(rdb, metrics.New(), nil)
	trB := newCooldownTracker(rdb, metrics.New(), nil)

	// Instance A records a 401 auth_error -> writes 60s TTL in Redis.
	trA.RecordFailure(ctx, "u-auth", call.Attempt{
		Upstream: "u-auth", HTTPStatus: http.StatusUnauthorized, Status: call.StatusUpstreamError,
	}, cdCfg)

	// Instance B (separate replica with cold local state) records a shorter 5s 429 cooldown.
	trB.RecordFailure(ctx, "u-auth", call.Attempt{
		Upstream: "u-auth", HTTPStatus: http.StatusTooManyRequests, Status: call.StatusUpstreamError,
	}, cdCfg)

	// Redis TTL must remain near 60s and never be shortened down to 5s.
	ttl, err := rdb.PTTL(ctx, cooldownKeyPrefix+"u-auth").Result()
	if err != nil {
		t.Fatal(err)
	}
	if ttl < 50*time.Second {
		t.Fatalf("shorter 429 cooldown overwrote 60s auth_error TTL in Redis: got %v", ttl)
	}
}
