// Package route resolves public capability names to configured candidates.
package route

import (
	"slices"

	"github.com/tsukisic/gateway/internal/config"
	"github.com/tsukisic/gateway/internal/pricing"
)

type Candidate struct {
	Upstream config.Upstream
	Model    string
}
type Capability struct {
	Kind       config.CapabilityKind
	Price      pricing.Snapshot
	Candidates []Candidate
}
type Router struct {
	capabilities map[string]Capability
	names        []string
}

func New(cfg config.Config) *Router {
	r := &Router{capabilities: make(map[string]Capability)}
	upstreams := make(map[string]config.Upstream)
	for _, u := range cfg.Upstreams {
		upstreams[u.ID] = u
	}
	for _, cap := range cfg.Capabilities {
		r.names = append(r.names, cap.Name)
		capability := Capability{Kind: cap.Kind, Price: cap.Price.Snapshot()}
		for _, c := range cap.Candidates {
			capability.Candidates = append(capability.Candidates, Candidate{Upstream: upstreams[c.Upstream], Model: c.Model})
		}
		r.capabilities[cap.Name] = capability
	}
	return r
}
func (r *Router) Lookup(name string) (Capability, bool) {
	capability, ok := r.capabilities[name]
	capability.Candidates = slices.Clone(capability.Candidates)
	return capability, ok
}
func (r *Router) Names() []string { return slices.Clone(r.names) }
