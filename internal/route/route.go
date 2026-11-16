// Package route resolves public capability names to configured candidates.
package route

import "github.com/tsukisic/gateway/internal/config"

type Candidate struct {
	Upstream config.Upstream
	Model    string
}
type Router struct {
	candidates map[string][]Candidate
	names      []string
}

func New(cfg config.Config) *Router {
	r := &Router{candidates: make(map[string][]Candidate)}
	upstreams := make(map[string]config.Upstream)
	for _, u := range cfg.Upstreams {
		upstreams[u.ID] = u
	}
	for _, cap := range cfg.Capabilities {
		r.names = append(r.names, cap.Name)
		for _, c := range cap.Candidates {
			r.candidates[cap.Name] = append(r.candidates[cap.Name], Candidate{Upstream: upstreams[c.Upstream], Model: c.Model})
		}
	}
	return r
}
func (r *Router) Candidates(capability string) []Candidate {
	return append([]Candidate(nil), r.candidates[capability]...)
}
func (r *Router) Names() []string { return append([]string(nil), r.names...) }
