package proxy

import (
	"sync"

	"github.com/tsukisic/gateway/internal/config"
)

// UpstreamLeases owns admission for an upstream attempt. Release belongs to the
// acquired lease and is idempotent; a shared lease implementation can replace it.
type UpstreamLeases interface {
	TryAcquire(upstream string) (release func(), acquired bool)
}

type upstreamLimits map[string]chan struct{}

func NewUpstreamLimits(upstreams []config.Upstream) UpstreamLeases {
	limits := make(upstreamLimits, len(upstreams))
	for _, upstream := range upstreams {
		limits[upstream.ID] = make(chan struct{}, upstream.MaxConcurrency)
	}
	return limits
}

func (limits upstreamLimits) TryAcquire(upstream string) (func(), bool) {
	slots := limits[upstream]
	select {
	case slots <- struct{}{}:
		return sync.OnceFunc(func() { <-slots }), true
	default:
		return nil, false
	}
}
