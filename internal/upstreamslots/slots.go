// Package upstreamslots limits concurrent attempts per upstream within the process.
package upstreamslots

import (
	"sync"

	"github.com/tsukisic/capgate/internal/config"
)

type Pool map[string]chan struct{}

func New(upstreams []config.Upstream) Pool {
	limits := make(Pool, len(upstreams))
	for _, upstream := range upstreams {
		limits[upstream.ID] = make(chan struct{}, upstream.MaxConcurrency)
	}
	return limits
}

// TryAcquire takes an upstream slot if one is available. Release can be called repeatedly.
func (limits Pool) TryAcquire(upstream string) (func(), bool) {
	slots := limits[upstream]
	select {
	case slots <- struct{}{}:
		return sync.OnceFunc(func() { <-slots }), true
	default:
		return nil, false
	}
}
