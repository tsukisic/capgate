package server

import (
	"context"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/tsukisic/gateway/internal/call"
)

// Lifecycle owns HTTP execution contexts and tracks handlers through ledger finalization.
type Lifecycle struct {
	draining           atomic.Bool
	handlers           sync.WaitGroup
	root               context.Context
	cancel             context.CancelCauseFunc
	maxRequestDuration time.Duration
}

func NewLifecycle(maxRequestDuration time.Duration) *Lifecycle {
	root, cancel := context.WithCancelCause(context.Background())
	return &Lifecycle{root: root, cancel: cancel, maxRequestDuration: maxRequestDuration}
}
func (l *Lifecycle) Draining() bool                           { return l.draining.Load() }
func (l *Lifecycle) StartDrain()                              { l.draining.Store(true) }
func (l *Lifecycle) BaseContext(net.Listener) context.Context { return l.root }
func (l *Lifecycle) CancelRequests()                          { l.cancel(call.ErrShutdown) }

// WaitHandlers follows server shutdown/close, after new handler admission has stopped.
func (l *Lifecycle) WaitHandlers() { l.handlers.Wait() }
func (l *Lifecycle) Readiness(ping func(context.Context) error) func(context.Context) error {
	return func(ctx context.Context) error {
		if l.Draining() {
			return errors.New("draining")
		}
		return ping(ctx)
	}
}
func (l *Lifecycle) Middleware() gin.HandlerFunc {
	return func(c *gin.Context) {
		l.handlers.Add(1)
		defer l.handlers.Done()
		ctx, cancel := context.WithTimeout(c.Request.Context(), l.maxRequestDuration)
		defer cancel()
		c.Request = c.Request.WithContext(ctx)
		c.Next()
	}
}
