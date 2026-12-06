package admission

import (
	"context"
	"sync"
	"time"

	"github.com/tsukisic/capgate/internal/call"
)

// Lease represents an active Redis ZSET concurrency lease with background renewal.
// If renewal observes lease loss or Redis failure, Context() is canceled with
// call.ErrLeaseLost so local upstream or gRPC work terminates promptly.
type Lease struct {
	ctx             context.Context
	cancel          context.CancelCauseFunc
	cancelRenewLoop context.CancelFunc
	stopCh          chan struct{}
	doneCh          chan struct{}
	releaseOnce     sync.Once
	releaseFn       func()
}

// Context returns the request context bound to this lease's liveness.
func (l *Lease) Context() context.Context { return l.ctx }

// Release stops renewal and deletes only this lease_id from Redis using a
// non-canceled context. Safe to call multiple times.
func (l *Lease) Release() {
	if l == nil {
		return
	}
	l.releaseOnce.Do(func() {
		close(l.stopCh)
		l.cancelRenewLoop()
		<-l.doneCh
		if l.releaseFn != nil {
			l.releaseFn()
		}
		l.cancel(nil)
	})
}

func (a *Admission) startLease(parent context.Context, key, leaseID, scope string) *Lease {
	leaseCtx, cancelCause := context.WithCancelCause(parent)
	renewLoopCtx, cancelRenewLoop := context.WithCancel(context.Background())
	l := &Lease{
		ctx:             leaseCtx,
		cancel:          cancelCause,
		cancelRenewLoop: cancelRenewLoop,
		stopCh:          make(chan struct{}),
		doneCh:          make(chan struct{}),
		releaseFn: func() {
			relCtx, relCancel := context.WithTimeout(context.Background(), a.writeTimeout)
			defer relCancel()
			if err := a.ReleaseLease(relCtx, key, leaseID); err != nil && a.log != nil {
				a.log.Warn("redis lease release failed", "scope", scope, "key", key, "lease_id", leaseID, "error", err)
			}
		},
	}

	go func() {
		defer close(l.doneCh)
		ticker := time.NewTicker(a.renewInterval)
		defer ticker.Stop()
		for {
			select {
			case <-l.stopCh:
				return
			case <-leaseCtx.Done():
				return
			case <-ticker.C:
				callTimeout := min(a.writeTimeout, a.renewInterval)
				if callTimeout <= 0 {
					callTimeout = a.writeTimeout
				}
				callCtx, callCancel := context.WithTimeout(renewLoopCtx, callTimeout)
				alive, err := a.RenewLease(callCtx, key, leaseID)
				callCancel()

				// If Release() closed stopCh while renew was in flight, do not treat
				// the intentional cancellation as a lease loss.
				select {
				case <-l.stopCh:
					return
				default:
				}
				if leaseCtx.Err() != nil {
					return
				}

				if err != nil {
					a.metrics.IncLeaseRenew(scope, "error")
					if a.log != nil {
						a.log.Warn("redis lease renewal error, canceling request", "scope", scope, "key", key, "lease_id", leaseID, "error", err)
					}
					cancelCause(call.ErrLeaseLost)
					return
				}
				if !alive {
					a.metrics.IncLeaseRenew(scope, "lost")
					if a.log != nil {
						a.log.Warn("redis lease lost, canceling request", "scope", scope, "key", key, "lease_id", leaseID)
					}
					cancelCause(call.ErrLeaseLost)
					return
				}
				a.metrics.IncLeaseRenew(scope, "ok")
			}
		}
	}()

	return l
}
