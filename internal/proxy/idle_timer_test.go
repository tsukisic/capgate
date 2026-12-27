package proxy

import (
	"context"
	"errors"
	"runtime"
	"sync"
	"testing"
	"time"
)

func TestIdleTimerDoesNotExpireEarlyAfterRecentActivity(t *testing.T) {
	const timeout = 400 * time.Millisecond
	ctx, cancel := context.WithCancelCause(context.Background())
	defer cancel(nil)
	idle := newIdleTimer(cancel, timeout)
	defer idle.stop()

	time.Sleep(timeout / 5) // 20% of the timeout
	idle.reset()
	// 85% of the timeout after the reset is 105% of the original timeout, which
	// would have expired under a timeout/4 coalescing window.
	time.Sleep(timeout * 85 / 100)

	if idle.expired() || ctx.Err() != nil {
		t.Fatalf("idle timer expired early: expired=%v cause=%v", idle.expired(), context.Cause(ctx))
	}
}

func TestIdleTimerExpiresAfterSilence(t *testing.T) {
	const timeout = 60 * time.Millisecond
	ctx, cancel := context.WithCancelCause(context.Background())
	defer cancel(nil)
	idle := newIdleTimer(cancel, timeout)
	defer idle.stop()

	select {
	case <-ctx.Done():
		if cause := context.Cause(ctx); !errors.Is(cause, errStreamIdleTimeout) {
			t.Fatalf("cause = %v, want %v", cause, errStreamIdleTimeout)
		}
	case <-time.After(time.Second):
		t.Fatal("idle timer did not expire")
	}
	if !idle.expired() {
		t.Fatal("idle.expired() = false after timeout")
	}
}

func TestIdleTimerStopPreventsCancellation(t *testing.T) {
	const timeout = 50 * time.Millisecond
	ctx, cancel := context.WithCancelCause(context.Background())
	defer cancel(nil)
	idle := newIdleTimer(cancel, timeout)
	idle.stop()
	idle.stop() // idempotent
	idle.reset()

	time.Sleep(2 * timeout)
	if ctx.Err() != nil || idle.expired() {
		t.Fatalf("stopped idle timer fired: err=%v expired=%v", ctx.Err(), idle.expired())
	}
}

func TestIdleTimerConcurrentResetAndStop(t *testing.T) {
	for range 20 {
		ctx, cancel := context.WithCancelCause(context.Background())
		idle := newIdleTimer(cancel, 2*time.Millisecond)
		var wg sync.WaitGroup
		wg.Go(func() {
			for range 200 {
				idle.reset()
				runtime.Gosched()
			}
		})
		time.Sleep(time.Millisecond)
		idle.stop()
		wg.Wait()
		cancel(nil)
		idle.stop()
		_ = ctx.Err()
	}
}
