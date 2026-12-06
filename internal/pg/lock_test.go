package pg_test

import (
	"context"
	"testing"
	"time"

	"github.com/tsukisic/capgate/internal/pg"
	"github.com/tsukisic/capgate/internal/pg/pgtest"
)

func TestWithAdvisoryLockContentionAndCancelUnlock(t *testing.T) {
	db := pgtest.Open(t)
	const lockKey int64 = 0x67775f7465737431

	entered := make(chan struct{})
	release := make(chan struct{})
	holderErr := make(chan error, 1)

	holderCtx, holderCancel := context.WithCancel(t.Context())
	defer holderCancel()

	go func() {
		locked, err := pg.WithAdvisoryLock(holderCtx, db, lockKey, 2*time.Second, func(ctx context.Context) error {
			close(entered)
			select {
			case <-release:
			case <-ctx.Done():
			}
			return nil
		})
		if err != nil {
			holderErr <- err
			return
		}
		if !locked {
			holderErr <- context.DeadlineExceeded
			return
		}
		holderErr <- nil
	}()

	<-entered

	// Second concurrent caller must fail to acquire and not invoke fn.
	fnCalled := false
	locked, err := pg.WithAdvisoryLock(t.Context(), db, lockKey, 2*time.Second, func(context.Context) error {
		fnCalled = true
		return nil
	})
	if err != nil {
		t.Fatalf("contending lock returned unexpected error: %v", err)
	}
	if locked || fnCalled {
		t.Fatalf("contending lock should skip: locked=%v fnCalled=%v", locked, fnCalled)
	}

	// Cancel the holder's context to verify unlock still runs via detached timeout on the same conn.
	holderCancel()
	close(release)
	if err := <-holderErr; err != nil {
		t.Fatalf("holder failed: %v", err)
	}

	// After holder exits, another caller must be able to acquire the same lock key.
	reacquired := false
	locked, err = pg.WithAdvisoryLock(t.Context(), db, lockKey, 2*time.Second, func(context.Context) error {
		reacquired = true
		return nil
	})
	if err != nil || !locked || !reacquired {
		t.Fatalf("expected reacquire after release: locked=%v reacquired=%v err=%v", locked, reacquired, err)
	}
}
