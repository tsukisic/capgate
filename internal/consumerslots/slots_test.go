package consumerslots

import (
	"sync"
	"sync/atomic"
	"testing"
)

func TestInMemorySlots(t *testing.T) {
	var slots ConsumerSlots = New()
	ctx := t.Context()

	if _, ok := slots.TryAcquire(ctx, "", 1); ok {
		t.Fatal("empty key must fail")
	}
	if _, ok := slots.TryAcquire(ctx, "alice", 0); ok {
		t.Fatal("non-positive limit must fail")
	}

	rel1, ok := slots.TryAcquire(ctx, "alice", 1)
	if !ok {
		t.Fatal("expected first alice slot")
	}
	if _, ok := slots.TryAcquire(ctx, "alice", 1); ok {
		t.Fatal("second alice slot at limit 1 should be denied")
	}
	// Separate service slot must not contend with consumer slot.
	relSvc, ok := slots.TryAcquire(ctx, "svc:kb", 1)
	if !ok {
		t.Fatal("service slot must be independent of consumer slot")
	}
	// Raising limit dynamically takes effect immediately.
	rel2, ok := slots.TryAcquire(ctx, "alice", 2)
	if !ok {
		t.Fatal("dynamic limit increase should allow second slot")
	}
	if _, ok := slots.TryAcquire(ctx, "alice", 2); ok {
		t.Fatal("third slot at limit 2 should be denied")
	}
	// Release must be idempotent (calling rel1 twice only frees one slot).
	rel1()
	rel1()
	if _, ok := slots.TryAcquire(ctx, "alice", 1); ok {
		t.Fatal("double release must not free another holder's slot")
	}
	rel2()
	relSvc()

	relAgain, ok := slots.TryAcquire(ctx, "alice", 1)
	if !ok {
		t.Fatal("slot should be reusable after full release")
	}
	relAgain()
}

func TestInMemorySlotsConcurrent(t *testing.T) {
	slots := New()
	ctx := t.Context()
	const limit = 3
	var current, peak atomic.Int32
	var wg sync.WaitGroup
	for range 32 {
		wg.Go(func() {
			for range 50 {
				release, ok := slots.TryAcquire(ctx, "alice", limit)
				if !ok {
					continue
				}
				n := current.Add(1)
				for {
					prev := peak.Load()
					if n <= prev || peak.CompareAndSwap(prev, n) {
						break
					}
				}
				current.Add(-1)
				release()
			}
		})
	}
	wg.Wait()
	if got := peak.Load(); got > limit {
		t.Fatalf("peak concurrency = %d, exceeded limit %d", got, limit)
	}
	if got := current.Load(); got != 0 {
		t.Fatalf("leaked %d slots", got)
	}
}
