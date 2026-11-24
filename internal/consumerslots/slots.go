// Package consumerslots limits concurrent in-flight requests per consumer or service slot key.
package consumerslots

import (
	"context"
	"sync"
)

// ConsumerSlots bounds concurrent in-flight calls per slot key against a live limit.
// v1.1 uses an in-process implementation; v1.2 replaces it with Redis ZSET leases.
type ConsumerSlots interface {
	TryAcquire(ctx context.Context, key string, limit int) (release func(), ok bool)
}

// LeaseSlots extends ConsumerSlots for distributed lease backends that return a
// lease-bound context and distinguish infrastructure errors (fail-closed 503)
// from capacity rejections (429).
type LeaseSlots interface {
	AcquireLease(ctx context.Context, key string, limit int, scope string) (leaseCtx context.Context, release func(), ok bool, err error)
}

// Acquire obtains a slot using LeaseSlots when supported, falling back to
// in-process TryAcquire otherwise.
func Acquire(ctx context.Context, slots ConsumerSlots, key string, limit int, scope string) (context.Context, func(), bool, error) {
	if ls, ok := slots.(LeaseSlots); ok {
		return ls.AcquireLease(ctx, key, limit, scope)
	}
	release, ok := slots.TryAcquire(ctx, key, limit)
	return ctx, release, ok, nil
}

// InMemory tracks in-flight slots within a single gateway process.
type InMemory struct {
	mu     sync.Mutex
	active map[string]int
}

// New creates an in-process ConsumerSlots limiter.
func New() *InMemory {
	return &InMemory{active: make(map[string]int)}
}

// TryAcquire takes one slot for key if current in-flight usage is below limit.
// The returned release function is idempotent.
func (m *InMemory) TryAcquire(_ context.Context, key string, limit int) (func(), bool) {
	if key == "" || limit <= 0 {
		return nil, false
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.active[key] >= limit {
		return nil, false
	}
	m.active[key]++
	return sync.OnceFunc(func() {
		m.mu.Lock()
		defer m.mu.Unlock()
		if m.active[key] <= 1 {
			delete(m.active, key)
			return
		}
		m.active[key]--
	}), true
}
