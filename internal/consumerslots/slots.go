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
