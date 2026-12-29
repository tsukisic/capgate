package identity

import (
	"container/list"
	"math/rand/v2"
	"sync"
	"time"
)

// ActiveWatermark describes an active in-process monotonic watermark above a query epoch.
type ActiveWatermark struct {
	Kind         string
	ID           string
	Epoch        int64
	RemainingTTL time.Duration
}

// WatermarkMeta describes the monotonic epoch and watermark scopes of a cached L1 value.
// When Skip is true (e.g. negative API key entries), watermark staleness checks and
// watermark-driven evictions are skipped.
type WatermarkMeta struct {
	Skip       bool
	Epoch      int64
	Scopes     [3][2]string
	ScopeCount int
}

// WatermarkLRU is a bounded in-process LRU cache guarded by a monotonic WatermarkMap.
// Reads, writes, and watermark-driven evictions share one mutex so stale values cannot
// resurrect after a watermark advance.
type WatermarkLRU[V any] struct {
	mu           sync.Mutex
	maxSize      int
	list         *list.List
	items        map[string]*list.Element
	wm           *WatermarkMap
	wmTTL        time.Duration
	primaryScope string
	meta         func(key string, val V) WatermarkMeta
}

type watermarkLRUItem[V any] struct {
	key       string
	val       V
	expiresAt time.Time
}

// NewWatermarkLRU constructs a bounded LRU guarded by monotonic watermarks.
// primaryScope identifies the watermark scope whose ID matches the LRU map key
// (enabling O(1) eviction for that scope).
func NewWatermarkLRU[V any](maxSize int, wmTTL time.Duration, primaryScope string, meta func(key string, val V) WatermarkMeta) *WatermarkLRU[V] {
	if maxSize < 1 {
		maxSize = 1
	}
	return &WatermarkLRU[V]{
		maxSize:      maxSize,
		list:         list.New(),
		items:        make(map[string]*list.Element),
		wm:           NewWatermarkMap(),
		wmTTL:        wmTTL,
		primaryScope: primaryScope,
		meta:         meta,
	}
}

func (c *WatermarkLRU[V]) isMetaStaleLocked(m WatermarkMeta, now time.Time) bool {
	if m.Skip || m.ScopeCount == 0 {
		return false
	}
	return c.wm.IsStale(m.Epoch, now, m.Scopes[:m.ScopeCount]...)
}

// Get returns the cached value and its expiration timestamp when present, unexpired,
// and not invalidated by any active watermark.
func (c *WatermarkLRU[V]) Get(key string, now time.Time) (V, time.Time, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	var zero V
	elem, ok := c.items[key]
	if !ok {
		return zero, time.Time{}, false
	}
	item := elem.Value.(*watermarkLRUItem[V])
	if !now.Before(item.expiresAt) || c.isMetaStaleLocked(c.meta(key, item.val), now) {
		c.list.Remove(elem)
		delete(c.items, key)
		return zero, time.Time{}, false
	}
	c.list.MoveToFront(elem)
	return item.val, item.expiresAt, true
}

// SetIfFresh inserts or updates key only if val is not already stale relative to
// any active watermark. Returns false when rejected as stale.
func (c *WatermarkLRU[V]) SetIfFresh(key string, val V, expiresAt, now time.Time) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.isMetaStaleLocked(c.meta(key, val), now) {
		return false
	}
	if elem, ok := c.items[key]; ok {
		item := elem.Value.(*watermarkLRUItem[V])
		item.val = val
		item.expiresAt = expiresAt
		c.list.MoveToFront(elem)
		return true
	}
	elem := c.list.PushFront(&watermarkLRUItem[V]{key: key, val: val, expiresAt: expiresAt})
	c.items[key] = elem
	for c.list.Len() > c.maxSize {
		back := c.list.Back()
		if back == nil {
			break
		}
		c.list.Remove(back)
		delete(c.items, back.Value.(*watermarkLRUItem[V]).key)
	}
	return true
}

// Delete removes key from the LRU if present.
func (c *WatermarkLRU[V]) Delete(key string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if elem, ok := c.items[key]; ok {
		c.list.Remove(elem)
		delete(c.items, key)
	}
}

// IsStale reports whether any of the provided (kind, id) watermarks strictly exceeds epoch.
func (c *WatermarkLRU[V]) IsStale(epoch int64, now time.Time, scopes ...[2]string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.wm.IsStale(epoch, now, scopes...)
}

// HigherWatermarks returns active watermarks among scopes whose epoch strictly
// exceeds epoch, along with their remaining retention.
func (c *WatermarkLRU[V]) HigherWatermarks(epoch int64, now time.Time, scopes ...[2]string) []ActiveWatermark {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]ActiveWatermark, 0, len(scopes))
	for _, s := range scopes {
		if s[0] == "" || s[1] == "" {
			continue
		}
		key := watermarkMapKey(s[0], s[1])
		cur, ok := c.wm.entries[key]
		if !ok {
			continue
		}
		if !now.Before(cur.ExpiresAt) {
			delete(c.wm.entries, key)
			continue
		}
		if cur.Epoch > epoch {
			out = append(out, ActiveWatermark{
				Kind:         s[0],
				ID:           s[1],
				Epoch:        cur.Epoch,
				RemainingTTL: cur.ExpiresAt.Sub(now),
			})
		}
	}
	return out
}

// AdvanceWatermark raises the watermark for (kind, id) and evicts any entries
// matching (kind, id) whose epoch is strictly below epoch.
func (c *WatermarkLRU[V]) AdvanceWatermark(kind, id string, epoch int64, now time.Time) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	advanced := c.wm.Advance(kind, id, epoch, now, c.wmTTL)
	if kind == c.primaryScope {
		if elem, ok := c.items[id]; ok {
			item := elem.Value.(*watermarkLRUItem[V])
			m := c.meta(item.key, item.val)
			if !m.Skip && m.Epoch < epoch {
				c.list.Remove(elem)
				delete(c.items, id)
			}
		}
		return advanced
	}
	target := [2]string{kind, id}
	for elem := c.list.Front(); elem != nil; {
		next := elem.Next()
		item := elem.Value.(*watermarkLRUItem[V])
		m := c.meta(item.key, item.val)
		if !m.Skip && m.Epoch < epoch {
			for i := range m.ScopeCount {
				if m.Scopes[i] == target {
					c.list.Remove(elem)
					delete(c.items, item.key)
					break
				}
			}
		}
		elem = next
	}
	return advanced
}

// Len reports the current number of entries stored in the LRU.
func (c *WatermarkLRU[V]) Len() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.list.Len()
}

// JitterDuration applies a uniform random jitter factor in [0.9, 1.1] to base.
func JitterDuration(base time.Duration) time.Duration {
	if base <= 0 {
		return base
	}
	factor := 0.9 + rand.Float64()*0.2
	d := time.Duration(float64(base) * factor)
	if d <= 0 {
		return time.Millisecond
	}
	return d
}
