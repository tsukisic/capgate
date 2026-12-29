package server

import (
	"container/list"
	"math"
	"sync"
	"time"
)

const (
	// DefaultRPMMaxEntries bounds the number of per-consumer token buckets kept
	// in process memory.
	DefaultRPMMaxEntries = 10000
	// DefaultRPMIdleTTL is how long an untouched bucket may stay cached before
	// it is eligible for eviction.
	DefaultRPMIdleTTL = 10 * time.Minute
)

// RPMLimiterOption customizes an RPMLimiter at construction time.
type RPMLimiterOption func(*RPMLimiter)

// WithRPMClock injects the limiter clock for deterministic tests.
func WithRPMClock(now func() time.Time) RPMLimiterOption {
	return func(l *RPMLimiter) {
		if now != nil {
			l.now = now
		}
	}
}

// WithRPMMaxEntries overrides the maximum number of cached consumer buckets.
func WithRPMMaxEntries(maxEntries int) RPMLimiterOption {
	return func(l *RPMLimiter) {
		if maxEntries > 0 {
			l.maxEntries = maxEntries
		}
	}
}

// WithRPMIdleTTL overrides how long an untouched bucket may stay cached before
// it is swept as idle.
func WithRPMIdleTTL(ttl time.Duration) RPMLimiterOption {
	return func(l *RPMLimiter) {
		if ttl > 0 {
			l.idleTTL = ttl
		}
	}
}

// DefaultRPMBurst returns the default burst capacity for an rpm rate:
// max(1, min(rpm, ceil(rpm/6))), about ten seconds of steady-state traffic.
func DefaultRPMBurst(rpm int) int {
	if rpm <= 0 {
		return 0
	}
	burst := int(math.Ceil(float64(rpm) / 6.0))
	return max(1, min(rpm, burst))
}

// RPMLimiter is an in-process, per-consumer token bucket that rejects excess
// /v1 requests before any PostgreSQL ledger write.
type RPMLimiter struct {
	mu            sync.Mutex
	rpm           int
	burst         int
	ratePerSecond float64
	maxEntries    int
	idleTTL       time.Duration
	now           func() time.Time
	buckets       map[string]*rpmBucket
	order         *list.List // most recently used at front, least recently used at back
	lastSweep     time.Time
	sweepInit     bool
}

type rpmBucket struct {
	id     string
	tokens float64
	last   time.Time
	elem   *list.Element
}

// NewRPMLimiter creates a per-consumer token bucket limiter.
// rpm <= 0 creates a disabled limiter that always allows. A non-positive burst
// selects DefaultRPMBurst(rpm) = max(1, min(rpm, ceil(rpm/6))).
func NewRPMLimiter(rpm, burst int, opts ...RPMLimiterOption) *RPMLimiter {
	l := &RPMLimiter{
		now:        time.Now,
		maxEntries: DefaultRPMMaxEntries,
		idleTTL:    DefaultRPMIdleTTL,
		buckets:    make(map[string]*rpmBucket),
		order:      list.New(),
	}
	if rpm > 0 {
		if burst <= 0 {
			burst = DefaultRPMBurst(rpm)
		}
		burst = max(1, burst)
		l.rpm = rpm
		l.burst = burst
		l.ratePerSecond = float64(rpm) / 60.0
	}
	for _, opt := range opts {
		opt(l)
	}
	return l
}

// Allow consumes one token for consumerID. When a token is unavailable it
// returns allowed=false and retryAfterSeconds = max(1, ceil(deficit / rate)),
// where rate is rpm/60 tokens per second.
func (l *RPMLimiter) Allow(consumerID string) (allowed bool, retryAfterSeconds int) {
	if l == nil || l.rpm <= 0 {
		return true, 0
	}
	l.mu.Lock()
	defer l.mu.Unlock()

	now := l.now()
	if !l.sweepInit {
		l.sweepInit = true
		l.lastSweep = now
	} else if l.idleTTL > 0 && now.Sub(l.lastSweep) >= l.idleTTL {
		l.sweepIdleLocked(now)
		l.lastSweep = now
	}

	b, ok := l.buckets[consumerID]
	if !ok {
		if l.maxEntries > 0 && len(l.buckets) >= l.maxEntries {
			l.sweepIdleLocked(now)
			for len(l.buckets) >= l.maxEntries {
				l.evictOldestLocked()
			}
		}
		b = &rpmBucket{id: consumerID, tokens: float64(l.burst), last: now}
		b.elem = l.order.PushFront(b)
		l.buckets[consumerID] = b
	} else {
		if now.After(b.last) {
			elapsed := now.Sub(b.last).Seconds()
			b.tokens = math.Min(float64(l.burst), b.tokens+elapsed*l.ratePerSecond)
			b.last = now
		}
		l.order.MoveToFront(b.elem)
	}

	if b.tokens >= 1 {
		b.tokens--
		return true, 0
	}
	deficit := 1 - b.tokens
	seconds := math.Ceil(deficit/l.ratePerSecond - 1e-9)
	return false, int(max(1, seconds))
}

func (l *RPMLimiter) sweepIdleLocked(now time.Time) {
	if l.idleTTL <= 0 {
		return
	}
	for id, b := range l.buckets {
		elapsed := now.Sub(b.last)
		if elapsed < l.idleTTL {
			continue
		}
		// Keep buckets whose refill has not completed yet: evicting them would
		// hand the next request a fresh full burst ahead of the configured rate.
		if b.tokens+elapsed.Seconds()*l.ratePerSecond < float64(l.burst) {
			continue
		}
		l.order.Remove(b.elem)
		delete(l.buckets, id)
	}
}

func (l *RPMLimiter) evictOldestLocked() {
	oldest := l.order.Back()
	if oldest == nil {
		return
	}
	b := oldest.Value.(*rpmBucket)
	l.order.Remove(oldest)
	delete(l.buckets, b.id)
}
