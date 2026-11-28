// Package affinity provides best-effort soft prompt-cache affinity hints that
// keep consecutive turns of a conversation on the same upstream candidate to
// preserve KV prefix caches while retaining full fallback when that candidate
// is busy or unavailable.
package affinity

import (
	"container/list"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/tsukisic/gateway/internal/route"
)

const (
	DefaultTTL          = 5 * time.Minute
	DefaultMaxEntries   = 4096
	DefaultRedisTimeout = 500 * time.Millisecond
)

// Target identifies a specific (upstream, model) candidate.
type Target struct {
	Upstream string
	Model    string
}

// Config configures Store bounds and TTLs.
type Config struct {
	TTL          time.Duration
	MaxEntries   int
	RedisTimeout time.Duration
}

func (c Config) withDefaults() Config {
	if c.TTL <= 0 {
		c.TTL = DefaultTTL
	}
	if c.MaxEntries <= 0 {
		c.MaxEntries = DefaultMaxEntries
	}
	if c.RedisTimeout <= 0 {
		c.RedisTimeout = DefaultRedisTimeout
	}
	return c
}

// Key resolves the highest-priority non-empty affinity key from explicit
// prompt_cache_key, trace_id, or the protocol-agnostic IR prefix fingerprint.
func Key(promptCacheKey, traceID, fingerprint string) string {
	if k := strings.TrimSpace(promptCacheKey); k != "" {
		return "pck:" + k
	}
	if k := strings.TrimSpace(traceID); k != "" {
		return "trace:" + k
	}
	if k := strings.TrimSpace(fingerprint); k != "" {
		return "fp:" + k
	}
	return ""
}

// Reorder moves target to the front of candidates when present, preserving the
// relative order of all remaining candidates as fallback. It returns whether
// target matched an eligible candidate.
func Reorder(candidates []route.Candidate, target Target) ([]route.Candidate, bool) {
	if target.Upstream == "" || target.Model == "" {
		return candidates, false
	}
	index := -1
	for i, c := range candidates {
		if c.Upstream.ID == target.Upstream && c.Model == target.Model {
			index = i
			break
		}
	}
	if index < 0 {
		return candidates, false
	}
	if index == 0 {
		return candidates, true
	}
	reordered := make([]route.Candidate, 0, len(candidates))
	reordered = append(reordered, candidates[index])
	reordered = append(reordered, candidates[:index]...)
	reordered = append(reordered, candidates[index+1:]...)
	return reordered, true
}

type lruEntry struct {
	key       string
	target    Target
	expiresAt time.Time
}

// Store stores soft affinity bindings in Redis when configured (shared across
// gateway replicas, fail-open on Redis errors) or in a bounded in-memory LRU
// for single-instance deployments.
type Store struct {
	rdb *redis.Client
	cfg Config
	log *slog.Logger
	now func() time.Time

	mu      sync.Mutex
	entries map[string]*list.Element
	order   *list.List
}

// New constructs a Store backed by Redis if rdb is non-nil, otherwise a bounded
// in-memory LRU.
func New(rdb *redis.Client, cfg Config, log *slog.Logger) *Store {
	cfg = cfg.withDefaults()
	if log == nil {
		log = slog.Default()
	}
	s := &Store{
		rdb: rdb,
		cfg: cfg,
		log: log,
		now: time.Now,
	}
	if rdb == nil {
		s.entries = make(map[string]*list.Element)
		s.order = list.New()
	}
	return s
}

// Lookup returns the remembered candidate for (consumerID, capability, key).
// Redis errors fail open and return (Target{}, false).
func (s *Store) Lookup(ctx context.Context, consumerID, capability, key string) (Target, bool) {
	if s == nil || key == "" || capability == "" {
		return Target{}, false
	}
	storageKey := buildStorageKey(consumerID, capability, key)
	if s.rdb != nil {
		opCtx, cancel := context.WithTimeout(ctx, s.cfg.RedisTimeout)
		defer cancel()
		raw, err := s.rdb.Get(opCtx, storageKey).Result()
		if err != nil {
			if !errors.Is(err, redis.Nil) {
				s.log.Warn("affinity redis lookup failed; failing open", "error", err)
			}
			return Target{}, false
		}
		return parseTarget(raw)
	}

	now := s.now()
	s.mu.Lock()
	defer s.mu.Unlock()
	elem, ok := s.entries[storageKey]
	if !ok {
		return Target{}, false
	}
	entry := elem.Value.(*lruEntry)
	if !now.Before(entry.expiresAt) {
		s.order.Remove(elem)
		delete(s.entries, storageKey)
		return Target{}, false
	}
	s.order.MoveToFront(elem)
	return entry.target, true
}

// Remember records the winning candidate with a refreshed TTL. Redis errors
// fail open and only log a warning.
func (s *Store) Remember(ctx context.Context, consumerID, capability, key string, target Target) {
	if s == nil || key == "" || capability == "" || target.Upstream == "" || target.Model == "" {
		return
	}
	storageKey := buildStorageKey(consumerID, capability, key)
	if s.rdb != nil {
		opCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), s.cfg.RedisTimeout)
		defer cancel()
		if err := s.rdb.Set(opCtx, storageKey, encodeTarget(target), s.cfg.TTL).Err(); err != nil {
			s.log.Warn("affinity redis store failed; failing open", "error", err)
		}
		return
	}

	expiresAt := s.now().Add(s.cfg.TTL)
	s.mu.Lock()
	defer s.mu.Unlock()
	if elem, ok := s.entries[storageKey]; ok {
		entry := elem.Value.(*lruEntry)
		entry.target = target
		entry.expiresAt = expiresAt
		s.order.MoveToFront(elem)
		return
	}
	elem := s.order.PushFront(&lruEntry{
		key:       storageKey,
		target:    target,
		expiresAt: expiresAt,
	})
	s.entries[storageKey] = elem
	for s.order.Len() > s.cfg.MaxEntries {
		oldest := s.order.Back()
		if oldest == nil {
			break
		}
		s.order.Remove(oldest)
		delete(s.entries, oldest.Value.(*lruEntry).key)
	}
}

func buildStorageKey(consumerID, capability, key string) string {
	sum := sha256.Sum256([]byte(capability + "\x00" + key))
	// Use {cid} hash tag to align with the per-consumer Redis key schema.
	return "aff:{" + consumerID + "}:" + hex.EncodeToString(sum[:16])
}

func encodeTarget(target Target) string {
	return target.Upstream + "\x00" + target.Model
}

func parseTarget(raw string) (Target, bool) {
	upstream, model, ok := strings.Cut(raw, "\x00")
	if !ok || upstream == "" || model == "" {
		return Target{}, false
	}
	return Target{Upstream: upstream, Model: model}, true
}
