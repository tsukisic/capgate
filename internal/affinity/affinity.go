// Package affinity provides best-effort soft prompt-cache affinity hints that
// keep consecutive turns of a conversation on the same upstream candidate to
// preserve KV prefix caches while retaining full fallback when that candidate
// is busy or unavailable.
package affinity

import (
	"container/list"
	"context"
	"crypto/sha256"
	_ "embed"
	"encoding/hex"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

const (
	DefaultTTL          = 5 * time.Minute
	DefaultMaxEntries   = 4096
	DefaultRedisTimeout = 500 * time.Millisecond

	// Co-located global keys sharing the {global} hash tag so bounded LRU
	// eviction runs atomically in Redis Cluster and single-node deployments
	// without exhausting memory under --maxmemory-policy noeviction.
	redisLRUKey = "aff:{global}:lru"
	redisValKey = "aff:{global}:val"
)

var (
	//go:embed lua/set.lua
	setLua string
	//go:embed lua/get.lua
	getLua string
	//go:embed lua/del.lua
	delLua string

	scriptSet = redis.NewScript(setLua)
	scriptGet = redis.NewScript(getLua)
	scriptDel = redis.NewScript(delLua)
)

// Target identifies a specific (upstream, model) candidate and its cache-aware
// affinity metadata.
type Target struct {
	Upstream          string `json:"u"`
	Model             string `json:"m"`
	CrossTurnEligible bool   `json:"c,omitempty"`
	StoodIn           bool   `json:"s,omitempty"`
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
	return KeyFunc(promptCacheKey, traceID, func() string { return fingerprint })
}

// KeyFunc resolves the affinity key lazily, computing the IR prefix
// fingerprint only when neither prompt_cache_key nor trace_id is provided.
func KeyFunc(promptCacheKey, traceID string, fingerprint func() string) string {
	if k := strings.TrimSpace(promptCacheKey); k != "" {
		return "pck:" + k
	}
	if k := strings.TrimSpace(traceID); k != "" {
		return "trace:" + k
	}
	if fingerprint != nil {
		if k := strings.TrimSpace(fingerprint()); k != "" {
			return "fp:" + k
		}
	}
	return ""
}

type lruEntry struct {
	key       string
	target    Target
	expiresAt time.Time
}

// Store stores soft affinity bindings in Redis when configured (globally
// bounded LRU shared across gateway replicas, fail-open on Redis errors) or in
// a bounded in-memory LRU for single-instance deployments.
type Store struct {
	rdb *redis.Client
	cfg Config
	log *slog.Logger
	now func() time.Time

	mu      sync.Mutex
	entries map[string]*list.Element
	order   *list.List
}

// New constructs a Store backed by Redis if rdb is non-nil (cloning with the
// configured short socket timeout while sharing the connection pool),
// otherwise a bounded in-memory LRU.
func New(rdb *redis.Client, cfg Config, log *slog.Logger) *Store {
	cfg = cfg.withDefaults()
	if log == nil {
		log = slog.Default()
	}
	s := &Store{
		cfg: cfg,
		log: log,
		now: time.Now,
	}
	if rdb != nil {
		s.rdb = rdb.WithTimeout(cfg.RedisTimeout)
	} else {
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
	member := buildMember(consumerID, capability, key)
	if s.rdb != nil {
		opCtx, cancel := context.WithTimeout(ctx, s.cfg.RedisTimeout)
		defer cancel()
		raw, err := scriptGet.Run(opCtx, s.rdb, []string{redisLRUKey, redisValKey}, member).Text()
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
	elem, ok := s.entries[member]
	if !ok {
		return Target{}, false
	}
	entry := elem.Value.(*lruEntry)
	if !now.Before(entry.expiresAt) {
		s.order.Remove(elem)
		delete(s.entries, member)
		return Target{}, false
	}
	s.order.MoveToFront(elem)
	return entry.target, true
}

// Remember records the winning candidate with a refreshed TTL and enforces the
// global MaxEntries ceiling. Redis errors fail open and only log a warning.
func (s *Store) Remember(ctx context.Context, consumerID, capability, key string, target Target) {
	if s == nil || key == "" || capability == "" || target.Upstream == "" || target.Model == "" {
		return
	}
	member := buildMember(consumerID, capability, key)
	if s.rdb != nil {
		opCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), s.cfg.RedisTimeout)
		defer cancel()
		err := scriptSet.Run(opCtx, s.rdb, []string{redisLRUKey, redisValKey},
			member, encodeTarget(target), s.cfg.TTL.Milliseconds(), s.cfg.MaxEntries,
		).Err()
		if err != nil {
			s.log.Warn("affinity redis store failed; failing open", "error", err)
		}
		return
	}

	expiresAt := s.now().Add(s.cfg.TTL)
	s.mu.Lock()
	defer s.mu.Unlock()
	if elem, ok := s.entries[member]; ok {
		entry := elem.Value.(*lruEntry)
		entry.target = target
		entry.expiresAt = expiresAt
		s.order.MoveToFront(elem)
		return
	}
	elem := s.order.PushFront(&lruEntry{
		key:       member,
		target:    target,
		expiresAt: expiresAt,
	})
	s.entries[member] = elem
	for s.order.Len() > s.cfg.MaxEntries {
		oldest := s.order.Back()
		if oldest == nil {
			break
		}
		s.order.Remove(oldest)
		delete(s.entries, oldest.Value.(*lruEntry).key)
	}
}

// Forget removes any remembered binding for (consumerID, capability, key).
// Redis errors fail open and only log a warning.
func (s *Store) Forget(ctx context.Context, consumerID, capability, key string) {
	if s == nil || key == "" || capability == "" {
		return
	}
	member := buildMember(consumerID, capability, key)
	if s.rdb != nil {
		opCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), s.cfg.RedisTimeout)
		defer cancel()
		if err := scriptDel.Run(opCtx, s.rdb, []string{redisLRUKey, redisValKey}, member).Err(); err != nil {
			s.log.Warn("affinity redis delete failed; failing open", "error", err)
		}
		return
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if elem, ok := s.entries[member]; ok {
		s.order.Remove(elem)
		delete(s.entries, member)
	}
}

func buildMember(consumerID, capability, key string) string {
	sum := sha256.Sum256([]byte(consumerID + "\x00" + capability + "\x00" + key))
	return hex.EncodeToString(sum[:16])
}

func encodeTarget(target Target) string {
	raw, err := json.Marshal(target)
	if err != nil {
		return ""
	}
	return string(raw)
}

func parseTarget(raw string) (Target, bool) {
	if strings.HasPrefix(raw, "{") {
		var target Target
		if err := json.Unmarshal([]byte(raw), &target); err != nil {
			return Target{}, false
		}
		if target.Upstream == "" || target.Model == "" {
			return Target{}, false
		}
		return target, true
	}
	// Legacy NUL-delimited format ("<upstream>\x00<model>") written by older instances.
	upstream, model, ok := strings.Cut(raw, "\x00")
	if !ok || upstream == "" || model == "" || strings.ContainsRune(model, 0) {
		return Target{}, false
	}
	return Target{Upstream: upstream, Model: model, CrossTurnEligible: true}, true
}
