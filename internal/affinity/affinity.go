// Package affinity provides best-effort soft prompt-cache affinity hints that
// keep consecutive turns of a conversation on the same upstream candidate to
// preserve KV prefix caches while retaining full fallback when that candidate
// is busy or unavailable.
package affinity

import (
	"container/list"
	"context"
	"crypto/rand"
	"crypto/sha256"
	_ "embed"
	"encoding/hex"
	"encoding/json"
	"errors"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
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

type wireTarget struct {
	Upstream          string `json:"u"`
	Model             string `json:"m"`
	CrossTurnEligible bool   `json:"c,omitempty"`
	StoodIn           bool   `json:"s,omitempty"`
	Version           string `json:"v,omitempty"`
}

type lruEntry struct {
	key       string
	target    Target
	version   string
	expiresAt time.Time
}

// Store stores soft affinity bindings in Redis when configured (globally
// bounded LRU shared across gateway replicas, fail-open on Redis errors) or in
// a bounded in-memory LRU for single-instance deployments.
type Store struct {
	rdb           *redis.Client
	cfg           Config
	log           *slog.Logger
	now           func() time.Time
	versionPrefix string
	versionSeq    atomic.Uint64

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
	var prefixBuf [4]byte
	_, _ = rand.Read(prefixBuf[:])
	s := &Store{
		cfg:           cfg,
		log:           log,
		now:           time.Now,
		versionPrefix: hex.EncodeToString(prefixBuf[:]),
	}
	if rdb != nil {
		s.rdb = rdb.WithTimeout(cfg.RedisTimeout)
	} else {
		s.entries = make(map[string]*list.Element)
		s.order = list.New()
	}
	return s
}

func (s *Store) nextVersion() string {
	return s.versionPrefix + "-" + strconv.FormatUint(s.versionSeq.Add(1), 36)
}

// Lookup returns the remembered candidate for (consumerID, capability, key).
// Redis errors fail open and return (Target{}, false).
func (s *Store) Lookup(ctx context.Context, consumerID, capability, key string) (Target, bool) {
	target, _, ok := s.LookupVersioned(ctx, consumerID, capability, key)
	return target, ok
}

// LookupVersioned returns the remembered candidate and an opaque version token
// suitable for conditional deletion via ForgetIfMatch.
func (s *Store) LookupVersioned(ctx context.Context, consumerID, capability, key string) (Target, string, bool) {
	if s == nil || key == "" || capability == "" {
		return Target{}, "", false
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
			return Target{}, "", false
		}
		target, ok := parseTarget(raw)
		if !ok {
			return Target{}, "", false
		}
		return target, raw, true
	}

	now := s.now()
	s.mu.Lock()
	defer s.mu.Unlock()
	elem, ok := s.entries[member]
	if !ok {
		return Target{}, "", false
	}
	entry := elem.Value.(*lruEntry)
	if !now.Before(entry.expiresAt) {
		s.order.Remove(elem)
		delete(s.entries, member)
		return Target{}, "", false
	}
	s.order.MoveToFront(elem)
	return entry.target, entry.version, true
}

// Remember records the winning candidate with a refreshed TTL and enforces the
// global MaxEntries ceiling. Redis errors fail open and only log a warning.
func (s *Store) Remember(ctx context.Context, consumerID, capability, key string, target Target) {
	if s == nil || key == "" || capability == "" || target.Upstream == "" || target.Model == "" {
		return
	}
	member := buildMember(consumerID, capability, key)
	version := s.nextVersion()
	if s.rdb != nil {
		opCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), s.cfg.RedisTimeout)
		defer cancel()
		err := scriptSet.Run(opCtx, s.rdb, []string{redisLRUKey, redisValKey},
			member, encodeTargetVersioned(target, version), s.cfg.TTL.Milliseconds(), s.cfg.MaxEntries,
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
		entry.version = version
		entry.expiresAt = expiresAt
		s.order.MoveToFront(elem)
		return
	}
	elem := s.order.PushFront(&lruEntry{
		key:       member,
		target:    target,
		version:   version,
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
	s.forget(ctx, consumerID, capability, key, "")
}

// ForgetIfMatch removes the remembered binding only if its current stored
// version matches expectedVersion observed earlier by LookupVersioned.
func (s *Store) ForgetIfMatch(ctx context.Context, consumerID, capability, key, expectedVersion string) {
	if expectedVersion == "" {
		return
	}
	s.forget(ctx, consumerID, capability, key, expectedVersion)
}

func (s *Store) forget(ctx context.Context, consumerID, capability, key, expectedVersion string) {
	if s == nil || key == "" || capability == "" {
		return
	}
	member := buildMember(consumerID, capability, key)
	if s.rdb != nil {
		opCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), s.cfg.RedisTimeout)
		defer cancel()
		if err := scriptDel.Run(opCtx, s.rdb, []string{redisLRUKey, redisValKey}, member, expectedVersion).Err(); err != nil {
			s.log.Warn("affinity redis delete failed; failing open", "error", err)
		}
		return
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if elem, ok := s.entries[member]; ok {
		entry := elem.Value.(*lruEntry)
		if expectedVersion != "" && entry.version != expectedVersion {
			return
		}
		s.order.Remove(elem)
		delete(s.entries, member)
	}
}

func buildMember(consumerID, capability, key string) string {
	sum := sha256.Sum256([]byte(consumerID + "\x00" + capability + "\x00" + key))
	return hex.EncodeToString(sum[:16])
}

func encodeTarget(target Target) string {
	return encodeTargetVersioned(target, "")
}

func encodeTargetVersioned(target Target, version string) string {
	raw, err := json.Marshal(wireTarget{
		Upstream:          target.Upstream,
		Model:             target.Model,
		CrossTurnEligible: target.CrossTurnEligible,
		StoodIn:           target.StoodIn,
		Version:           version,
	})
	if err != nil {
		return ""
	}
	return string(raw)
}

func parseTarget(raw string) (Target, bool) {
	if strings.HasPrefix(raw, "{") {
		var wt wireTarget
		if err := json.Unmarshal([]byte(raw), &wt); err != nil {
			return Target{}, false
		}
		if wt.Upstream == "" || wt.Model == "" {
			return Target{}, false
		}
		return Target{
			Upstream:          wt.Upstream,
			Model:             wt.Model,
			CrossTurnEligible: wt.CrossTurnEligible,
			StoodIn:           wt.StoodIn,
		}, true
	}
	// Legacy NUL-delimited format ("<upstream>\x00<model>") written by older instances.
	upstream, model, ok := strings.Cut(raw, "\x00")
	if !ok || upstream == "" || model == "" || strings.ContainsRune(model, 0) {
		return Target{}, false
	}
	return Target{Upstream: upstream, Model: model, CrossTurnEligible: true}, true
}
