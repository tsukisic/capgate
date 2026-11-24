package identity

import (
	"container/list"
	"context"
	"crypto/sha256"
	_ "embed"
	"encoding/hex"
	"encoding/json"
	"errors"
	"math/rand/v2"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/tsukisic/gateway/internal/metrics"
	"golang.org/x/sync/singleflight"
	"gorm.io/gorm"
)

// KeyCacheConfig configures API key L1/L2 caching and bounded negative cache limits.
type KeyCacheConfig struct {
	L1TTL                 time.Duration
	NegativeKeyTTL        time.Duration
	NegativeKeyMaxEntries int
	PGFallbackTimeout     time.Duration
}

func (cfg KeyCacheConfig) withDefaults() KeyCacheConfig {
	if cfg.L1TTL == 0 {
		cfg.L1TTL = 30 * time.Second
	}
	if cfg.NegativeKeyTTL == 0 {
		cfg.NegativeKeyTTL = 60 * time.Second
	}
	if cfg.NegativeKeyMaxEntries == 0 {
		cfg.NegativeKeyMaxEntries = 10000
	}
	if cfg.PGFallbackTimeout == 0 {
		cfg.PGFallbackTimeout = 2 * time.Second
	}
	return cfg
}

const negKeyLRUKey = "key:neg:lru"

//go:embed lua/neg_key_set.lua
var negKeySetLua string

var scriptNegKeySet = redis.NewScript(negKeySetLua)

// KeyCacheKey returns the Redis key for an API key SHA-256 hex digest.
func KeyCacheKey(sha256Hex string) string { return "key:" + sha256Hex }

type cachedKeyEntry struct {
	negative  bool
	principal Principal
	expiresAt time.Time
}

type keyLRU struct {
	mu      sync.Mutex
	maxSize int
	list    *list.List
	items   map[string]*list.Element
}

type keyLRUItem struct {
	key   string
	entry cachedKeyEntry
}

func newKeyLRU(maxSize int) *keyLRU {
	if maxSize < 1 {
		maxSize = 1
	}
	return &keyLRU{
		maxSize: maxSize,
		list:    list.New(),
		items:   make(map[string]*list.Element),
	}
}

func (c *keyLRU) get(key string, now time.Time) (cachedKeyEntry, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	elem, ok := c.items[key]
	if !ok {
		return cachedKeyEntry{}, false
	}
	item := elem.Value.(*keyLRUItem)
	if !now.Before(item.entry.expiresAt) {
		c.list.Remove(elem)
		delete(c.items, key)
		return cachedKeyEntry{}, false
	}
	c.list.MoveToFront(elem)
	return item.entry, true
}

func (c *keyLRU) set(key string, entry cachedKeyEntry) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if elem, ok := c.items[key]; ok {
		elem.Value.(*keyLRUItem).entry = entry
		c.list.MoveToFront(elem)
		return
	}
	elem := c.list.PushFront(&keyLRUItem{key: key, entry: entry})
	c.items[key] = elem
	for c.list.Len() > c.maxSize {
		back := c.list.Back()
		if back == nil {
			break
		}
		c.list.Remove(back)
		delete(c.items, back.Value.(*keyLRUItem).key)
	}
}

func (c *keyLRU) len() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.list.Len()
}

type redisKeyPayload struct {
	ProjectID       string `json:"project_id"`
	ConsumerID      string `json:"consumer_id"`
	CallerID        string `json:"caller_id"`
	Kind            string `json:"kind"`
	PlanID          string `json:"plan_id"`
	ConsumerVersion int64  `json:"consumer_version"`
	PlanVersion     int64  `json:"plan_version"`
}

// APIKeyCache provides a two-level (bounded L1 LRU + Redis key:{sha256}) cache
// for API key authentication with bounded negative caching and per-key singleflight.
type APIKeyCache struct {
	db                *gorm.DB
	redis             *redis.Client
	metrics           *metrics.Metrics
	l1                *keyLRU
	l1TTL             time.Duration
	negTTL            time.Duration
	negMaxEntries     int
	pgFallbackTimeout time.Duration
	sf                singleflight.Group
}

func NewAPIKeyCache(db *gorm.DB, rdb *redis.Client, cfg KeyCacheConfig, m *metrics.Metrics) *APIKeyCache {
	cfg = cfg.withDefaults()
	return &APIKeyCache{
		db:                db,
		redis:             rdb,
		metrics:           m,
		l1:                newKeyLRU(cfg.NegativeKeyMaxEntries),
		l1TTL:             cfg.L1TTL,
		negTTL:            cfg.NegativeKeyTTL,
		negMaxEntries:     cfg.NegativeKeyMaxEntries,
		pgFallbackTimeout: cfg.PGFallbackTimeout,
	}
}

// L1Len reports the current in-process L1 entry count (for capacity-bound verification).
func (c *APIKeyCache) L1Len() int { return c.l1.len() }

// Resolver returns an identity.Resolver backed by this cache.
func (c *APIKeyCache) Resolver(kbServiceToken string) Resolver {
	return cachedAPIKeyResolver{cache: c, kbServiceToken: kbServiceToken}
}

type cachedAPIKeyResolver struct {
	cache          *APIKeyCache
	kbServiceToken string
}

func (r cachedAPIKeyResolver) Resolve(req *http.Request) (Principal, bool) {
	if MatchesBearer(req, r.kbServiceToken) {
		return Principal{CallerID: KBCallerID, Kind: KindService}, true
	}
	key, ok := strings.CutPrefix(req.Header.Get("Authorization"), "Bearer ")
	if !ok || key == "" {
		return Principal{}, false
	}
	return r.cache.ResolveKey(req.Context(), key)
}

type keyLookupResult struct {
	principal Principal
	found     bool
}

// ResolveKey resolves a raw API key through L1 LRU -> Redis key:{sha256} -> PostgreSQL.
func (c *APIKeyCache) ResolveKey(ctx context.Context, rawKey string) (Principal, bool) {
	digest := sha256.Sum256([]byte(rawKey))
	hexHash := hex.EncodeToString(digest[:])
	now := time.Now()

	if entry, ok := c.l1.get(hexHash, now); ok {
		if entry.negative {
			c.metrics.IncAPIKeyCache("hit_negative")
			return Principal{}, false
		}
		c.metrics.IncAPIKeyCache("hit_positive")
		return entry.principal, true
	}

	ch := c.sf.DoChan(hexHash, func() (any, error) {
		now := time.Now()
		if entry, ok := c.l1.get(hexHash, now); ok {
			if entry.negative {
				c.metrics.IncAPIKeyCache("hit_negative")
				return keyLookupResult{found: false}, nil
			}
			c.metrics.IncAPIKeyCache("hit_positive")
			return keyLookupResult{principal: entry.principal, found: true}, nil
		}

		// L2 Redis check: pipeline GET + PTTL so L1 inherits L2 remaining TTL.
		if c.redis != nil {
			l2Ctx, l2Cancel := context.WithTimeout(context.Background(), c.pgFallbackTimeout)
			pipe := c.redis.Pipeline()
			redisKey := KeyCacheKey(hexHash)
			getCmd := pipe.Get(l2Ctx, redisKey)
			ttlCmd := pipe.PTTL(l2Ctx, redisKey)
			_, pipeErr := pipe.Exec(l2Ctx)
			l2Cancel()

			if pipeErr == nil {
				val, err := getCmd.Result()
				remTTL := ttlCmd.Val()
				if err == nil && remTTL > 0 {
					if val == "none" {
						ttl := min(remTTL, c.negTTL)
						c.l1.set(hexHash, cachedKeyEntry{negative: true, expiresAt: time.Now().Add(ttl)})
						c.metrics.IncAPIKeyCache("hit_negative")
						return keyLookupResult{found: false}, nil
					}
					var payload redisKeyPayload
					if json.Unmarshal([]byte(val), &payload) == nil && payload.ConsumerID != "" {
						p := Principal{
							ProjectID:       payload.ProjectID,
							ConsumerID:      payload.ConsumerID,
							CallerID:        payload.CallerID,
							Kind:            payload.Kind,
							PlanID:          payload.PlanID,
							ConsumerVersion: payload.ConsumerVersion,
							PlanVersion:     payload.PlanVersion,
						}
						ttl := min(remTTL, jitterDuration(c.l1TTL))
						c.l1.set(hexHash, cachedKeyEntry{principal: p, expiresAt: time.Now().Add(ttl)})
						c.metrics.IncAPIKeyCache("hit_positive")
						return keyLookupResult{principal: p, found: true}, nil
					}
				}
			} else if !errors.Is(pipeErr, redis.Nil) {
				c.metrics.IncAPIKeyCache("error")
			}
		}

		c.metrics.IncAPIKeyCache("miss")

		// Fallback to PostgreSQL with explicit timeout.
		pgCtx, pgCancel := context.WithTimeout(context.Background(), c.pgFallbackTimeout)
		defer pgCancel()

		var principal Principal
		res := c.db.WithContext(pgCtx).Raw(`
			SELECT c.project_id, c.id AS consumer_id, c.id AS caller_id, c.kind,
			       p.id AS plan_id, c.version AS consumer_version, p.version AS plan_version
			FROM gw.api_keys k
			JOIN gw.consumers c ON c.id = k.consumer_id
			JOIN gw.plans p ON p.id = c.plan_id AND p.project_id = c.project_id
			WHERE k.key_hash = ? AND k.revoked_at IS NULL AND c.disabled_at IS NULL
			  AND c.kind IN ('client', 'end_user')`, digest[:]).Scan(&principal)
		if res.Error != nil {
			return keyLookupResult{found: false}, res.Error
		}
		if res.RowsAffected == 1 {
			posTTL := jitterDuration(c.negTTL)
			if c.redis != nil {
				if data, err := json.Marshal(redisKeyPayload{
					ProjectID:       principal.ProjectID,
					ConsumerID:      principal.ConsumerID,
					CallerID:        principal.CallerID,
					Kind:            principal.Kind,
					PlanID:          principal.PlanID,
					ConsumerVersion: principal.ConsumerVersion,
					PlanVersion:     principal.PlanVersion,
				}); err == nil {
					wCtx, wCancel := context.WithTimeout(context.Background(), c.pgFallbackTimeout)
					pipe := c.redis.Pipeline()
					pipe.Set(wCtx, KeyCacheKey(hexHash), data, posTTL)
					pipe.ZRem(wCtx, negKeyLRUKey, hexHash)
					_, _ = pipe.Exec(wCtx)
					wCancel()
				}
			}
			l1TTL := min(posTTL, jitterDuration(c.l1TTL))
			c.l1.set(hexHash, cachedKeyEntry{principal: principal, expiresAt: time.Now().Add(l1TTL)})
			return keyLookupResult{principal: principal, found: true}, nil
		}

		// Invalid or revoked key: store bounded negative cache entry in Redis and L1.
		negTTL := c.negTTL
		if c.redis != nil {
			wCtx, wCancel := context.WithTimeout(context.Background(), c.pgFallbackTimeout)
			_ = scriptNegKeySet.Run(wCtx, c.redis,
				[]string{negKeyLRUKey, KeyCacheKey(hexHash)},
				hexHash, negTTL.Milliseconds(), c.negMaxEntries,
			).Err()
			wCancel()
		}
		c.l1.set(hexHash, cachedKeyEntry{negative: true, expiresAt: time.Now().Add(negTTL)})
		return keyLookupResult{found: false}, nil
	})

	select {
	case res := <-ch:
		if res.Err != nil {
			return Principal{}, false
		}
		out := res.Val.(keyLookupResult)
		return out.principal, out.found
	case <-ctx.Done():
		return Principal{}, false
	}
}

func jitterDuration(base time.Duration) time.Duration {
	if base <= 0 {
		return base
	}
	// Uniform random factor in [0.9, 1.1].
	factor := 0.9 + rand.Float64()*0.2
	d := time.Duration(float64(base) * factor)
	if d <= 0 {
		return time.Millisecond
	}
	return d
}
