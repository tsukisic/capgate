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
	"sync/atomic"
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
	WatermarkTTL          time.Duration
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
	if cfg.WatermarkTTL == 0 {
		cfg.WatermarkTTL = WatermarkTTL(10*time.Minute, cfg.NegativeKeyTTL, cfg.PGFallbackTimeout)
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
	wm      *WatermarkMap
	wmTTL   time.Duration
}

type keyLRUItem struct {
	key   string
	entry cachedKeyEntry
}

func newKeyLRU(maxSize int, wmTTL time.Duration) *keyLRU {
	if maxSize < 1 {
		maxSize = 1
	}
	return &keyLRU{
		maxSize: maxSize,
		list:    list.New(),
		items:   make(map[string]*list.Element),
		wm:      NewWatermarkMap(),
		wmTTL:   wmTTL,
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
	if !item.entry.negative {
		p := item.entry.principal
		if c.wm.IsStale(p.EntitlementEpoch, now,
			[2]string{WatermarkScopeKey, key},
			[2]string{WatermarkScopeConsumer, p.ConsumerID},
			[2]string{WatermarkScopePlan, p.PlanID},
		) {
			c.list.Remove(elem)
			delete(c.items, key)
			return cachedKeyEntry{}, false
		}
	}
	c.list.MoveToFront(elem)
	return item.entry, true
}

func (c *keyLRU) setIfFresh(key string, entry cachedKeyEntry, now time.Time) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !entry.negative {
		p := entry.principal
		if c.wm.IsStale(p.EntitlementEpoch, now,
			[2]string{WatermarkScopeKey, key},
			[2]string{WatermarkScopeConsumer, p.ConsumerID},
			[2]string{WatermarkScopePlan, p.PlanID},
		) {
			return false
		}
	}
	if elem, ok := c.items[key]; ok {
		elem.Value.(*keyLRUItem).entry = entry
		c.list.MoveToFront(elem)
		return true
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
	return true
}

func (c *keyLRU) isStale(hexHash, consumerID, planID string, epoch int64, now time.Time) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.wm.IsStale(epoch, now,
		[2]string{WatermarkScopeKey, hexHash},
		[2]string{WatermarkScopeConsumer, consumerID},
		[2]string{WatermarkScopePlan, planID},
	)
}

func (c *keyLRU) advanceWatermark(kind, id string, epoch int64, now time.Time) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	advanced := c.wm.Advance(kind, id, epoch, now, c.wmTTL)
	switch kind {
	case WatermarkScopeKey:
		if elem, ok := c.items[id]; ok {
			item := elem.Value.(*keyLRUItem)
			if !item.entry.negative && item.entry.principal.EntitlementEpoch < epoch {
				c.list.Remove(elem)
				delete(c.items, id)
			}
		}
	case WatermarkScopeConsumer:
		for elem := c.list.Front(); elem != nil; {
			next := elem.Next()
			item := elem.Value.(*keyLRUItem)
			if !item.entry.negative && item.entry.principal.ConsumerID == id && item.entry.principal.EntitlementEpoch < epoch {
				c.list.Remove(elem)
				delete(c.items, item.key)
			}
			elem = next
		}
	case WatermarkScopePlan:
		for elem := c.list.Front(); elem != nil; {
			next := elem.Next()
			item := elem.Value.(*keyLRUItem)
			if !item.entry.negative && item.entry.principal.PlanID == id && item.entry.principal.EntitlementEpoch < epoch {
				c.list.Remove(elem)
				delete(c.items, item.key)
			}
			elem = next
		}
	}
	return advanced
}

func (c *keyLRU) len() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.list.Len()
}

type redisKeyPayload struct {
	ProjectID        string `json:"project_id"`
	ConsumerID       string `json:"consumer_id"`
	CallerID         string `json:"caller_id"`
	Kind             string `json:"kind"`
	PlanID           string `json:"plan_id"`
	ConsumerVersion  int64  `json:"consumer_version"`
	PlanVersion      int64  `json:"plan_version"`
	EntitlementEpoch int64  `json:"entitlement_epoch"`
}

// APIKeyCache provides a two-level (bounded L1 LRU + Redis key:{sha256}) cache
// for API key authentication with bounded negative caching, monotonic version
// watermarks, and per-key singleflight.
type APIKeyCache struct {
	db                   *gorm.DB
	redis                *redis.Client
	metrics              *metrics.Metrics
	l1                   *keyLRU
	l1TTL                time.Duration
	negTTL               time.Duration
	negMaxEntries        int
	pgFallbackTimeout    time.Duration
	sf                   singleflight.Group
	now                  func() time.Time
	beforeWriteBack      func(ctx context.Context, epoch int64)
	staleWriteRejections atomic.Int64
}

func NewAPIKeyCache(db *gorm.DB, rdb *redis.Client, cfg KeyCacheConfig, m *metrics.Metrics) *APIKeyCache {
	cfg = cfg.withDefaults()
	return &APIKeyCache{
		db:                db,
		redis:             rdb,
		metrics:           m,
		l1:                newKeyLRU(cfg.NegativeKeyMaxEntries, cfg.WatermarkTTL),
		l1TTL:             cfg.L1TTL,
		negTTL:            cfg.NegativeKeyTTL,
		negMaxEntries:     cfg.NegativeKeyMaxEntries,
		pgFallbackTimeout: cfg.PGFallbackTimeout,
		now:               time.Now,
	}
}

// WithBeforeWriteBackHook registers a synchronization hook invoked after a
// PostgreSQL fallback read succeeds and before L2/L1 write-back (for deterministic
// anti-resurrection tests).
func (c *APIKeyCache) WithBeforeWriteBackHook(fn func(ctx context.Context, epoch int64)) *APIKeyCache {
	c.beforeWriteBack = fn
	return c
}

// AdvanceLocalWatermark raises the in-process watermark for (scopeKind, scopeID)
// and immediately evicts any positive L1 entries whose entitlement_epoch is below epoch.
func (c *APIKeyCache) AdvanceLocalWatermark(scopeKind, scopeID string, epoch int64) bool {
	return c.l1.advanceWatermark(scopeKind, scopeID, epoch, c.now())
}

// StaleWriteRejections returns the number of stale PG write-backs rejected by
// Redis or local monotonic watermarks.
func (c *APIKeyCache) StaleWriteRejections() int64 {
	return c.staleWriteRejections.Load()
}

// L1Len reports the current in-process L1 entry count (for capacity-bound verification).
func (c *APIKeyCache) L1Len() int { return c.l1.len() }

// HasL1Entry reports whether rawKey is currently present in the in-process L1 cache.
func (c *APIKeyCache) HasL1Entry(rawKey string) bool {
	digest := sha256.Sum256([]byte(rawKey))
	hexHash := hex.EncodeToString(digest[:])
	_, ok := c.l1.get(hexHash, c.now())
	return ok
}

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
	now := c.now()

	if entry, ok := c.l1.get(hexHash, now); ok {
		if entry.negative {
			c.metrics.IncAPIKeyCache("hit_negative")
			return Principal{}, false
		}
		c.metrics.IncAPIKeyCache("hit_positive")
		return entry.principal, true
	}

	ch := c.sf.DoChan(hexHash, func() (any, error) {
		now := c.now()
		if entry, ok := c.l1.get(hexHash, now); ok {
			if entry.negative {
				c.metrics.IncAPIKeyCache("hit_negative")
				return keyLookupResult{found: false}, nil
			}
			c.metrics.IncAPIKeyCache("hit_positive")
			return keyLookupResult{principal: entry.principal, found: true}, nil
		}

		// L2 Redis check: pipeline GET + PTTL + key watermark so L1 inherits L2 remaining TTL
		// and stale entries are never promoted to L1.
		if c.redis != nil {
			l2Ctx, l2Cancel := context.WithTimeout(context.Background(), c.pgFallbackTimeout)
			pipe := c.redis.Pipeline()
			redisKey := KeyCacheKey(hexHash)
			getCmd := pipe.Get(l2Ctx, redisKey)
			ttlCmd := pipe.PTTL(l2Ctx, redisKey)
			wmKeyCmd := pipe.Get(l2Ctx, KeyWatermarkKey(hexHash))
			_, _ = pipe.Exec(l2Ctx)
			l2Cancel()

			getErr := getCmd.Err()
			wmKey, wmKeyErr := ParseOptionalWatermark(wmKeyCmd)
			if getErr == nil && ttlCmd.Err() == nil && wmKeyErr == nil {
				val := getCmd.Val()
				remTTL := ttlCmd.Val()
				if remTTL > 0 {
					if val == "none" {
						ttl := min(remTTL, c.negTTL)
						c.l1.setIfFresh(hexHash, cachedKeyEntry{negative: true, expiresAt: c.now().Add(ttl)}, c.now())
						c.metrics.IncAPIKeyCache("hit_negative")
						return keyLookupResult{found: false}, nil
					}
					var payload redisKeyPayload
					if json.Unmarshal([]byte(val), &payload) == nil && payload.ConsumerID != "" {
						stale := wmKey > payload.EntitlementEpoch ||
							c.l1.isStale(hexHash, payload.ConsumerID, payload.PlanID, payload.EntitlementEpoch, c.now())
						if !stale {
							wmCtx, wmCancel := context.WithTimeout(context.Background(), c.pgFallbackTimeout)
							wmPipe := c.redis.Pipeline()
							wmConsCmd := wmPipe.Get(wmCtx, ConsumerWatermarkKey(payload.ConsumerID))
							wmPlanCmd := wmPipe.Get(wmCtx, PlanWatermarkKey(payload.PlanID))
							_, _ = wmPipe.Exec(wmCtx)
							wmCancel()

							wmCons, wmConsErr := ParseOptionalWatermark(wmConsCmd)
							wmPlan, wmPlanErr := ParseOptionalWatermark(wmPlanCmd)
							if wmConsErr != nil || wmPlanErr != nil {
								c.metrics.IncAPIKeyCache("error")
								stale = true
							} else if wmCons > payload.EntitlementEpoch || wmPlan > payload.EntitlementEpoch {
								stale = true
							}
						}
						if !stale {
							p := Principal{
								ProjectID:        payload.ProjectID,
								ConsumerID:       payload.ConsumerID,
								CallerID:         payload.CallerID,
								Kind:             payload.Kind,
								PlanID:           payload.PlanID,
								ConsumerVersion:  payload.ConsumerVersion,
								PlanVersion:      payload.PlanVersion,
								EntitlementEpoch: payload.EntitlementEpoch,
							}
							ttl := min(remTTL, jitterDuration(c.l1TTL))
							nowWrite := c.now()
							if c.l1.setIfFresh(hexHash, cachedKeyEntry{principal: p, expiresAt: nowWrite.Add(ttl)}, nowWrite) {
								c.metrics.IncAPIKeyCache("hit_positive")
								return keyLookupResult{principal: p, found: true}, nil
							}
						}
					}
				}
			} else if !errors.Is(getErr, redis.Nil) {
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
			       p.id AS plan_id, c.version AS consumer_version, p.version AS plan_version,
			       GREATEST(c.entitlement_epoch, p.entitlement_epoch) AS entitlement_epoch
			FROM gw.api_keys k
			JOIN gw.consumers c ON c.id = k.consumer_id
			JOIN gw.plans p ON p.id = c.plan_id AND p.project_id = c.project_id
			WHERE k.key_hash = ? AND k.revoked_at IS NULL AND c.disabled_at IS NULL
			  AND c.kind IN ('client', 'end_user')`, digest[:]).Scan(&principal)
		if res.Error != nil {
			return keyLookupResult{found: false}, res.Error
		}
		if res.RowsAffected == 1 {
			if c.beforeWriteBack != nil {
				c.beforeWriteBack(ctx, principal.EntitlementEpoch)
			}
			posTTL := jitterDuration(c.negTTL)
			allowL1 := true
			if c.redis != nil {
				if data, err := json.Marshal(redisKeyPayload{
					ProjectID:        principal.ProjectID,
					ConsumerID:       principal.ConsumerID,
					CallerID:         principal.CallerID,
					Kind:             principal.Kind,
					PlanID:           principal.PlanID,
					ConsumerVersion:  principal.ConsumerVersion,
					PlanVersion:      principal.PlanVersion,
					EntitlementEpoch: principal.EntitlementEpoch,
				}); err == nil {
					wCtx, wCancel := context.WithTimeout(context.Background(), c.pgFallbackTimeout)
					written, wmErr := CacheSetIfFresh(
						wCtx, c.redis,
						KeyCacheKey(hexHash), data, posTTL, principal.EntitlementEpoch,
						KeyWatermarkKey(hexHash),
						ConsumerWatermarkKey(principal.ConsumerID),
						PlanWatermarkKey(principal.PlanID),
					)
					if wmErr != nil {
						c.metrics.IncEntitlementWatermark("error")
					} else if !written {
						allowL1 = false
						c.staleWriteRejections.Add(1)
						c.metrics.IncEntitlementWatermark("rejected_stale")
					} else {
						_ = c.redis.ZRem(wCtx, negKeyLRUKey, hexHash).Err()
					}
					wCancel()
				}
			}
			if allowL1 {
				l1TTL := min(posTTL, jitterDuration(c.l1TTL))
				nowWrite := c.now()
				if !c.l1.setIfFresh(hexHash, cachedKeyEntry{principal: principal, expiresAt: nowWrite.Add(l1TTL)}, nowWrite) {
					c.staleWriteRejections.Add(1)
					c.metrics.IncEntitlementWatermark("rejected_stale")
				}
			}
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
		nowWrite := c.now()
		c.l1.setIfFresh(hexHash, cachedKeyEntry{negative: true, expiresAt: nowWrite.Add(negTTL)}, nowWrite)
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
