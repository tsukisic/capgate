package identity

import (
	"context"
	"crypto/sha256"
	_ "embed"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/tsukisic/capgate/internal/metrics"
	"golang.org/x/sync/singleflight"
	"gorm.io/gorm"
)

// KeyCacheConfig configures API key L1/L2 caching and bounded negative cache limits.
type KeyCacheConfig struct {
	L1TTL                 time.Duration
	L2TTL                 time.Duration
	NegativeKeyTTL        time.Duration
	NegativeKeyMaxEntries int
	PGFallbackTimeout     time.Duration
	WatermarkTTL          time.Duration
}

func (cfg KeyCacheConfig) withDefaults() KeyCacheConfig {
	if cfg.L1TTL == 0 {
		cfg.L1TTL = 30 * time.Second
	}
	if cfg.L2TTL == 0 {
		cfg.L2TTL = 10 * time.Minute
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
		cfg.WatermarkTTL = WatermarkTTL(cfg.L2TTL, cfg.NegativeKeyTTL, cfg.PGFallbackTimeout)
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
}

func keyEntryWatermarkMeta(key string, entry cachedKeyEntry) WatermarkMeta {
	if entry.negative {
		return WatermarkMeta{Skip: true}
	}
	p := entry.principal
	return WatermarkMeta{
		Epoch: p.EntitlementEpoch,
		Scopes: [3][2]string{
			{WatermarkScopeKey, key},
			{WatermarkScopeConsumer, p.ConsumerID},
			{WatermarkScopePlan, p.PlanID},
		},
		ScopeCount: 3,
	}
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
	l1                   *WatermarkLRU[cachedKeyEntry]
	l1TTL                time.Duration
	l2TTL                time.Duration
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
		l1:                NewWatermarkLRU(cfg.NegativeKeyMaxEntries, cfg.WatermarkTTL, WatermarkScopeKey, keyEntryWatermarkMeta),
		l1TTL:             cfg.L1TTL,
		l2TTL:             cfg.L2TTL,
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
	return c.l1.AdvanceWatermark(scopeKind, scopeID, epoch, c.now())
}

// StaleWriteRejections returns the number of stale PG write-backs rejected by
// Redis or local monotonic watermarks.
func (c *APIKeyCache) StaleWriteRejections() int64 {
	return c.staleWriteRejections.Load()
}

// L1Len reports the current in-process L1 entry count (for capacity-bound verification).
func (c *APIKeyCache) L1Len() int { return c.l1.Len() }

// HasL1Entry reports whether rawKey is currently present in the in-process L1 cache.
func (c *APIKeyCache) HasL1Entry(rawKey string) bool {
	digest := sha256.Sum256([]byte(rawKey))
	hexHash := hex.EncodeToString(digest[:])
	_, _, ok := c.l1.Get(hexHash, c.now())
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
	if result, hit := c.lookupL1(hexHash); hit {
		return result.principal, result.found
	}

	ch := c.sf.DoChan(hexHash, func() (any, error) {
		if result, hit := c.lookupL1(hexHash); hit {
			return result, nil
		}
		if result, hit := c.lookupL2(hexHash); hit {
			return result, nil
		}
		c.metrics.IncAPIKeyCache("miss")
		return c.loadFromPG(ctx, hexHash, digest)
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

// A hit with found=false is a cached rejection and must not fall through to PG.
func (c *APIKeyCache) lookupL1(hexHash string) (keyLookupResult, bool) {
	entry, _, ok := c.l1.Get(hexHash, c.now())
	if !ok {
		return keyLookupResult{}, false
	}
	if entry.negative {
		c.metrics.IncAPIKeyCache("hit_negative")
		return keyLookupResult{}, true
	}
	c.metrics.IncAPIKeyCache("hit_positive")
	return keyLookupResult{principal: entry.principal, found: true}, true
}

func (c *APIKeyCache) lookupL2(hexHash string) (keyLookupResult, bool) {
	if c.redis == nil {
		return keyLookupResult{}, false
	}
	// L2 Redis check: pipeline GET + PTTL + key watermark so L1 inherits L2 remaining TTL
	// and stale entries are never promoted to L1.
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
	if getErr != nil || ttlCmd.Err() != nil || wmKeyErr != nil {
		if !errors.Is(getErr, redis.Nil) {
			c.metrics.IncAPIKeyCache("error")
		}
		return keyLookupResult{}, false
	}
	val := getCmd.Val()
	remTTL := ttlCmd.Val()
	if remTTL <= 0 {
		return keyLookupResult{}, false
	}
	if val == "none" {
		ttl := min(remTTL, c.negTTL)
		nowWrite := c.now()
		c.l1.SetIfFresh(hexHash, cachedKeyEntry{negative: true}, nowWrite.Add(ttl), nowWrite)
		c.metrics.IncAPIKeyCache("hit_negative")
		return keyLookupResult{}, true
	}
	var payload redisKeyPayload
	if json.Unmarshal([]byte(val), &payload) != nil || payload.ConsumerID == "" {
		return keyLookupResult{}, false
	}
	stale := wmKey > payload.EntitlementEpoch ||
		c.l1.IsStale(payload.EntitlementEpoch, c.now(),
			[2]string{WatermarkScopeKey, hexHash},
			[2]string{WatermarkScopeConsumer, payload.ConsumerID},
			[2]string{WatermarkScopePlan, payload.PlanID},
		)
	if stale || !c.remoteWatermarksAllow(payload) {
		return keyLookupResult{}, false
	}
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
	ttl := min(remTTL, JitterDuration(c.l1TTL))
	nowWrite := c.now()
	if !c.l1.SetIfFresh(hexHash, cachedKeyEntry{principal: p}, nowWrite.Add(ttl), nowWrite) {
		return keyLookupResult{}, false
	}
	c.metrics.IncAPIKeyCache("hit_positive")
	return keyLookupResult{principal: p, found: true}, true
}

func (c *APIKeyCache) remoteWatermarksAllow(payload redisKeyPayload) bool {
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
		return false
	}
	return wmCons <= payload.EntitlementEpoch && wmPlan <= payload.EntitlementEpoch
}

func (c *APIKeyCache) loadFromPG(ctx context.Context, hexHash string, digest [sha256.Size]byte) (keyLookupResult, error) {
	pgCtx, pgCancel := context.WithTimeout(context.Background(), c.pgFallbackTimeout)
	defer pgCancel()

	for attempt := range 2 {
		var principal Principal
		res := c.db.WithContext(pgCtx).Raw(`
			SELECT c.project_id, c.id AS consumer_id, c.id AS caller_id, c.kind,
			       p.id AS plan_id, c.version AS consumer_version, p.version AS plan_version,
			       GREATEST(c.entitlement_epoch, p.entitlement_epoch) AS entitlement_epoch
			FROM capgate.api_keys k
			JOIN capgate.consumers c ON c.id = k.consumer_id
			JOIN capgate.plans p ON p.id = c.plan_id AND p.project_id = c.project_id
			WHERE k.key_hash = ? AND k.revoked_at IS NULL AND c.disabled_at IS NULL
			  AND c.kind IN ('client', 'end_user')`, digest[:]).Scan(&principal)
		if res.Error != nil {
			return keyLookupResult{found: false}, res.Error
		}
		if res.RowsAffected != 1 {
			c.writeBackNegative(hexHash)
			return keyLookupResult{}, nil
		}
		if !c.writeBackPositive(ctx, hexHash, principal, attempt == 0) {
			return keyLookupResult{principal: principal, found: true}, nil
		}
	}
	// Still stale after one bounded PostgreSQL re-query: fail closed without
	// poisoning the negative cache for this write-back race.
	return keyLookupResult{found: false}, nil
}

// writeBackPositive writes the principal to L2 and L1 and reports whether either
// monotonic watermark rejected it as stale.
func (c *APIKeyCache) writeBackPositive(ctx context.Context, hexHash string, principal Principal, callHook bool) bool {
	if callHook && c.beforeWriteBack != nil {
		c.beforeWriteBack(ctx, principal.EntitlementEpoch)
	}
	scopes := [3][2]string{
		{WatermarkScopeKey, hexHash},
		{WatermarkScopeConsumer, principal.ConsumerID},
		{WatermarkScopePlan, principal.PlanID},
	}
	if c.l1.IsStale(principal.EntitlementEpoch, c.now(), scopes[:]...) {
		c.staleWriteRejections.Add(1)
		c.metrics.IncEntitlementWatermark("rejected_stale")
		return true
	}
	posTTL := JitterDuration(c.l2TTL)
	allowL1 := true
	stale := false
	redisWritten := false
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
				stale = true
				c.staleWriteRejections.Add(1)
				c.metrics.IncEntitlementWatermark("rejected_stale")
			} else {
				redisWritten = true
				_ = c.redis.ZRem(wCtx, negKeyLRUKey, hexHash).Err()
			}
			wCancel()
		}
	}
	if allowL1 {
		l1TTL := min(posTTL, JitterDuration(c.l1TTL))
		nowWrite := c.now()
		if !c.l1.SetIfFresh(hexHash, cachedKeyEntry{principal: principal}, nowWrite.Add(l1TTL), nowWrite) {
			stale = true
			c.staleWriteRejections.Add(1)
			c.metrics.IncEntitlementWatermark("rejected_stale")
			if redisWritten {
				higher := c.l1.HigherWatermarks(principal.EntitlementEpoch, c.now(), scopes[:]...)
				if len(higher) > 0 {
					pCtx, pCancel := context.WithTimeout(context.Background(), c.pgFallbackTimeout)
					if _, err := AdvanceLocalWatermarks(pCtx, c.redis, higher, KeyCacheKey(hexHash)); err != nil {
						c.metrics.IncEntitlementWatermark("error")
					}
					pCancel()
				}
			}
		}
	}
	return stale
}

func (c *APIKeyCache) writeBackNegative(hexHash string) {
	// Invalid or revoked key: store bounded negative cache entry in Redis and L1.
	negTTL := c.negTTL
	if c.redis != nil {
		wCtx, wCancel := context.WithTimeout(context.Background(), c.pgFallbackTimeout)
		if err := scriptNegKeySet.Run(wCtx, c.redis,
			[]string{negKeyLRUKey, KeyCacheKey(hexHash)},
			hexHash, negTTL.Milliseconds(), c.negMaxEntries,
		).Err(); err != nil {
			c.metrics.IncAPIKeyCache("error")
		}
		wCancel()
	}
	nowWrite := c.now()
	c.l1.SetIfFresh(hexHash, cachedKeyEntry{negative: true}, nowWrite.Add(negTTL), nowWrite)
}
