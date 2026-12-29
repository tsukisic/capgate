package entitlement

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/tsukisic/capgate/internal/identity"
	"github.com/tsukisic/capgate/internal/metrics"
	"golang.org/x/sync/singleflight"
	"gorm.io/gorm"
)

// CacheConfig configures L1/L2 entitlement caching bounds, watermark retention,
// and fallback timeout.
type CacheConfig struct {
	L1TTL             time.Duration
	L1Size            int
	L2TTL             time.Duration
	PGFallbackTimeout time.Duration
	WatermarkTTL      time.Duration
}

func (cfg CacheConfig) withDefaults() CacheConfig {
	if cfg.L1TTL == 0 {
		cfg.L1TTL = 30 * time.Second
	}
	if cfg.L1Size == 0 {
		cfg.L1Size = 4096
	}
	if cfg.L2TTL == 0 {
		cfg.L2TTL = 10 * time.Minute
	}
	if cfg.PGFallbackTimeout == 0 {
		cfg.PGFallbackTimeout = 2 * time.Second
	}
	if cfg.WatermarkTTL == 0 {
		cfg.WatermarkTTL = identity.WatermarkTTL(cfg.L2TTL, 60*time.Second, cfg.PGFallbackTimeout)
	}
	return cfg
}

// ErrStaleWatermark reports that a PostgreSQL entitlement re-read remained
// behind a monotonic cache watermark after one bounded retry.
var ErrStaleWatermark = errors.New("entitlement: stale watermark after bounded pg recheck")

// CacheKey returns the L2 Redis key for a consumer's entitlement snapshot.
func CacheKey(consumerID string) string { return "ent:" + consumerID }

// WatermarkKey returns the Redis key for monotonic entitlement watermarks
// (ent:wm:{scope}).
func WatermarkKey(scope string) string { return identity.WatermarkKey(scope) }

// WatermarkTTL computes the minimum safe retention duration for monotonic
// watermarks (>= L2 TTL with jitter + in-flight PG fallback timeout).
func WatermarkTTL(l2TTL, keyTTL, pgFallbackTimeout time.Duration) time.Duration {
	return identity.WatermarkTTL(l2TTL, keyTTL, pgFallbackTimeout)
}

// CachedRecord is the JSON payload persisted in Redis ent:{cid}. It retains
// permission versions and the monotonic entitlement_epoch in Version.
type CachedRecord struct {
	ProjectID       string  `json:"project_id"`
	ConsumerID      string  `json:"consumer_id"`
	PlanID          string  `json:"plan_id"`
	ConsumerVersion int64   `json:"consumer_version"`
	PlanVersion     int64   `json:"plan_version"`
	Version         int64   `json:"version"`
	Disabled        bool    `json:"disabled,omitempty"`
	Plan            Plan    `json:"plan"`
	Grants          []Grant `json:"grants"`
}

func (r CachedRecord) toSnapshot() *Snapshot {
	caps := make(map[string]json.RawMessage, len(r.Plan.Capabilities))
	maps.Copy(caps, r.Plan.Capabilities)
	var tpm *int32
	if r.Plan.TPM != nil {
		tpm = new(*r.Plan.TPM)
	}
	grants := slices.Clone(r.Grants)
	return &Snapshot{
		Plan: Plan{
			Capabilities:   caps,
			MaxConcurrency: r.Plan.MaxConcurrency,
			TPM:            tpm,
			EnforceBalance: r.Plan.EnforceBalance,
		},
		Grants:           grants,
		SlotKey:          r.ConsumerID,
		SlotLimit:        int(r.Plan.MaxConcurrency),
		EntitlementEpoch: r.Version,
	}
}

// WatermarkGuard is an optional additional guard checked before cache write-back.
type WatermarkGuard interface {
	AllowWrite(ctx context.Context, consumerID string, version int64) (bool, error)
}

func entRecordWatermarkMeta(key string, rec CachedRecord) identity.WatermarkMeta {
	return identity.WatermarkMeta{
		Epoch: rec.Version,
		Scopes: [3][2]string{
			{identity.WatermarkScopeConsumer, key},
			{identity.WatermarkScopePlan, rec.PlanID},
		},
		ScopeCount: 2,
	}
}

// Cache implements the two-level entitlement cache:
// L1 bounded in-process LRU (inheriting L2 remaining TTL, capped at l1TTL ± 10%)
// -> L2 Redis ent:{cid} (TTL l2TTL ± 10%) guarded by monotonic watermarks
// -> PostgreSQL (with explicit pgFallbackTimeout), coalesced per consumer via singleflight.
type Cache struct {
	db                   *gorm.DB
	redis                *redis.Client
	metrics              *metrics.Metrics
	l1                   *identity.WatermarkLRU[CachedRecord]
	l1TTL                time.Duration
	l2TTL                time.Duration
	pgFallbackTimeout    time.Duration
	watermark            WatermarkGuard
	sf                   singleflight.Group
	now                  func() time.Time
	beforeWriteBack      func(ctx context.Context, epoch int64)
	staleWriteRejections atomic.Int64
}

func NewCache(db *gorm.DB, rdb *redis.Client, cfg CacheConfig, m *metrics.Metrics) *Cache {
	cfg = cfg.withDefaults()
	return &Cache{
		db:                db,
		redis:             rdb,
		metrics:           m,
		l1:                identity.NewWatermarkLRU(cfg.L1Size, cfg.WatermarkTTL, identity.WatermarkScopeConsumer, entRecordWatermarkMeta),
		l1TTL:             cfg.L1TTL,
		l2TTL:             cfg.L2TTL,
		pgFallbackTimeout: cfg.PGFallbackTimeout,
		now:               time.Now,
	}
}

// WithWatermarkGuard attaches an optional additional watermark guard checked before write-back.
func (c *Cache) WithWatermarkGuard(guard WatermarkGuard) *Cache {
	c.watermark = guard
	return c
}

// WithBeforeWriteBackHook registers a synchronization hook invoked after a
// PostgreSQL fallback read succeeds and before L2/L1 write-back (for deterministic
// anti-resurrection tests).
func (c *Cache) WithBeforeWriteBackHook(fn func(ctx context.Context, epoch int64)) *Cache {
	c.beforeWriteBack = fn
	return c
}

// InvalidateLocal removes consumerID from the in-process L1 LRU.
func (c *Cache) InvalidateLocal(consumerID string) {
	c.l1.Delete(consumerID)
}

// AdvanceLocalWatermark raises the in-process watermark for (scopeKind, scopeID)
// and immediately evicts any L1 entries whose entitlement epoch is below epoch.
func (c *Cache) AdvanceLocalWatermark(scopeKind, scopeID string, epoch int64) bool {
	return c.l1.AdvanceWatermark(scopeKind, scopeID, epoch, c.now())
}

// StaleWriteRejections returns the number of stale PG write-backs rejected by
// Redis or local monotonic watermarks.
func (c *Cache) StaleWriteRejections() int64 {
	return c.staleWriteRejections.Load()
}

// L1Expiry returns the L1 expiration timestamp for consumerID when present (for tests).
func (c *Cache) L1Expiry(consumerID string) (time.Time, bool) {
	_, exp, ok := c.l1.Get(consumerID, c.now())
	return exp, ok
}

// Load resolves the consumer's entitlement snapshot via L1 -> L2 -> PostgreSQL.
// Delegated callbacks must continue calling LoadDelegated directly against PostgreSQL.
func (c *Cache) Load(ctx context.Context, principal identity.Principal) (*Snapshot, error) {
	if snap, hit, err := c.lookupL1(principal); hit {
		return snap, err
	}
	c.metrics.IncEntitlementCache("l1", "miss")

	sfKey := fmt.Sprintf("%s\x00%s\x00%s\x00%d\x00%d\x00%d",
		principal.ProjectID, principal.ConsumerID, principal.PlanID,
		principal.ConsumerVersion, principal.PlanVersion, principal.EntitlementEpoch)
	ch := c.sf.DoChan(sfKey, func() (any, error) {
		// A second miss here belongs to the same lookup.
		if snap, hit, err := c.lookupL1(principal); hit {
			return snap, err
		}
		if snap, hit, err := c.lookupL2(principal); hit {
			return snap, err
		}
		return c.loadFromPG(ctx, principal)
	})

	select {
	case res := <-ch:
		if res.Err != nil {
			return nil, res.Err
		}
		return res.Val.(*Snapshot), nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// An invalidated record is a hit that ends the lookup with sql.ErrNoRows.
func (c *Cache) lookupL1(principal identity.Principal) (*Snapshot, bool, error) {
	rec, _, ok := c.l1.Get(principal.ConsumerID, c.now())
	if !ok {
		return nil, false, nil
	}
	snap, action := matchCachedRecord(rec, principal)
	if action == recordStale {
		return nil, false, nil
	}
	c.metrics.IncEntitlementCache("l1", "hit")
	if action == recordInvalidated {
		return nil, true, sql.ErrNoRows
	}
	return snap, true, nil
}

func (c *Cache) lookupL2(principal identity.Principal) (*Snapshot, bool, error) {
	if c.redis == nil {
		return nil, false, nil
	}
	cid := principal.ConsumerID
	// L2 Redis check: GET + PTTL + consumer/plan watermarks in one pipeline so L1
	// inherits L2 remaining TTL and stale entries are never promoted to L1.
	l2Ctx, l2Cancel := context.WithTimeout(context.Background(), c.pgFallbackTimeout)
	key := CacheKey(cid)
	pipe := c.redis.Pipeline()
	getCmd := pipe.Get(l2Ctx, key)
	ttlCmd := pipe.PTTL(l2Ctx, key)
	wmConsCmd := pipe.Get(l2Ctx, identity.ConsumerWatermarkKey(cid))
	wmPlanCmd := pipe.Get(l2Ctx, identity.PlanWatermarkKey(principal.PlanID))
	_, _ = pipe.Exec(l2Ctx)
	l2Cancel()

	getErr := getCmd.Err()
	wmCons, wmConsErr := identity.ParseOptionalWatermark(wmConsCmd)
	wmPlan, wmPlanErr := identity.ParseOptionalWatermark(wmPlanCmd)

	if getErr != nil || ttlCmd.Err() != nil || wmConsErr != nil || wmPlanErr != nil {
		if errors.Is(getErr, redis.Nil) {
			c.metrics.IncEntitlementCache("l2", "miss")
		} else {
			c.metrics.IncEntitlementCache("l2", "error")
		}
		return nil, false, nil
	}
	raw, rawErr := getCmd.Bytes()
	remTTL := ttlCmd.Val()
	var rec CachedRecord
	decoded := rawErr == nil && remTTL > 0 && json.Unmarshal(raw, &rec) == nil
	if !decoded || wmCons > rec.Version || wmPlan > rec.Version {
		c.metrics.IncEntitlementCache("l2", "miss")
		return nil, false, nil
	}
	snap, action := matchCachedRecord(rec, principal)
	if action == recordStale {
		c.metrics.IncEntitlementCache("l2", "miss")
		return nil, false, nil
	}
	l1TTL := min(remTTL, identity.JitterDuration(c.l1TTL))
	nowWrite := c.now()
	if !c.l1.SetIfFresh(cid, rec, nowWrite.Add(l1TTL), nowWrite) {
		c.metrics.IncEntitlementCache("l2", "miss")
		return nil, false, nil
	}
	c.metrics.IncEntitlementCache("l2", "hit")
	if action == recordInvalidated {
		return nil, true, sql.ErrNoRows
	}
	return snap, true, nil
}

func (c *Cache) loadFromPG(ctx context.Context, principal identity.Principal) (*Snapshot, error) {
	pgCtx, pgCancel := context.WithTimeout(context.Background(), c.pgFallbackTimeout)
	defer pgCancel()

	for attempt := range 2 {
		snap, err := Load(pgCtx, c.db, principal)
		if err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				c.metrics.IncEntitlementCache("pg", "miss")
			} else {
				c.metrics.IncEntitlementCache("pg", "error")
			}
			return nil, err
		}
		c.metrics.IncEntitlementCache("pg", "hit")

		rec := CachedRecord{
			ProjectID:       principal.ProjectID,
			ConsumerID:      principal.ConsumerID,
			PlanID:          principal.PlanID,
			ConsumerVersion: principal.ConsumerVersion,
			PlanVersion:     principal.PlanVersion,
			Version:         snap.EntitlementEpoch,
			Plan:            snap.Plan,
			Grants:          snap.Grants,
		}
		if !c.writeBack(ctx, rec, attempt == 0) {
			return snap, nil
		}
	}
	return nil, ErrStaleWatermark
}

// writeBack persists rec to L2 then L1 and reports whether a monotonic
// watermark rejected the write as stale.
func (c *Cache) writeBack(ctx context.Context, rec CachedRecord, callHook bool) bool {
	cid := rec.ConsumerID
	if callHook && c.beforeWriteBack != nil {
		c.beforeWriteBack(ctx, rec.Version)
	}
	scopes := [2][2]string{
		{identity.WatermarkScopeConsumer, cid},
		{identity.WatermarkScopePlan, rec.PlanID},
	}
	if c.l1.IsStale(rec.Version, c.now(), scopes[:]...) {
		c.staleWriteRejections.Add(1)
		c.metrics.IncEntitlementWatermark("rejected_stale")
		return true
	}

	wCtx, wCancel := context.WithTimeout(context.Background(), c.pgFallbackTimeout)
	defer wCancel()

	if c.watermark != nil {
		ok, wmErr := c.watermark.AllowWrite(wCtx, cid, rec.Version)
		if wmErr != nil {
			c.metrics.IncEntitlementWatermark("error")
		} else if !ok {
			c.staleWriteRejections.Add(1)
			c.metrics.IncEntitlementWatermark("rejected_stale")
			return true
		}
	}
	l2TTL := identity.JitterDuration(c.l2TTL)
	redisWritten := false
	if c.redis != nil {
		if data, err := json.Marshal(rec); err == nil {
			written, wmErr := identity.CacheSetIfFresh(
				wCtx, c.redis,
				CacheKey(cid), data, l2TTL, rec.Version,
				identity.ConsumerWatermarkKey(cid),
				identity.PlanWatermarkKey(rec.PlanID),
			)
			if wmErr != nil {
				c.metrics.IncEntitlementWatermark("error")
			} else if !written {
				c.staleWriteRejections.Add(1)
				c.metrics.IncEntitlementWatermark("rejected_stale")
				return true
			} else {
				redisWritten = true
			}
		}
	}
	l1TTL := min(l2TTL, identity.JitterDuration(c.l1TTL))
	nowWrite := c.now()
	if !c.l1.SetIfFresh(cid, rec, nowWrite.Add(l1TTL), nowWrite) {
		c.staleWriteRejections.Add(1)
		c.metrics.IncEntitlementWatermark("rejected_stale")
		if redisWritten {
			higher := c.l1.HigherWatermarks(rec.Version, c.now(), scopes[:]...)
			if len(higher) > 0 {
				if _, err := identity.AdvanceLocalWatermarks(wCtx, c.redis, higher, CacheKey(cid)); err != nil {
					c.metrics.IncEntitlementWatermark("error")
				}
			}
		}
		return true
	}
	return false
}

type recordMatchAction int

const (
	recordMatch recordMatchAction = iota
	recordInvalidated
	recordStale
)

func matchCachedRecord(rec CachedRecord, principal identity.Principal) (*Snapshot, recordMatchAction) {
	if rec.Disabled {
		return nil, recordInvalidated
	}
	if rec.ProjectID != principal.ProjectID || rec.PlanID != principal.PlanID {
		return nil, recordStale
	}
	if principal.ConsumerVersion > rec.ConsumerVersion || principal.PlanVersion > rec.PlanVersion || principal.EntitlementEpoch > rec.Version {
		return nil, recordStale
	}
	if principal.ConsumerVersion < rec.ConsumerVersion || principal.PlanVersion < rec.PlanVersion {
		return nil, recordInvalidated
	}
	return rec.toSnapshot(), recordMatch
}
