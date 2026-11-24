package entitlement

import (
	"container/list"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"maps"
	"math/rand/v2"
	"slices"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/tsukisic/gateway/internal/identity"
	"github.com/tsukisic/gateway/internal/metrics"
	"golang.org/x/sync/singleflight"
	"gorm.io/gorm"
)

// CacheConfig configures L1/L2 entitlement caching bounds and fallback timeout.
type CacheConfig struct {
	L1TTL             time.Duration
	L1Size            int
	L2TTL             time.Duration
	PGFallbackTimeout time.Duration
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
	return cfg
}

// CacheKey returns the L2 Redis key for a consumer's entitlement snapshot.
func CacheKey(consumerID string) string { return "ent:" + consumerID }

// WatermarkKey returns the Redis key reserved for monotonic entitlement watermarks
// (consumed by v1.2b entitlement.v1 broadcasts).
func WatermarkKey(scope string) string { return "ent:wm:" + scope }

// CachedRecord is the JSON payload persisted in Redis ent:{cid}. It retains
// permission versions and a monotonic Version seam for v1.2b watermark checks.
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
		Grants:    grants,
		SlotKey:   r.ConsumerID,
		SlotLimit: int(r.Plan.MaxConcurrency),
	}
}

// WatermarkGuard is the optional seam plugged in by v1.2b entitlement.v1
// broadcast consumers to reject stale backfills whose version is below the
// monotonic watermark.
type WatermarkGuard interface {
	AllowWrite(ctx context.Context, consumerID string, version int64) (bool, error)
}

type l1Entry struct {
	record    CachedRecord
	expiresAt time.Time
}

type entLRU struct {
	mu      sync.Mutex
	maxSize int
	list    *list.List
	items   map[string]*list.Element
}

type entLRUItem struct {
	key   string
	entry l1Entry
}

func newEntLRU(maxSize int) *entLRU {
	if maxSize < 1 {
		maxSize = 1
	}
	return &entLRU{
		maxSize: maxSize,
		list:    list.New(),
		items:   make(map[string]*list.Element),
	}
}

func (l *entLRU) get(key string, now time.Time) (l1Entry, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	elem, ok := l.items[key]
	if !ok {
		return l1Entry{}, false
	}
	item := elem.Value.(*entLRUItem)
	if !now.Before(item.entry.expiresAt) {
		l.list.Remove(elem)
		delete(l.items, key)
		return l1Entry{}, false
	}
	l.list.MoveToFront(elem)
	return item.entry, true
}

func (l *entLRU) set(key string, entry l1Entry) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if elem, ok := l.items[key]; ok {
		elem.Value.(*entLRUItem).entry = entry
		l.list.MoveToFront(elem)
		return
	}
	elem := l.list.PushFront(&entLRUItem{key: key, entry: entry})
	l.items[key] = elem
	for l.list.Len() > l.maxSize {
		back := l.list.Back()
		if back == nil {
			break
		}
		l.list.Remove(back)
		delete(l.items, back.Value.(*entLRUItem).key)
	}
}

func (l *entLRU) delete(key string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if elem, ok := l.items[key]; ok {
		l.list.Remove(elem)
		delete(l.items, key)
	}
}

// Cache implements the two-level entitlement cache:
// L1 bounded in-process LRU (inheriting L2 remaining TTL, capped at l1TTL ± 10%)
// -> L2 Redis ent:{cid} (TTL l2TTL ± 10%)
// -> PostgreSQL (with explicit pgFallbackTimeout), coalesced per consumer via singleflight.
type Cache struct {
	db                *gorm.DB
	redis             *redis.Client
	metrics           *metrics.Metrics
	l1                *entLRU
	l1TTL             time.Duration
	l2TTL             time.Duration
	pgFallbackTimeout time.Duration
	watermark         WatermarkGuard
	sf                singleflight.Group
	now               func() time.Time
}

func NewCache(db *gorm.DB, rdb *redis.Client, cfg CacheConfig, m *metrics.Metrics) *Cache {
	cfg = cfg.withDefaults()
	return &Cache{
		db:                db,
		redis:             rdb,
		metrics:           m,
		l1:                newEntLRU(cfg.L1Size),
		l1TTL:             cfg.L1TTL,
		l2TTL:             cfg.L2TTL,
		pgFallbackTimeout: cfg.PGFallbackTimeout,
		now:               time.Now,
	}
}

// WithWatermarkGuard attaches a monotonic version watermark guard (seam for v1.2b).
func (c *Cache) WithWatermarkGuard(guard WatermarkGuard) *Cache {
	c.watermark = guard
	return c
}

// InvalidateLocal removes consumerID from the in-process L1 LRU.
func (c *Cache) InvalidateLocal(consumerID string) {
	c.l1.delete(consumerID)
}

// L1Expiry returns the L1 expiration timestamp for consumerID when present (for tests).
func (c *Cache) L1Expiry(consumerID string) (time.Time, bool) {
	entry, ok := c.l1.get(consumerID, c.now())
	if !ok {
		return time.Time{}, false
	}
	return entry.expiresAt, true
}

// Load resolves the consumer's entitlement snapshot via L1 -> L2 -> PostgreSQL.
// Delegated callbacks must continue calling LoadDelegated directly against PostgreSQL.
func (c *Cache) Load(ctx context.Context, principal identity.Principal) (*Snapshot, error) {
	cid := principal.ConsumerID
	if entry, ok := c.l1.get(cid, c.now()); ok {
		snap, action := matchCachedRecord(entry.record, principal)
		switch action {
		case recordMatch:
			c.metrics.IncEntitlementCache("l1", "hit")
			return snap, nil
		case recordInvalidated:
			c.metrics.IncEntitlementCache("l1", "hit")
			return nil, sql.ErrNoRows
		}
		// Cached version is older than principal's versions; refresh below.
	}
	c.metrics.IncEntitlementCache("l1", "miss")

	ch := c.sf.DoChan(cid, func() (any, error) {
		// Re-check L1 inside singleflight.
		if entry, ok := c.l1.get(cid, c.now()); ok {
			snap, action := matchCachedRecord(entry.record, principal)
			switch action {
			case recordMatch:
				c.metrics.IncEntitlementCache("l1", "hit")
				return snap, nil
			case recordInvalidated:
				c.metrics.IncEntitlementCache("l1", "hit")
				return nil, sql.ErrNoRows
			}
		}

		// L2 Redis check: GET + PTTL in one pipeline so L1 inherits L2 remaining TTL.
		if c.redis != nil {
			l2Ctx, l2Cancel := context.WithTimeout(context.Background(), c.pgFallbackTimeout)
			key := CacheKey(cid)
			pipe := c.redis.Pipeline()
			getCmd := pipe.Get(l2Ctx, key)
			ttlCmd := pipe.PTTL(l2Ctx, key)
			_, pipeErr := pipe.Exec(l2Ctx)
			l2Cancel()

			if pipeErr == nil {
				raw, getErr := getCmd.Bytes()
				remTTL := ttlCmd.Val()
				if getErr == nil && remTTL > 0 {
					var rec CachedRecord
					if json.Unmarshal(raw, &rec) == nil {
						snap, action := matchCachedRecord(rec, principal)
						switch action {
						case recordMatch:
							c.metrics.IncEntitlementCache("l2", "hit")
							l1TTL := min(remTTL, jitterDuration(c.l1TTL))
							c.l1.set(cid, l1Entry{record: rec, expiresAt: c.now().Add(l1TTL)})
							return snap, nil
						case recordInvalidated:
							c.metrics.IncEntitlementCache("l2", "hit")
							l1TTL := min(remTTL, jitterDuration(c.l1TTL))
							c.l1.set(cid, l1Entry{record: rec, expiresAt: c.now().Add(l1TTL)})
							return nil, sql.ErrNoRows
						}
					}
				}
				c.metrics.IncEntitlementCache("l2", "miss")
			} else if errors.Is(pipeErr, redis.Nil) {
				c.metrics.IncEntitlementCache("l2", "miss")
			} else {
				c.metrics.IncEntitlementCache("l2", "error")
			}
		}

		// PG authoritative fallback with explicit timeout.
		pgCtx, pgCancel := context.WithTimeout(context.Background(), c.pgFallbackTimeout)
		defer pgCancel()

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
			Version:         max(principal.ConsumerVersion, principal.PlanVersion),
			Plan:            snap.Plan,
			Grants:          snap.Grants,
		}

		allowWrite := true
		if c.watermark != nil {
			if ok, wmErr := c.watermark.AllowWrite(pgCtx, cid, rec.Version); wmErr != nil || !ok {
				allowWrite = false
			}
		}
		if allowWrite {
			l2TTL := jitterDuration(c.l2TTL)
			if c.redis != nil {
				if data, err := json.Marshal(rec); err == nil {
					wCtx, wCancel := context.WithTimeout(context.Background(), c.pgFallbackTimeout)
					_ = c.redis.Set(wCtx, CacheKey(cid), data, l2TTL).Err()
					wCancel()
				}
			}
			l1TTL := min(l2TTL, jitterDuration(c.l1TTL))
			c.l1.set(cid, l1Entry{record: rec, expiresAt: c.now().Add(l1TTL)})
		}
		return snap, nil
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
	if principal.ConsumerVersion > rec.ConsumerVersion || principal.PlanVersion > rec.PlanVersion {
		return nil, recordStale
	}
	if principal.ConsumerVersion < rec.ConsumerVersion || principal.PlanVersion < rec.PlanVersion {
		return nil, recordInvalidated
	}
	return rec.toSnapshot(), recordMatch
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
