package identity

import (
	"context"
	_ "embed"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

//go:embed lua/cache_set_if_fresh.lua
var cacheSetIfFreshLua string

var scriptCacheSetIfFresh = redis.NewScript(cacheSetIfFreshLua)

//go:embed lua/advance_watermarks.lua
var advanceWatermarksLua string

var scriptAdvanceWatermarks = redis.NewScript(advanceWatermarksLua)

// WatermarkAdvanceResult reports the outcome of pushing local watermarks to Redis.
type WatermarkAdvanceResult struct {
	AdvancedCount      int64
	DeletedCount       int64
	EffectiveWatermark int64
}

// AdvanceLocalWatermarks atomically advances Redis monotonic watermarks to the
// supplied local epochs (never regressing existing higher watermarks) and
// conditionally deletes targetKeys whose stored version is strictly below the
// effective watermark.
func AdvanceLocalWatermarks(ctx context.Context, rdb *redis.Client, watermarks []ActiveWatermark, targetKeys ...string) (WatermarkAdvanceResult, error) {
	if rdb == nil || len(watermarks) == 0 {
		return WatermarkAdvanceResult{}, nil
	}
	keys := make([]string, 0, len(watermarks)+len(targetKeys))
	args := make([]any, 0, 1+2*len(watermarks))
	args = append(args, len(watermarks))
	for _, wm := range watermarks {
		keys = append(keys, WatermarkKey(wm.Kind+":"+wm.ID))
		ttl := wm.RemainingTTL.Milliseconds()
		if ttl <= 0 {
			ttl = 1
		}
		args = append(args, wm.Epoch, ttl)
	}
	keys = append(keys, targetKeys...)
	raw, err := scriptAdvanceWatermarks.Run(ctx, rdb, keys, args...).Int64Slice()
	if err != nil {
		return WatermarkAdvanceResult{}, err
	}
	if len(raw) != 3 {
		return WatermarkAdvanceResult{}, fmt.Errorf("identity: unexpected advance_watermarks.lua result length %d", len(raw))
	}
	return WatermarkAdvanceResult{
		AdvancedCount:      raw[0],
		DeletedCount:       raw[1],
		EffectiveWatermark: raw[2],
	}, nil
}

// Watermark scope identifiers shared by L1/L2 caches and entitlement.v1 broadcasts.
const (
	WatermarkScopeConsumer = "consumer"
	WatermarkScopePlan     = "plan"
	WatermarkScopeKey      = "key"
)

// WatermarkKey returns the Redis key for a monotonic entitlement watermark.
func WatermarkKey(scope string) string { return "ent:wm:" + scope }

// ConsumerWatermarkKey returns ent:wm:consumer:{consumerID}.
func ConsumerWatermarkKey(consumerID string) string {
	return WatermarkKey(WatermarkScopeConsumer + ":" + consumerID)
}

// PlanWatermarkKey returns ent:wm:plan:{planID}.
func PlanWatermarkKey(planID string) string {
	return WatermarkKey(WatermarkScopePlan + ":" + planID)
}

// KeyWatermarkKey returns ent:wm:key:{sha256Hex}.
func KeyWatermarkKey(sha256Hex string) string {
	return WatermarkKey(WatermarkScopeKey + ":" + sha256Hex)
}

// WatermarkTTL computes the minimum safe retention duration for monotonic
// watermarks so they always exceed L2 TTL (with +10% jitter), API key cache TTL,
// and any in-flight PostgreSQL fallback query timeout.
func WatermarkTTL(l2TTL, keyTTL, pgFallbackTimeout time.Duration) time.Duration {
	fromL2 := l2TTL*12/10 + pgFallbackTimeout
	fromKey := keyTTL*2 + pgFallbackTimeout
	return max(fromL2, fromKey, time.Second)
}

// CacheSetIfFresh atomically writes targetKey in Redis only when every watermark
// key in wmKeys has value <= incomingEpoch (or is absent).
// Returns (true, nil) when written, (false, nil) when rejected as stale, or
// (false, err) on Redis error.
func CacheSetIfFresh(ctx context.Context, rdb *redis.Client, targetKey string, payload any, ttl time.Duration, incomingEpoch int64, wmKeys ...string) (bool, error) {
	keys := make([]string, 0, 1+len(wmKeys))
	keys = append(keys, targetKey)
	for _, k := range wmKeys {
		if k != "" {
			keys = append(keys, k)
		}
	}
	res, err := scriptCacheSetIfFresh.Run(ctx, rdb, keys, payload, ttl.Milliseconds(), incomingEpoch).Int()
	if err != nil {
		return false, err
	}
	return res == 1, nil
}

// ParseOptionalWatermark parses a Redis GET result for a watermark key.
// Missing keys (redis.Nil) yield (0, nil).
func ParseOptionalWatermark(cmd *redis.StringCmd) (int64, error) {
	val, err := cmd.Result()
	if err != nil {
		if errors.Is(err, redis.Nil) {
			return 0, nil
		}
		return 0, err
	}
	n, parseErr := strconv.ParseInt(val, 10, 64)
	if parseErr != nil {
		return 0, parseErr
	}
	return n, nil
}

// WatermarkEntry holds a monotonic epoch and expiration time for an in-process watermark.
type WatermarkEntry struct {
	Epoch     int64
	ExpiresAt time.Time
}

const (
	watermarkPruneMinEntries = 4096
	watermarkPruneInterval   = time.Minute
)

// WatermarkMap stores expiring monotonic watermarks keyed by "<kind>:<id>".
// Callers must guard access with their cache mutex so L1 reads, writes, and
// invalidations share one atomic critical section.
type WatermarkMap struct {
	entries       map[string]WatermarkEntry
	nextPruneAt   int
	nextPruneTime time.Time
}

func NewWatermarkMap() *WatermarkMap {
	return &WatermarkMap{
		entries:     make(map[string]WatermarkEntry),
		nextPruneAt: watermarkPruneMinEntries,
	}
}

func watermarkMapKey(kind, id string) string {
	return kind + ":" + id
}

// Advance raises the watermark for (kind, id) to at least epoch and refreshes
// its expiry to at least now+ttl. Returns true if the stored epoch increased.
func (m *WatermarkMap) Advance(kind, id string, epoch int64, now time.Time, ttl time.Duration) bool {
	if kind == "" || id == "" || epoch <= 0 {
		return false
	}
	key := watermarkMapKey(kind, id)
	exp := now.Add(ttl)
	if cur, ok := m.entries[key]; ok && now.Before(cur.ExpiresAt) {
		if epoch <= cur.Epoch {
			if exp.After(cur.ExpiresAt) {
				cur.ExpiresAt = exp
				m.entries[key] = cur
			}
			return false
		}
	}
	m.entries[key] = WatermarkEntry{Epoch: epoch, ExpiresAt: exp}
	m.pruneIfNeeded(now)
	return true
}

// Get returns the active watermark epoch for (kind, id), or 0 if absent/expired.
func (m *WatermarkMap) Get(kind, id string, now time.Time) int64 {
	if kind == "" || id == "" {
		return 0
	}
	key := watermarkMapKey(kind, id)
	cur, ok := m.entries[key]
	if !ok {
		return 0
	}
	if !now.Before(cur.ExpiresAt) {
		delete(m.entries, key)
		return 0
	}
	return cur.Epoch
}

// IsStale reports whether any of the provided (kind, id) watermarks is strictly
// greater than epoch.
func (m *WatermarkMap) IsStale(epoch int64, now time.Time, scopes ...[2]string) bool {
	for _, s := range scopes {
		if m.Get(s[0], s[1], now) > epoch {
			return true
		}
	}
	return false
}

func (m *WatermarkMap) pruneIfNeeded(now time.Time) {
	n := len(m.entries)
	if n <= watermarkPruneMinEntries {
		return
	}
	if m.nextPruneAt < watermarkPruneMinEntries {
		m.nextPruneAt = watermarkPruneMinEntries
	}
	sizeDue := n > m.nextPruneAt
	timeDue := !m.nextPruneTime.IsZero() && !now.Before(m.nextPruneTime)
	if !sizeDue && !timeDue {
		return
	}
	m.pruneExpired(now)
	m.nextPruneAt = max(watermarkPruneMinEntries, len(m.entries)*2)
	m.nextPruneTime = now.Add(watermarkPruneInterval)
}

func (m *WatermarkMap) pruneExpired(now time.Time) {
	for k, v := range m.entries {
		if !now.Before(v.ExpiresAt) {
			delete(m.entries, k)
		}
	}
}
