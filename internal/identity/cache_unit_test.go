package identity_test

import (
	"context"
	"crypto/sha256"
	"database/sql/driver"
	"encoding/hex"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/tsukisic/capgate/internal/identity"
	"github.com/tsukisic/capgate/internal/metrics"
	"github.com/tsukisic/capgate/internal/testkit"
)

var keyPrincipalColumns = []string{
	"project_id", "consumer_id", "caller_id", "kind",
	"plan_id", "consumer_version", "plan_version", "entitlement_epoch",
}

func keyPrincipalRow(p identity.Principal) testkit.PGResult {
	return testkit.PGResult{
		Columns: keyPrincipalColumns,
		Rows: [][]driver.Value{{
			p.ProjectID,
			p.ConsumerID,
			p.CallerID,
			p.Kind,
			p.PlanID,
			p.ConsumerVersion,
			p.PlanVersion,
			p.EntitlementEpoch,
		}},
	}
}

func keyEmptyRow() testkit.PGResult {
	return testkit.PGResult{Columns: keyPrincipalColumns}
}

func testPrincipal(epoch, consumerVersion int64) identity.Principal {
	return identity.Principal{
		ProjectID:        "alpha",
		ConsumerID:       "alice",
		CallerID:         "alice",
		Kind:             identity.KindEndUser,
		PlanID:           "plan-a",
		ConsumerVersion:  consumerVersion,
		PlanVersion:      1,
		EntitlementEpoch: epoch,
	}
}

func keyHashHex(raw string) string {
	digest := sha256.Sum256([]byte(raw))
	return hex.EncodeToString(digest[:])
}

func TestKeyCachePositiveL2TTLDecoupledFromNegativeTTL(t *testing.T) {
	fakeRedis := testkit.NewFakeRedis()
	rdb := fakeRedis.Client()
	defer func() { _ = rdb.Close() }()
	ctx := t.Context()

	const (
		rawValid   = "gw_positive_ttl_key"
		rawInvalid = "gw_negative_ttl_key"
	)
	pg := testkit.NewFakePG(t, nil)
	pg.Push(keyPrincipalRow(testPrincipal(7, 1)))
	pg.Push(keyEmptyRow())

	l2TTL := 7 * time.Minute
	negTTL := 17 * time.Second
	cache := identity.NewAPIKeyCache(pg.DB(), rdb, identity.KeyCacheConfig{
		L2TTL:          l2TTL,
		NegativeKeyTTL: negTTL,
	}, metrics.New())

	if p, ok := cache.ResolveKey(ctx, rawValid); !ok || p.ConsumerID != "alice" {
		t.Fatalf("valid key resolve: p=%+v ok=%t", p, ok)
	}
	if _, ok := cache.ResolveKey(ctx, rawInvalid); ok {
		t.Fatal("invalid key unexpectedly resolved")
	}

	var positiveTTL, negativeTTL time.Duration
	for _, write := range fakeRedis.Writes() {
		switch {
		case write.Key == identity.KeyCacheKey(keyHashHex(rawValid)):
			if write.Script != "cache_set_if_fresh" {
				t.Fatalf("positive key write script = %q", write.Script)
			}
			positiveTTL = write.TTL
		case write.Key == identity.KeyCacheKey(keyHashHex(rawInvalid)):
			if write.Script != "neg_key_set" || write.Value != "none" {
				t.Fatalf("negative key write = %+v", write)
			}
			negativeTTL = write.TTL
		}
	}
	minPositive := l2TTL * 9 / 10
	maxPositive := l2TTL * 11 / 10
	if positiveTTL < minPositive || positiveTTL > maxPositive {
		t.Fatalf("positive L2 TTL = %v, want %v ±10%% (decoupled from negTTL=%v)", positiveTTL, l2TTL, negTTL)
	}
	if negativeTTL != negTTL {
		t.Fatalf("negative L2 TTL = %v, want %v", negativeTTL, negTTL)
	}
	if val, ok := fakeRedis.Value(identity.KeyCacheKey(keyHashHex(rawInvalid))); !ok || val != "none" {
		t.Fatalf("negative marker = %q ok=%t, want none", val, ok)
	}
}

func TestKeyCacheStaleWriteBackRetriesOnceAndReturnsFreshPrincipal(t *testing.T) {
	fakeRedis := testkit.NewFakeRedis()
	rdb := fakeRedis.Client()
	defer func() { _ = rdb.Close() }()
	ctx := t.Context()
	if err := rdb.Set(ctx, identity.ConsumerWatermarkKey("alice"), "10", time.Minute).Err(); err != nil {
		t.Fatal(err)
	}

	pg := testkit.NewFakePG(t, nil)
	pg.Push(keyPrincipalRow(testPrincipal(7, 1)))
	pg.Push(keyPrincipalRow(testPrincipal(10, 2)))

	cache := identity.NewAPIKeyCache(pg.DB(), rdb, identity.KeyCacheConfig{}, metrics.New())
	var hookCalls atomic.Int32
	cache.WithBeforeWriteBackHook(func(context.Context, int64) { hookCalls.Add(1) })

	const rawKey = "gw_stale_retry_key"
	p, ok := cache.ResolveKey(ctx, rawKey)
	if !ok || p.EntitlementEpoch != 10 || p.ConsumerVersion != 2 {
		t.Fatalf("expected fresh re-read principal (epoch=10, cv=2), got ok=%t p=%+v", ok, p)
	}
	if pg.QueryCount() != 2 {
		t.Fatalf("PG query count = %d, want 2 (initial + one retry)", pg.QueryCount())
	}
	if got := cache.StaleWriteRejections(); got != 1 {
		t.Fatalf("StaleWriteRejections = %d, want 1", got)
	}
	if got := hookCalls.Load(); got != 1 {
		t.Fatalf("beforeWriteBack hook calls = %d, want 1 (retry must not refire hook)", got)
	}
	if !cache.HasL1Entry(rawKey) {
		t.Fatal("fresh retry principal was not written to L1")
	}
	if writes := fakeRedis.Writes(); len(writes) != 1 || writes[0].Epoch != 10 {
		t.Fatalf("L2 writes = %+v, want one epoch=10 write", writes)
	}
}

func TestKeyCachePersistentStaleFailsClosedWithoutNegativeCache(t *testing.T) {
	fakeRedis := testkit.NewFakeRedis()
	rdb := fakeRedis.Client()
	defer func() { _ = rdb.Close() }()
	ctx := t.Context()
	if err := rdb.Set(ctx, identity.ConsumerWatermarkKey("alice"), "10", time.Minute).Err(); err != nil {
		t.Fatal(err)
	}

	pg := testkit.NewFakePG(t, nil)
	pg.Push(keyPrincipalRow(testPrincipal(7, 1)))
	pg.Push(keyPrincipalRow(testPrincipal(7, 1)))

	cache := identity.NewAPIKeyCache(pg.DB(), rdb, identity.KeyCacheConfig{}, metrics.New())
	const rawKey = "gw_persistent_stale_key"
	p, ok := cache.ResolveKey(ctx, rawKey)
	if ok || p.ConsumerID != "" {
		t.Fatalf("persistent stale key must fail closed, got ok=%t p=%+v", ok, p)
	}
	if pg.QueryCount() != 2 {
		t.Fatalf("PG query count = %d, want 2 (no unbounded retry)", pg.QueryCount())
	}
	if got := cache.StaleWriteRejections(); got != 2 {
		t.Fatalf("StaleWriteRejections = %d, want 2", got)
	}
	if cache.HasL1Entry(rawKey) {
		t.Fatal("persistent stale key must not be cached in L1")
	}
	if val, ok := fakeRedis.Value(identity.KeyCacheKey(keyHashHex(rawKey))); ok {
		t.Fatalf("persistent stale race must not write negative/positive cache, got %q", val)
	}
	if writes := fakeRedis.Writes(); len(writes) != 0 {
		t.Fatalf("persistent stale race wrote L2 entries: %+v", writes)
	}
}

func TestKeyCacheStaleRetryRevokedWritesNegativeCache(t *testing.T) {
	fakeRedis := testkit.NewFakeRedis()
	rdb := fakeRedis.Client()
	defer func() { _ = rdb.Close() }()
	ctx := t.Context()
	if err := rdb.Set(ctx, identity.ConsumerWatermarkKey("alice"), "10", time.Minute).Err(); err != nil {
		t.Fatal(err)
	}

	pg := testkit.NewFakePG(t, nil)
	pg.Push(keyPrincipalRow(testPrincipal(7, 1)))
	pg.Push(keyEmptyRow())

	cache := identity.NewAPIKeyCache(pg.DB(), rdb, identity.KeyCacheConfig{NegativeKeyTTL: 11 * time.Second}, metrics.New())
	const rawKey = "gw_revoked_on_retry"
	if p, ok := cache.ResolveKey(ctx, rawKey); ok || p.ConsumerID != "" {
		t.Fatalf("revoked retry must miss, got ok=%t p=%+v", ok, p)
	}
	if pg.QueryCount() != 2 {
		t.Fatalf("PG query count = %d, want 2", pg.QueryCount())
	}
	if got := cache.StaleWriteRejections(); got != 1 {
		t.Fatalf("StaleWriteRejections = %d, want 1", got)
	}
	if val, ok := fakeRedis.Value(identity.KeyCacheKey(keyHashHex(rawKey))); !ok || val != "none" {
		t.Fatalf("revoked retry negative marker = %q ok=%t, want none", val, ok)
	}
}

func TestKeyCacheLocalWatermarkRejectionRetriesBounded(t *testing.T) {
	t.Run("fresh retry succeeds", func(t *testing.T) {
		pg := testkit.NewFakePG(t, nil)
		pg.Push(keyPrincipalRow(testPrincipal(7, 1)))
		pg.Push(keyPrincipalRow(testPrincipal(10, 2)))

		cache := identity.NewAPIKeyCache(pg.DB(), nil, identity.KeyCacheConfig{}, metrics.New())
		if !cache.AdvanceLocalWatermark(identity.WatermarkScopeConsumer, "alice", 10) {
			t.Fatal("expected local watermark advance")
		}
		const rawKey = "gw_local_stale_retry"
		p, ok := cache.ResolveKey(t.Context(), rawKey)
		if !ok || p.EntitlementEpoch != 10 {
			t.Fatalf("expected fresh epoch 10 after local stale rejection, got ok=%t p=%+v", ok, p)
		}
		if pg.QueryCount() != 2 || cache.StaleWriteRejections() != 1 {
			t.Fatalf("queries=%d stale=%d, want 2/1", pg.QueryCount(), cache.StaleWriteRejections())
		}
	})

	t.Run("persistent local stale fails closed", func(t *testing.T) {
		pg := testkit.NewFakePG(t, nil)
		pg.Push(keyPrincipalRow(testPrincipal(7, 1)))
		pg.Push(keyPrincipalRow(testPrincipal(7, 1)))
		cache := identity.NewAPIKeyCache(pg.DB(), nil, identity.KeyCacheConfig{}, metrics.New())
		cache.AdvanceLocalWatermark(identity.WatermarkScopeConsumer, "alice", 10)
		if p, ok := cache.ResolveKey(t.Context(), "gw_local_stale_persistent"); ok || p.ConsumerID != "" {
			t.Fatalf("local stale persistent must fail closed, got ok=%t p=%+v", ok, p)
		}
		if pg.QueryCount() != 2 || cache.StaleWriteRejections() != 2 {
			t.Fatalf("queries=%d stale=%d, want 2/2", pg.QueryCount(), cache.StaleWriteRejections())
		}
	})
}

func TestKeyCacheRedisTransientErrorDegradesInsteadOfStaleFailClosed(t *testing.T) {
	t.Run("fresh PG falls back to L1 when Redis errors", func(t *testing.T) {
		fakeRedis := testkit.NewFakeRedis()
		rdb := fakeRedis.Client()
		defer func() { _ = rdb.Close() }()
		fakeRedis.FailAll(errors.New("redis unavailable"))

		pg := testkit.NewFakePG(t, nil)
		pg.Push(keyPrincipalRow(testPrincipal(7, 1)))
		cache := identity.NewAPIKeyCache(pg.DB(), rdb, identity.KeyCacheConfig{}, metrics.New())
		const rawKey = "gw_redis_transient_error"
		p, ok := cache.ResolveKey(t.Context(), rawKey)
		if !ok || p.EntitlementEpoch != 7 {
			t.Fatalf("Redis error must not reject valid PG fallback, got ok=%t p=%+v", ok, p)
		}
		if pg.QueryCount() != 1 || cache.StaleWriteRejections() != 0 {
			t.Fatalf("queries=%d stale=%d, want 1/0", pg.QueryCount(), cache.StaleWriteRejections())
		}
		if !cache.HasL1Entry(rawKey) {
			t.Fatal("expected L1 fallback write under Redis error")
		}
	})

	t.Run("local watermark still rejects stale under Redis error", func(t *testing.T) {
		fakeRedis := testkit.NewFakeRedis()
		rdb := fakeRedis.Client()
		defer func() { _ = rdb.Close() }()
		fakeRedis.FailAll(errors.New("redis unavailable"))

		pg := testkit.NewFakePG(t, nil)
		pg.Push(keyPrincipalRow(testPrincipal(7, 1)))
		pg.Push(keyPrincipalRow(testPrincipal(7, 1)))
		cache := identity.NewAPIKeyCache(pg.DB(), rdb, identity.KeyCacheConfig{}, metrics.New())
		cache.AdvanceLocalWatermark(identity.WatermarkScopeConsumer, "alice", 10)
		if p, ok := cache.ResolveKey(t.Context(), "gw_redis_error_local_stale"); ok || p.ConsumerID != "" {
			t.Fatalf("local watermark must still fail closed under Redis error, got ok=%t p=%+v", ok, p)
		}
		if pg.QueryCount() != 2 || cache.StaleWriteRejections() != 2 {
			t.Fatalf("queries=%d stale=%d, want 2/2", pg.QueryCount(), cache.StaleWriteRejections())
		}
	})
}

func TestKeyCacheLocalStalePrecheckRejectsBeforeRedis(t *testing.T) {
	fakeRedis := testkit.NewFakeRedis()
	rdb := fakeRedis.Client()
	defer func() { _ = rdb.Close() }()

	pg := testkit.NewFakePG(t, nil)
	pg.Push(keyPrincipalRow(testPrincipal(7, 1)))
	pg.Push(keyPrincipalRow(testPrincipal(7, 1)))
	cache := identity.NewAPIKeyCache(pg.DB(), rdb, identity.KeyCacheConfig{}, metrics.New())
	cache.AdvanceLocalWatermark(identity.WatermarkScopeConsumer, "alice", 10)
	const rawKey = "gw_precheck_local_stale"
	if p, ok := cache.ResolveKey(t.Context(), rawKey); ok || p.ConsumerID != "" {
		t.Fatalf("local stale write-back must fail closed, got ok=%t p=%+v", ok, p)
	}
	if pg.QueryCount() != 2 || cache.StaleWriteRejections() != 2 {
		t.Fatalf("queries=%d stale=%d, want 2/2", pg.QueryCount(), cache.StaleWriteRejections())
	}
	if writes := fakeRedis.Writes(); len(writes) != 0 {
		t.Fatalf("local stale write-back wrote Redis: %+v", writes)
	}
	if _, exists := fakeRedis.Value(identity.KeyCacheKey(keyHashHex(rawKey))); exists {
		t.Fatal("local stale key was stored in Redis")
	}
}

func TestKeyCacheConcurrentLocalWatermarkAdvancePushesWatermarkAndEvicts(t *testing.T) {
	const rawKey = "gw_concurrent_local_watermark"
	hexHash := keyHashHex(rawKey)
	for _, tc := range []struct {
		name              string
		overwriteNewer    bool
		wantKeyStillStore bool
	}{
		{name: "stale written key is deleted"},
		{name: "newer stored epoch is preserved", overwriteNewer: true, wantKeyStillStore: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fakeRedis := testkit.NewFakeRedis()
			rdb := fakeRedis.Client()
			defer func() { _ = rdb.Close() }()
			pg := testkit.NewFakePG(t, nil)
			pg.Push(keyPrincipalRow(testPrincipal(7, 1)))
			pg.Push(keyPrincipalRow(testPrincipal(7, 1)))
			cache := identity.NewAPIKeyCache(pg.DB(), rdb, identity.KeyCacheConfig{}, metrics.New())

			var advanced atomic.Bool
			const newerPayload = `{"project_id":"alpha","consumer_id":"alice","caller_id":"alice","kind":"end_user","plan_id":"plan-a","consumer_version":1,"plan_version":1,"entitlement_epoch":12}`
			fakeRedis.AfterCommand(func(cmd redis.Cmder) {
				if cmd.Name() != "evalsha" && cmd.Name() != "eval" {
					return
				}
				args := cmd.Args()
				if len(args) < 4 || fmt.Sprint(args[3]) != identity.KeyCacheKey(hexHash) {
					return
				}
				if !advanced.CompareAndSwap(false, true) {
					return
				}
				if tc.overwriteNewer {
					if err := rdb.Set(t.Context(), identity.KeyCacheKey(hexHash), newerPayload, time.Minute).Err(); err != nil {
						t.Errorf("overwrite newer key payload: %v", err)
					}
				}
				cache.AdvanceLocalWatermark(identity.WatermarkScopeConsumer, "alice", 10)
			})

			if p, ok := cache.ResolveKey(t.Context(), rawKey); ok || p.ConsumerID != "" {
				t.Fatalf("concurrent local stale write-back must fail closed, got ok=%t p=%+v", ok, p)
			}
			if pg.QueryCount() != 2 || cache.StaleWriteRejections() != 2 {
				t.Fatalf("queries=%d stale=%d, want 2/2", pg.QueryCount(), cache.StaleWriteRejections())
			}
			wm, ok := fakeRedis.Value(identity.ConsumerWatermarkKey("alice"))
			if !ok || wm != "10" {
				t.Fatalf("Redis consumer watermark = %q ok=%t, want 10", wm, ok)
			}
			value, exists := fakeRedis.Value(identity.KeyCacheKey(hexHash))
			if tc.wantKeyStillStore {
				if !exists || value != newerPayload {
					t.Fatalf("newer Redis cache entry was deleted or changed: exists=%t value=%q", exists, value)
				}
			} else if exists {
				t.Fatalf("stale Redis cache entry was not deleted: %q", value)
			}
		})
	}
}
