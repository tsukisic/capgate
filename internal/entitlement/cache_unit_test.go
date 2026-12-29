package entitlement_test

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/tsukisic/capgate/internal/entitlement"
	"github.com/tsukisic/capgate/internal/identity"
	"github.com/tsukisic/capgate/internal/metrics"
	"github.com/tsukisic/capgate/internal/testkit"
)

var entColumns = []string{
	"capabilities", "max_concurrency", "tpm", "enforce_balance", "grants", "entitlement_epoch",
}

func entRow(maxConcurrency int32, epoch int64) testkit.PGResult {
	return testkit.PGResult{
		Columns: entColumns,
		Rows: [][]driver.Value{{
			[]byte(`{"chat-default":{},"fresh-cap":{}}`),
			int64(maxConcurrency),
			nil,
			false,
			[]byte(`[{"mode":"read","prefix":"docs/","tag":null}]`),
			epoch,
		}},
	}
}

func entEmptyRow() testkit.PGResult {
	return testkit.PGResult{Columns: entColumns}
}

func entPrincipal() identity.Principal {
	return identity.Principal{
		ProjectID:       "alpha",
		ConsumerID:      "alice",
		CallerID:        "alice",
		Kind:            identity.KindEndUser,
		PlanID:          "plan-a",
		ConsumerVersion: 2,
		PlanVersion:     1,
	}
}

func TestCacheStaleWriteBackRetriesOnceAndReturnsFreshSnapshot(t *testing.T) {
	fakeRedis := testkit.NewFakeRedis()
	rdb := fakeRedis.Client()
	defer func() { _ = rdb.Close() }()
	ctx := t.Context()
	if err := rdb.Set(ctx, identity.ConsumerWatermarkKey("alice"), "10", time.Minute).Err(); err != nil {
		t.Fatal(err)
	}

	pg := testkit.NewFakePG(t, nil)
	pg.Push(entRow(2, 7))
	pg.Push(entRow(4, 10))

	cache := entitlement.NewCache(pg.DB(), rdb, entitlement.CacheConfig{}, metrics.New())
	var hookCalls atomic.Int32
	cache.WithBeforeWriteBackHook(func(context.Context, int64) { hookCalls.Add(1) })

	snap, err := cache.Load(ctx, entPrincipal())
	if err != nil || snap == nil || snap.EntitlementEpoch != 10 || snap.SlotLimit != 4 {
		t.Fatalf("expected fresh epoch 10 slot 4, got snap=%+v err=%v", snap, err)
	}
	if pg.QueryCount() != 2 {
		t.Fatalf("PG query count = %d, want 2", pg.QueryCount())
	}
	if got := cache.StaleWriteRejections(); got != 1 {
		t.Fatalf("StaleWriteRejections = %d, want 1", got)
	}
	if got := hookCalls.Load(); got != 1 {
		t.Fatalf("beforeWriteBack hook calls = %d, want 1", got)
	}
	if _, ok := cache.L1Expiry("alice"); !ok {
		t.Fatal("fresh snapshot was not written to L1")
	}
	var foundEpoch int64
	for _, write := range fakeRedis.Writes() {
		if write.Key == entitlement.CacheKey("alice") {
			var rec entitlement.CachedRecord
			if err := json.Unmarshal([]byte(write.Value), &rec); err != nil {
				t.Fatal(err)
			}
			foundEpoch = rec.Version
		}
	}
	if foundEpoch != 10 {
		t.Fatalf("L2 written version = %d, want 10", foundEpoch)
	}
}

func TestCachePersistentStaleFailsClosed(t *testing.T) {
	fakeRedis := testkit.NewFakeRedis()
	rdb := fakeRedis.Client()
	defer func() { _ = rdb.Close() }()
	ctx := t.Context()
	if err := rdb.Set(ctx, identity.ConsumerWatermarkKey("alice"), "10", time.Minute).Err(); err != nil {
		t.Fatal(err)
	}

	pg := testkit.NewFakePG(t, nil)
	pg.Push(entRow(2, 7))
	pg.Push(entRow(2, 7))
	cache := entitlement.NewCache(pg.DB(), rdb, entitlement.CacheConfig{}, metrics.New())
	snap, err := cache.Load(ctx, entPrincipal())
	if snap != nil || !errors.Is(err, entitlement.ErrStaleWatermark) {
		t.Fatalf("persistent stale must fail closed with ErrStaleWatermark, got snap=%+v err=%v", snap, err)
	}
	if pg.QueryCount() != 2 {
		t.Fatalf("PG query count = %d, want 2", pg.QueryCount())
	}
	if got := cache.StaleWriteRejections(); got != 2 {
		t.Fatalf("StaleWriteRejections = %d, want 2", got)
	}
	if _, ok := cache.L1Expiry("alice"); ok {
		t.Fatal("persistent stale snapshot must not be cached in L1")
	}
	if val, ok := fakeRedis.Value(entitlement.CacheKey("alice")); ok {
		t.Fatalf("persistent stale race wrote L2 entry %q", val)
	}
}

func TestCacheStaleRetryRevocationReturnsNoRows(t *testing.T) {
	fakeRedis := testkit.NewFakeRedis()
	rdb := fakeRedis.Client()
	defer func() { _ = rdb.Close() }()
	ctx := t.Context()
	if err := rdb.Set(ctx, identity.ConsumerWatermarkKey("alice"), "10", time.Minute).Err(); err != nil {
		t.Fatal(err)
	}

	pg := testkit.NewFakePG(t, nil)
	pg.Push(entRow(2, 7))
	pg.Push(entEmptyRow())
	cache := entitlement.NewCache(pg.DB(), rdb, entitlement.CacheConfig{}, metrics.New())
	snap, err := cache.Load(ctx, entPrincipal())
	if snap != nil || !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("revocation on retry must return sql.ErrNoRows, got snap=%+v err=%v", snap, err)
	}
	if pg.QueryCount() != 2 || cache.StaleWriteRejections() != 1 {
		t.Fatalf("queries=%d stale=%d, want 2/1", pg.QueryCount(), cache.StaleWriteRejections())
	}
	if _, ok := cache.L1Expiry("alice"); ok {
		t.Fatal("revoked retry snapshot must not be cached in L1")
	}
}

type errorWatermarkGuard struct {
	calls atomic.Int32
	err   error
}

func (g *errorWatermarkGuard) AllowWrite(context.Context, string, int64) (bool, error) {
	g.calls.Add(1)
	return false, g.err
}

type rejectWatermarkGuard struct {
	calls atomic.Int32
}

func (g *rejectWatermarkGuard) AllowWrite(context.Context, string, int64) (bool, error) {
	g.calls.Add(1)
	return false, nil
}

func TestCacheWatermarkGuardRejectVsTransientError(t *testing.T) {
	t.Run("guard error degrades without stale rejection", func(t *testing.T) {
		fakeRedis := testkit.NewFakeRedis()
		rdb := fakeRedis.Client()
		defer func() { _ = rdb.Close() }()
		pg := testkit.NewFakePG(t, nil)
		pg.Push(entRow(2, 7))
		cache := entitlement.NewCache(pg.DB(), rdb, entitlement.CacheConfig{}, metrics.New())
		guard := &errorWatermarkGuard{err: errors.New("guard backend down")}
		cache.WithWatermarkGuard(guard)
		snap, err := cache.Load(t.Context(), entPrincipal())
		if err != nil || snap == nil || snap.EntitlementEpoch != 7 {
			t.Fatalf("guard transient error must not reject valid snapshot: snap=%+v err=%v", snap, err)
		}
		if pg.QueryCount() != 1 || cache.StaleWriteRejections() != 0 || guard.calls.Load() != 1 {
			t.Fatalf("queries=%d stale=%d guardCalls=%d, want 1/0/1",
				pg.QueryCount(), cache.StaleWriteRejections(), guard.calls.Load())
		}
		if _, ok := cache.L1Expiry("alice"); !ok {
			t.Fatal("expected degraded L1 write under guard error")
		}
		if _, ok := fakeRedis.Value(entitlement.CacheKey("alice")); !ok {
			t.Fatal("expected degraded L2 write under guard error")
		}
	})

	t.Run("guard rejection triggers bounded recheck and fails closed", func(t *testing.T) {
		pg := testkit.NewFakePG(t, nil)
		pg.Push(entRow(2, 7))
		pg.Push(entRow(2, 7))
		cache := entitlement.NewCache(pg.DB(), nil, entitlement.CacheConfig{}, metrics.New())
		guard := &rejectWatermarkGuard{}
		cache.WithWatermarkGuard(guard)
		snap, err := cache.Load(t.Context(), entPrincipal())
		if snap != nil || !errors.Is(err, entitlement.ErrStaleWatermark) {
			t.Fatalf("guard rejection must fail closed, got snap=%+v err=%v", snap, err)
		}
		if pg.QueryCount() != 2 || cache.StaleWriteRejections() != 2 || guard.calls.Load() != 2 {
			t.Fatalf("queries=%d stale=%d guardCalls=%d, want 2/2/2",
				pg.QueryCount(), cache.StaleWriteRejections(), guard.calls.Load())
		}
		if _, ok := cache.L1Expiry("alice"); ok {
			t.Fatal("guard-rejected snapshot must not be cached in L1")
		}
	})
}

func TestCacheLocalWatermarkRejectionRetriesBounded(t *testing.T) {
	t.Run("fresh retry succeeds", func(t *testing.T) {
		pg := testkit.NewFakePG(t, nil)
		pg.Push(entRow(2, 7))
		pg.Push(entRow(4, 10))
		cache := entitlement.NewCache(pg.DB(), nil, entitlement.CacheConfig{}, metrics.New())
		if !cache.AdvanceLocalWatermark(identity.WatermarkScopeConsumer, "alice", 10) {
			t.Fatal("expected local watermark advance")
		}
		snap, err := cache.Load(t.Context(), entPrincipal())
		if err != nil || snap == nil || snap.EntitlementEpoch != 10 || snap.SlotLimit != 4 {
			t.Fatalf("expected fresh epoch 10 after local stale rejection, got snap=%+v err=%v", snap, err)
		}
		if pg.QueryCount() != 2 || cache.StaleWriteRejections() != 1 {
			t.Fatalf("queries=%d stale=%d, want 2/1", pg.QueryCount(), cache.StaleWriteRejections())
		}
	})

	t.Run("persistent local stale fails closed", func(t *testing.T) {
		pg := testkit.NewFakePG(t, nil)
		pg.Push(entRow(2, 7))
		pg.Push(entRow(2, 7))
		cache := entitlement.NewCache(pg.DB(), nil, entitlement.CacheConfig{}, metrics.New())
		cache.AdvanceLocalWatermark(identity.WatermarkScopeConsumer, "alice", 10)
		snap, err := cache.Load(t.Context(), entPrincipal())
		if snap != nil || !errors.Is(err, entitlement.ErrStaleWatermark) {
			t.Fatalf("local stale persistent must fail closed, got snap=%+v err=%v", snap, err)
		}
		if pg.QueryCount() != 2 || cache.StaleWriteRejections() != 2 {
			t.Fatalf("queries=%d stale=%d, want 2/2", pg.QueryCount(), cache.StaleWriteRejections())
		}
	})
}

func TestCacheRedisTransientErrorDegradesInsteadOfStaleFailClosed(t *testing.T) {
	fakeRedis := testkit.NewFakeRedis()
	rdb := fakeRedis.Client()
	defer func() { _ = rdb.Close() }()
	fakeRedis.FailAll(errors.New("redis unavailable"))

	pg := testkit.NewFakePG(t, nil)
	pg.Push(entRow(2, 7))
	cache := entitlement.NewCache(pg.DB(), rdb, entitlement.CacheConfig{}, metrics.New())
	snap, err := cache.Load(t.Context(), entPrincipal())
	if err != nil || snap == nil || snap.EntitlementEpoch != 7 {
		t.Fatalf("Redis error must not reject valid PG fallback, got snap=%+v err=%v", snap, err)
	}
	if pg.QueryCount() != 1 || cache.StaleWriteRejections() != 0 {
		t.Fatalf("queries=%d stale=%d, want 1/0", pg.QueryCount(), cache.StaleWriteRejections())
	}
	if _, ok := cache.L1Expiry("alice"); !ok {
		t.Fatal("expected L1 fallback write under Redis error")
	}
}

func TestCacheSingleflightKeyIncludesPermissionVersions(t *testing.T) {
	started := make(chan int64, 3)
	release := make(chan struct{})
	var releaseOnce sync.Once
	closeRelease := func() { releaseOnce.Do(func() { close(release) }) }
	defer closeRelease()

	pg := testkit.NewFakePG(t, func(_ string, args []driver.NamedValue) (testkit.PGResult, error) {
		cv := args[2].Value.(int64)
		pv := args[4].Value.(int64)
		started <- cv*100 + pv
		<-release
		return entRow(int32(cv*10+pv), cv*10+pv), nil
	})
	cache := entitlement.NewCache(pg.DB(), nil, entitlement.CacheConfig{}, metrics.New())

	principals := []identity.Principal{
		{
			ProjectID: "alpha", ConsumerID: "alice", CallerID: "alice",
			Kind: identity.KindEndUser, PlanID: "plan-a",
			ConsumerVersion: 1, PlanVersion: 1,
		},
		{
			ProjectID: "alpha", ConsumerID: "alice", CallerID: "alice",
			Kind: identity.KindEndUser, PlanID: "plan-a",
			ConsumerVersion: 2, PlanVersion: 1,
		},
		{
			ProjectID: "alpha", ConsumerID: "alice", CallerID: "alice",
			Kind: identity.KindEndUser, PlanID: "plan-a",
			ConsumerVersion: 1, PlanVersion: 2,
		},
	}

	type result struct {
		idx       int
		snapLimit int
		snapEpoch int64
		err       error
	}
	results := make(chan result, len(principals))
	var wg sync.WaitGroup
	for i, p := range principals {
		wg.Go(func() {
			snap, err := cache.Load(t.Context(), p)
			if err != nil {
				results <- result{idx: i, err: err}
				return
			}
			results <- result{
				idx:       i,
				snapLimit: snap.SlotLimit,
				snapEpoch: snap.EntitlementEpoch,
			}
		})
	}

	for range principals {
		select {
		case <-started:
		case <-time.After(5 * time.Second):
			closeRelease()
			wg.Wait()
			t.Fatal("concurrent loads with different permission versions were coalesced")
		}
	}
	closeRelease()
	wg.Wait()
	close(results)

	byIdx := make(map[int]result)
	for res := range results {
		if res.err != nil {
			t.Fatalf("load %d failed: %v", res.idx, res.err)
		}
		byIdx[res.idx] = res
	}
	for i, p := range principals {
		want := int(p.ConsumerVersion*10 + p.PlanVersion)
		if got := byIdx[i]; got.snapLimit != want || got.snapEpoch != int64(want) {
			t.Fatalf("load %d got limit=%d epoch=%d, want %d", i, got.snapLimit, got.snapEpoch, want)
		}
	}
	if pg.QueryCount() != len(principals) {
		t.Fatalf("PG query count = %d, want %d", pg.QueryCount(), len(principals))
	}
}

func TestCacheLocalStalePrecheckRejectsBeforeRedis(t *testing.T) {
	fakeRedis := testkit.NewFakeRedis()
	rdb := fakeRedis.Client()
	defer func() { _ = rdb.Close() }()

	pg := testkit.NewFakePG(t, nil)
	pg.Push(entRow(2, 7))
	pg.Push(entRow(2, 7))
	cache := entitlement.NewCache(pg.DB(), rdb, entitlement.CacheConfig{}, metrics.New())
	cache.AdvanceLocalWatermark(identity.WatermarkScopeConsumer, "alice", 10)
	snap, err := cache.Load(t.Context(), entPrincipal())
	if snap != nil || !errors.Is(err, entitlement.ErrStaleWatermark) {
		t.Fatalf("local stale write-back must fail closed, got snap=%+v err=%v", snap, err)
	}
	if pg.QueryCount() != 2 || cache.StaleWriteRejections() != 2 {
		t.Fatalf("queries=%d stale=%d, want 2/2", pg.QueryCount(), cache.StaleWriteRejections())
	}
	if writes := fakeRedis.Writes(); len(writes) != 0 {
		t.Fatalf("local stale write-back wrote Redis: %+v", writes)
	}
	if _, exists := fakeRedis.Value(entitlement.CacheKey("alice")); exists {
		t.Fatal("local stale entitlement was stored in Redis")
	}
}

func TestCacheConcurrentLocalWatermarkAdvancePushesWatermarkAndEvicts(t *testing.T) {
	for _, tc := range []struct {
		name              string
		overwriteNewer    bool
		wantKeyStillStore bool
	}{
		{name: "stale written record is deleted"},
		{name: "newer stored epoch is preserved", overwriteNewer: true, wantKeyStillStore: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fakeRedis := testkit.NewFakeRedis()
			rdb := fakeRedis.Client()
			defer func() { _ = rdb.Close() }()
			pg := testkit.NewFakePG(t, nil)
			pg.Push(entRow(2, 7))
			pg.Push(entRow(2, 7))
			cache := entitlement.NewCache(pg.DB(), rdb, entitlement.CacheConfig{}, metrics.New())

			newerPayload, err := json.Marshal(entitlement.CachedRecord{
				ProjectID: "alpha", ConsumerID: "alice", PlanID: "plan-a", Version: 12,
			})
			if err != nil {
				t.Fatal(err)
			}
			var advanced atomic.Bool
			fakeRedis.AfterCommand(func(cmd redis.Cmder) {
				if cmd.Name() != "evalsha" && cmd.Name() != "eval" {
					return
				}
				args := cmd.Args()
				if len(args) < 4 || fmt.Sprint(args[3]) != entitlement.CacheKey("alice") {
					return
				}
				if !advanced.CompareAndSwap(false, true) {
					return
				}
				if tc.overwriteNewer {
					if err := rdb.Set(t.Context(), entitlement.CacheKey("alice"), newerPayload, time.Minute).Err(); err != nil {
						t.Errorf("overwrite newer entitlement payload: %v", err)
					}
				}
				cache.AdvanceLocalWatermark(identity.WatermarkScopeConsumer, "alice", 10)
			})

			snap, err := cache.Load(t.Context(), entPrincipal())
			if snap != nil || !errors.Is(err, entitlement.ErrStaleWatermark) {
				t.Fatalf("concurrent local stale write-back must fail closed, got snap=%+v err=%v", snap, err)
			}
			if pg.QueryCount() != 2 || cache.StaleWriteRejections() != 2 {
				t.Fatalf("queries=%d stale=%d, want 2/2", pg.QueryCount(), cache.StaleWriteRejections())
			}
			wm, ok := fakeRedis.Value(identity.ConsumerWatermarkKey("alice"))
			if !ok || wm != "10" {
				t.Fatalf("Redis consumer watermark = %q ok=%t, want 10", wm, ok)
			}
			value, exists := fakeRedis.Value(entitlement.CacheKey("alice"))
			if tc.wantKeyStillStore {
				if !exists || value != string(newerPayload) {
					t.Fatalf("newer Redis entitlement was deleted or changed: exists=%t value=%q", exists, value)
				}
			} else if exists {
				t.Fatalf("stale Redis entitlement was not deleted: %q", value)
			}
		})
	}
}
