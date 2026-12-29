package entitlement_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tsukisic/capgate/internal/admission/redistest"
	"github.com/tsukisic/capgate/internal/entitlement"
	"github.com/tsukisic/capgate/internal/identity"
	"github.com/tsukisic/capgate/internal/metrics"
	"github.com/tsukisic/capgate/internal/pg/pgtest"
)

type staticWatermarkGuard struct {
	allow bool
	calls atomic.Int64
}

func (g *staticWatermarkGuard) AllowWrite(_ context.Context, _ string, _ int64) (bool, error) {
	g.calls.Add(1)
	return g.allow, nil
}

func TestTwoLevelEntitlementCacheAndL1InheritsL2TTL(t *testing.T) {
	rdb, _ := redistest.Start(t)
	db := pgtest.Open(t)
	ctx := t.Context()

	db.Exec(`INSERT INTO capgate.projects (id, name) VALUES ('alpha', 'Alpha')`)
	db.Exec(`INSERT INTO capgate.plans (id, project_id, name, capabilities, max_concurrency, enforce_balance)
		VALUES ('plan-a', 'alpha', 'A', '{"chat-default":{},"search_knowledge":{}}'::jsonb, 3, true)`)
	db.Exec(`INSERT INTO capgate.consumers (id, project_id, plan_id, kind, name, version)
		VALUES ('alice', 'alpha', 'plan-a', 'end_user', 'Alice', 2)`)
	db.Exec(`INSERT INTO capgate.kb_grants (project_id, consumer_id, mode, prefix, tag)
		VALUES ('alpha', 'alice', 'read', 'docs/', NULL)`)

	principal := identity.Principal{
		ProjectID: "alpha", ConsumerID: "alice", CallerID: "alice",
		Kind: identity.KindEndUser, PlanID: "plan-a",
		ConsumerVersion: 2, PlanVersion: 1,
	}

	cfg := entitlement.CacheConfig{
		L1TTL:             30 * time.Second,
		L1Size:            64,
		L2TTL:             10 * time.Minute,
		PGFallbackTimeout: 2 * time.Second,
	}
	cacheA := entitlement.NewCache(db, rdb, cfg, metrics.New())

	// 1. Cold load populates L2 Redis and L1.
	snap1, err := cacheA.Load(ctx, principal)
	if err != nil || !snap1.AllowsCapability("chat-default") || !snap1.AllowsTool("search_knowledge", entitlement.Read) || snap1.SlotLimit != 3 {
		t.Fatalf("first load: snap=%+v err=%v", snap1, err)
	}
	l2TTL, err := rdb.PTTL(ctx, entitlement.CacheKey("alice")).Result()
	if err != nil || l2TTL < 8*time.Minute || l2TTL > 12*time.Minute {
		t.Fatalf("L2 TTL = %v, want 10m ± 10%%", l2TTL)
	}

	// 2. Shorten L2 TTL to 4s, then load on a fresh instance cacheB (empty L1, L1TTL=30s).
	// L1 MUST inherit L2's remaining TTL (~4s) and MUST NOT extend it to 30s!
	if err := rdb.PExpire(ctx, entitlement.CacheKey("alice"), 4*time.Second).Err(); err != nil {
		t.Fatal(err)
	}
	cacheB := entitlement.NewCache(db, rdb, cfg, metrics.New())
	before := time.Now()
	snap2, err := cacheB.Load(ctx, principal)
	if err != nil || !snap2.AllowsCapability("chat-default") {
		t.Fatalf("cacheB L2 hit load: snap=%+v err=%v", snap2, err)
	}
	exp, ok := cacheB.L1Expiry("alice")
	if !ok {
		t.Fatal("expected alice to be present in cacheB L1")
	}
	l1Remaining := exp.Sub(before)
	if l1Remaining <= 0 || l1Remaining > 5*time.Second {
		t.Fatalf("L1 TTL did not inherit L2 remaining TTL: got %v, want <= 5s (L1TTL is 30s)", l1Remaining)
	}

	// 3. Watermark guard seam: when guard rejects write, cache does not backfill Redis/L1.
	if err := rdb.Del(ctx, entitlement.CacheKey("alice")).Err(); err != nil {
		t.Fatal(err)
	}
	guard := &staticWatermarkGuard{allow: false}
	cacheC := entitlement.NewCache(db, rdb, cfg, metrics.New()).WithWatermarkGuard(guard)
	if snap, err := cacheC.Load(ctx, principal); snap != nil || !errors.Is(err, entitlement.ErrStaleWatermark) {
		t.Fatalf("guard-rejected load must fail closed, got snap=%+v err=%v", snap, err)
	}
	if guard.calls.Load() != 2 {
		t.Fatalf("watermark guard calls = %d, want 2 (initial + bounded retry)", guard.calls.Load())
	}
	if got := cacheC.StaleWriteRejections(); got != 2 {
		t.Fatalf("StaleWriteRejections = %d, want 2", got)
	}
	if _, ok := cacheC.L1Expiry("alice"); ok {
		t.Fatal("watermark-rejected entry should not be written to L1")
	}
	if exists, _ := rdb.Exists(ctx, entitlement.CacheKey("alice")).Result(); exists != 0 {
		t.Fatal("watermark-rejected entry should not be written to L2 Redis")
	}

	// 4. Concurrent cold loads coalesce cleanly via singleflight without races.
	cacheD := entitlement.NewCache(db, rdb, cfg, metrics.New())
	var wg sync.WaitGroup
	start := make(chan struct{})
	for range 12 {
		wg.Go(func() {
			<-start
			snap, err := cacheD.Load(ctx, principal)
			if err != nil || snap == nil || !snap.AllowsCapability("chat-default") {
				t.Errorf("concurrent load failed: snap=%+v err=%v", snap, err)
			}
		})
	}
	close(start)
	wg.Wait()
}
