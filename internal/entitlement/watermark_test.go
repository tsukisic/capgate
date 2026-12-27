package entitlement_test

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/tsukisic/capgate/internal/admin"
	"github.com/tsukisic/capgate/internal/admission/redistest"
	"github.com/tsukisic/capgate/internal/config"
	"github.com/tsukisic/capgate/internal/entitlement"
	"github.com/tsukisic/capgate/internal/identity"
	"github.com/tsukisic/capgate/internal/metrics"
	"github.com/tsukisic/capgate/internal/outbox"
	"github.com/tsukisic/capgate/internal/outbox/kafkatest"
	"github.com/tsukisic/capgate/internal/pg/pgtest"
)

func TestDeterministicAntiResurrectionSuspendedV7VsBroadcastV8(t *testing.T) {
	db := pgtest.Open(t)
	rdb, _ := redistest.Start(t)
	brokers := kafkatest.Start(t)
	kafkatest.EnsureTopics(t, brokers, map[string]int32{"entitlement.v1": 1})
	ctx := t.Context()

	// Seed project, plan, consumers at entitlement_epoch = 7, and advance sequence to 7
	// so the next admin mutation deterministically receives epoch 8.
	db.Exec(`INSERT INTO capgate.projects (id, name) VALUES ('alpha', 'Alpha')`)
	db.Exec(`INSERT INTO capgate.plans (id, project_id, name, capabilities, max_concurrency, enforce_balance, entitlement_epoch)
		VALUES ('plan-a', 'alpha', 'Plan A', '{"chat-default":{}}'::jsonb, 4, false, 7)`)
	db.Exec(`INSERT INTO capgate.consumers (id, project_id, plan_id, kind, name, version, entitlement_epoch)
		VALUES ('alice', 'alpha', 'plan-a', 'end_user', 'Alice', 1, 7),
		       ('bob', 'alpha', 'plan-a', 'end_user', 'Bob', 1, 7)`)
	db.Exec(`SELECT setval('capgate.entitlement_epoch_seq', 7, true)`)

	aliceKey := "test-alice-v7"
	aliceDigest := sha256.Sum256([]byte(aliceKey))
	aliceHex := hex.EncodeToString(aliceDigest[:])
	db.Exec(`INSERT INTO capgate.api_keys (id, consumer_id, key_hash, key_prefix) VALUES ('key-alice-1', 'alice', ?, 'test-alice-')`, aliceDigest[:])

	bobKey := "test-bob-v7"
	bobDigest := sha256.Sum256([]byte(bobKey))
	bobHex := hex.EncodeToString(bobDigest[:])
	db.Exec(`INSERT INTO capgate.api_keys (id, consumer_id, key_hash, key_prefix) VALUES ('key-bob-1', 'bob', ?, 'test-bob-v7')`, bobDigest[:])

	m := metrics.New()
	const pgFallbackTimeout = 15 * time.Second
	wmTTL := entitlement.WatermarkTTL(10*time.Minute, 60*time.Second, pgFallbackTimeout)
	entCache := entitlement.NewCache(db, rdb, entitlement.CacheConfig{
		L1TTL:             30 * time.Second,
		L1Size:            64,
		L2TTL:             10 * time.Minute,
		PGFallbackTimeout: pgFallbackTimeout,
		WatermarkTTL:      wmTTL,
	}, m)
	keyCache := identity.NewAPIKeyCache(db, rdb, identity.KeyCacheConfig{
		L1TTL:                 30 * time.Second,
		NegativeKeyTTL:        60 * time.Second,
		NegativeKeyMaxEntries: 64,
		PGFallbackTimeout:     pgFallbackTimeout,
		WatermarkTTL:          wmTTL,
	}, m)

	log := slog.New(slog.DiscardHandler)
	prod, err := outbox.NewProducer(config.KafkaConfig{Brokers: brokers}.WithDefaults())
	if err != nil {
		t.Fatal(err)
	}
	defer prod.Close()
	relay := outbox.NewRelay(db, prod, outbox.RelayConfig{
		Interval:       20 * time.Millisecond,
		BatchSize:      50,
		ProduceTimeout: 5 * time.Second,
	}, log)

	sub, err := entitlement.NewSubscriber(rdb, entCache, keyCache, m, entitlement.SubscriberConfig{
		Brokers:      brokers,
		Topic:        "entitlement.v1",
		InstanceID:   "gw-antires",
		WatermarkTTL: wmTTL,
		RedisTimeout: 2 * time.Second,
	}, log)
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Close()

	runCtx, runCancel := context.WithCancel(ctx)
	relayDone := make(chan struct{})
	subDone := make(chan struct{})
	go func() { defer close(relayDone); relay.Run(runCtx) }()
	go func() { defer close(subDone); sub.Run(runCtx) }()
	defer func() {
		runCancel()
		<-relayDone
		<-subDone
	}()

	select {
	case <-sub.Ready():
	case <-time.After(15 * time.Second):
		t.Fatal("timed out waiting for entitlement subscriber Ready")
	}

	// Ensure Kafka consumer has finished initial AtEnd offset resolution.
	time.Sleep(150 * time.Millisecond)

	access := admin.NewAccess(db, log)

	// --- Scenario 1: Suspend v7 PG reads in BOTH APIKeyCache and EntitlementCache,
	// --- disable alice (v8), wait for broadcast watermark=8, then release v7 writes.
	keySuspended := make(chan int64, 1)
	releaseKey := make(chan struct{})
	keyCache.WithBeforeWriteBackHook(func(hCtx context.Context, epoch int64) {
		if epoch == 7 {
			select {
			case keySuspended <- epoch:
			default:
			}
			select {
			case <-releaseKey:
			case <-hCtx.Done():
			}
		}
	})

	entSuspended := make(chan int64, 1)
	releaseEnt := make(chan struct{})
	entCache.WithBeforeWriteBackHook(func(hCtx context.Context, epoch int64) {
		if epoch == 7 {
			select {
			case entSuspended <- epoch:
			default:
			}
			select {
			case <-releaseEnt:
			case <-hCtx.Done():
			}
		}
	})

	alicePrincipalV7 := identity.Principal{
		ProjectID: "alpha", ConsumerID: "alice", CallerID: "alice",
		Kind: identity.KindEndUser, PlanID: "plan-a",
		ConsumerVersion: 1, PlanVersion: 1, EntitlementEpoch: 7,
	}

	type keyRes struct {
		p  identity.Principal
		ok bool
	}
	keyDone := make(chan keyRes, 1)
	go func() {
		p, ok := keyCache.ResolveKey(ctx, aliceKey)
		keyDone <- keyRes{p: p, ok: ok}
	}()

	type entRes struct {
		snap *entitlement.Snapshot
		err  error
	}
	entDone := make(chan entRes, 1)
	go func() {
		snap, err := entCache.Load(ctx, alicePrincipalV7)
		entDone <- entRes{snap: snap, err: err}
	}()

	select {
	case ep := <-keySuspended:
		if ep != 7 {
			t.Fatalf("expected key PG read epoch 7, got %d", ep)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for APIKeyCache v7 PG read to suspend")
	}
	select {
	case ep := <-entSuspended:
		if ep != 7 {
			t.Fatalf("expected entitlement PG read epoch 7, got %d", ep)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for EntitlementCache v7 PG read to suspend")
	}

	// Admin disables alice -> allocates epoch 8 and writes entitlement.v1 outbox row.
	rec := httptest.NewRecorder()
	access.DisableConsumer(rec, httptest.NewRequest(http.MethodPost, "/admin/consumers/alice/disable", nil), "alice")
	if rec.Code != http.StatusNoContent {
		t.Fatalf("DisableConsumer status=%d body=%s", rec.Code, rec.Body.String())
	}

	// Wait until Relay + Subscriber advance Redis watermark ent:wm:consumer:alice to 8.
	deadline := time.Now().Add(10 * time.Second)
	for {
		wmVal, err := rdb.Get(ctx, identity.ConsumerWatermarkKey("alice")).Result()
		if err == nil && wmVal == "8" {
			wmPTTL, _ := rdb.PTTL(ctx, identity.ConsumerWatermarkKey("alice")).Result()
			if wmPTTL < 10*time.Minute {
				t.Fatalf("watermark TTL %v must be >= L2 TTL (10m)", wmPTTL)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for ent:wm:consumer:alice=8, got %q err=%v", wmVal, err)
		}
		time.Sleep(20 * time.Millisecond)
	}

	// Resume both suspended v7 reads -> BOTH L2 cache_set_if_fresh.lua and L1 MUST reject writes!
	close(releaseKey)
	close(releaseEnt)

	kr := <-keyDone
	if kr.ok || kr.p.ConsumerID != "" {
		t.Fatalf("expected suspended in-flight v7 key read to fail closed after bounded recheck, got ok=%t p=%+v", kr.ok, kr.p)
	}
	er := <-entDone
	if er.snap != nil || !errors.Is(er.err, sql.ErrNoRows) {
		t.Fatalf("expected suspended in-flight v7 entitlement read to fail closed with sql.ErrNoRows, got snap=%+v err=%v", er.snap, er.err)
	}

	// Verify BOTH caches rejected the stale v7 write-back and wrote NOTHING to L1 or L2.
	if got := keyCache.StaleWriteRejections(); got != 1 {
		t.Fatalf("keyCache StaleWriteRejections = %d, want 1", got)
	}
	if got := entCache.StaleWriteRejections(); got != 1 {
		t.Fatalf("entCache StaleWriteRejections = %d, want 1", got)
	}
	if val, err := rdb.Get(ctx, identity.KeyCacheKey(aliceHex)).Result(); err != nil || val != "none" {
		t.Fatalf("expected revoked alice key negative marker none (not stale v7), got %q err=%v", val, err)
	}
	if exists, _ := rdb.Exists(ctx, entitlement.CacheKey("alice")).Result(); exists != 0 {
		t.Fatal("stale v7 entitlement entry was resurrected in Redis L2")
	}
	if p, ok := keyCache.ResolveKey(ctx, aliceKey); ok {
		t.Fatalf("stale v7 API key entry was resurrected: %+v", p)
	}
	if _, ok := entCache.L1Expiry("alice"); ok {
		t.Fatal("stale v7 entitlement entry was resurrected in L1")
	}

	// Clear hooks and verify immediate subsequent requests fail closed (401 / ErrNoRows).
	keyCache.WithBeforeWriteBackHook(nil)
	entCache.WithBeforeWriteBackHook(nil)

	if p, ok := keyCache.ResolveKey(ctx, aliceKey); ok {
		t.Fatalf("disabled consumer's API key resurrected: %+v", p)
	}
	if snap, err := entCache.Load(ctx, alicePrincipalV7); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("disabled consumer's entitlement resurrected: snap=%+v err=%v", snap, err)
	}

	// Verify Prometheus watermark rejection & advancement counters are exported.
	metricsRec := httptest.NewRecorder()
	m.Handler().ServeHTTP(metricsRec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	metricsBody := metricsRec.Body.String()
	if !strings.Contains(metricsBody, `capgate_entitlement_watermark_total{result="rejected_stale"} 2`) {
		t.Fatalf("expected rejected_stale=2 in /metrics, got:\n%s", metricsBody)
	}
	if !strings.Contains(metricsBody, `capgate_entitlement_watermark_total{result="advanced"}`) {
		t.Fatalf("expected advanced counter in /metrics, got:\n%s", metricsBody)
	}

	// --- Scenario 2: RevokeKey (epoch 9) vs suspended v7 APIKeyCache read for bob ---
	bobSuspended := make(chan int64, 1)
	releaseBob := make(chan struct{})
	keyCache.WithBeforeWriteBackHook(func(hCtx context.Context, epoch int64) {
		if epoch == 7 {
			select {
			case bobSuspended <- epoch:
			default:
			}
			select {
			case <-releaseBob:
			case <-hCtx.Done():
			}
		}
	})

	bobDone := make(chan keyRes, 1)
	go func() {
		p, ok := keyCache.ResolveKey(ctx, bobKey)
		bobDone <- keyRes{p: p, ok: ok}
	}()

	select {
	case <-bobSuspended:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for bob v7 key read to suspend")
	}

	revokeRec := httptest.NewRecorder()
	access.RevokeKey(revokeRec, httptest.NewRequest(http.MethodDelete, "/admin/keys/key-bob-1", nil), "key-bob-1")
	if revokeRec.Code != http.StatusNoContent {
		t.Fatalf("RevokeKey status=%d body=%s", revokeRec.Code, revokeRec.Body.String())
	}

	deadline = time.Now().Add(10 * time.Second)
	for {
		wmKeyVal, err1 := rdb.Get(ctx, identity.KeyWatermarkKey(bobHex)).Result()
		wmConsVal, err2 := rdb.Get(ctx, identity.ConsumerWatermarkKey("bob")).Result()
		if err1 == nil && wmKeyVal == "9" && err2 == nil && wmConsVal == "9" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for bob key/consumer watermarks=9: key=%q(%v) cons=%q(%v)", wmKeyVal, err1, wmConsVal, err2)
		}
		time.Sleep(20 * time.Millisecond)
	}

	close(releaseBob)
	br := <-bobDone
	if br.ok || br.p.ConsumerID != "" {
		t.Fatalf("revoked bob key must fail closed after bounded recheck, got ok=%t p=%+v", br.ok, br.p)
	}

	if got := keyCache.StaleWriteRejections(); got != 2 {
		t.Fatalf("keyCache StaleWriteRejections = %d, want 2", got)
	}
	if val, err := rdb.Get(ctx, identity.KeyCacheKey(bobHex)).Result(); err != nil || val != "none" {
		t.Fatalf("expected revoked bob key negative marker none (not stale v7), got %q err=%v", val, err)
	}
	if p, ok := keyCache.ResolveKey(ctx, bobKey); ok {
		t.Fatalf("revoked bob key resurrected: %+v", p)
	}

	keyCache.WithBeforeWriteBackHook(nil)
	if p, ok := keyCache.ResolveKey(ctx, bobKey); ok {
		t.Fatalf("revoked bob key succeeded after resume: %+v", p)
	}
}

func TestAdvanceWatermarkMonotonicityAndDelegatedAuthoritativeBypass(t *testing.T) {
	db := pgtest.Open(t)
	rdb, _ := redistest.Start(t)
	ctx := t.Context()

	// Seed a v7 entitlement record in Redis.
	v7Payload, _ := json.Marshal(entitlement.CachedRecord{
		ProjectID:  "alpha",
		ConsumerID: "alice",
		PlanID:     "plan-a",
		Version:    7,
	})
	if err := rdb.Set(ctx, entitlement.CacheKey("alice"), v7Payload, 10*time.Minute).Err(); err != nil {
		t.Fatal(err)
	}

	wmTTL := 12 * time.Minute
	res, err := entitlement.AdvanceWatermark(ctx, rdb, entitlement.Event{
		EventID:    "evt-8",
		ScopeKind:  entitlement.ScopeConsumer,
		ScopeID:    "alice",
		ConsumerID: "alice",
		Action:     entitlement.ActionConsumerDisabled,
		Epoch:      8,
		OccurredAt: time.Now().UTC(),
	}, wmTTL)
	if err != nil {
		t.Fatal(err)
	}
	if res.AdvancedCount != 1 || res.DeletedCount != 1 || res.EffectiveWatermark != 8 {
		t.Fatalf("unexpected AdvanceWatermark(8) result: %+v", res)
	}
	if exists, _ := rdb.Exists(ctx, entitlement.CacheKey("alice")).Result(); exists != 0 {
		t.Fatal("expected stale v7 ent:alice to be deleted")
	}

	// Write a fresh v8 entry via CacheSetIfFresh (must succeed because 8 >= 8).
	v8Payload, _ := json.Marshal(entitlement.CachedRecord{
		ProjectID:  "alpha",
		ConsumerID: "alice",
		PlanID:     "plan-a",
		Version:    8,
	})
	written, err := identity.CacheSetIfFresh(ctx, rdb, entitlement.CacheKey("alice"), v8Payload, 10*time.Minute, 8, identity.ConsumerWatermarkKey("alice"))
	if err != nil || !written {
		t.Fatalf("expected v8 CacheSetIfFresh to succeed: written=%t err=%v", written, err)
	}

	// Out-of-order older event (epoch 6) MUST NOT regress watermark and MUST NOT delete fresh v8 cache!
	resOld, err := entitlement.AdvanceWatermark(ctx, rdb, entitlement.Event{
		EventID:    "evt-6",
		ScopeKind:  entitlement.ScopeConsumer,
		ScopeID:    "alice",
		ConsumerID: "alice",
		Action:     entitlement.ActionGrantAdded,
		Epoch:      6,
		OccurredAt: time.Now().UTC(),
	}, wmTTL)
	if err != nil {
		t.Fatal(err)
	}
	if resOld.AdvancedCount != 0 || resOld.DeletedCount != 0 || resOld.EffectiveWatermark != 8 {
		t.Fatalf("out-of-order v6 should not regress watermark or delete v8 cache: %+v", resOld)
	}
	if wm, err := rdb.Get(ctx, identity.ConsumerWatermarkKey("alice")).Result(); err != nil || wm != "8" {
		t.Fatalf("watermark regressed: got %q err=%v", wm, err)
	}
	if exists, _ := rdb.Exists(ctx, entitlement.CacheKey("alice")).Result(); exists != 1 {
		t.Fatal("out-of-order v6 deleted fresh v8 ent:alice")
	}

	// Verify LoadDelegated always queries PG authoritatively (never reads cache even if ent:alice exists).
	db.Exec(`INSERT INTO capgate.projects (id, name) VALUES ('alpha', 'Alpha')`)
	db.Exec(`INSERT INTO capgate.plans (id, project_id, name, capabilities, max_concurrency, enforce_balance)
		VALUES ('plan-a', 'alpha', 'A', '{"embed-default":{}}'::jsonb, 2, false)`)
	db.Exec(`INSERT INTO capgate.consumers (id, project_id, plan_id, kind, name, version)
		VALUES ('alice', 'alpha', 'plan-a', 'end_user', 'Alice', 1)`)

	if _, snap, err := entitlement.LoadDelegated(ctx, db, "alpha", "alice", 1, 1, identity.KBCallerID, []string{"embed-default"}); err != nil || snap == nil {
		t.Fatalf("LoadDelegated for active consumer failed: snap=%+v err=%v", snap, err)
	}
	// Disable consumer directly in PG without publishing any broadcast -> LoadDelegated MUST fail immediately.
	db.Exec(`UPDATE capgate.consumers SET disabled_at = now() WHERE id = 'alice'`)
	if _, _, err := entitlement.LoadDelegated(ctx, db, "alpha", "alice", 1, 1, identity.KBCallerID, []string{"embed-default"}); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("LoadDelegated should immediately reject disabled consumer via PG, got err=%v", err)
	}
}
