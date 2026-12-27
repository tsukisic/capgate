package server

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/redis/go-redis/v9"
	"github.com/tsukisic/capgate/internal/admission/redistest"
	"github.com/tsukisic/capgate/internal/config"
	"github.com/tsukisic/capgate/internal/entitlement"
	"github.com/tsukisic/capgate/internal/identity"
	"github.com/tsukisic/capgate/internal/ledger"
	"github.com/tsukisic/capgate/internal/metrics"
	"github.com/tsukisic/capgate/internal/outbox"
	"github.com/tsukisic/capgate/internal/outbox/kafkatest"
	"github.com/tsukisic/capgate/internal/pg/pgtest"
	"github.com/tsukisic/capgate/internal/protocol"
	"gorm.io/gorm"
)

type testGatewayInstance struct {
	id       string
	router   *gin.Engine
	entCache *entitlement.Cache
	keyCache *identity.APIKeyCache
	sub      *entitlement.Subscriber
}

func newTestGatewayInstance(
	t *testing.T,
	instanceID string,
	cfg config.Config,
	db *gorm.DB,
	rdb *redis.Client,
	log *slog.Logger,
) *testGatewayInstance {
	t.Helper()
	cfg.InstanceID = instanceID
	redisCfg := cfg.Redis.WithDefaults()
	kafkaCfg := cfg.Kafka.WithDefaults()
	wmTTL := entitlement.WatermarkTTL(redisCfg.EntitlementL2TTL, redisCfg.NegativeKeyTTL, redisCfg.PGFallbackTimeout)
	m := metrics.New()

	keyCache := identity.NewAPIKeyCache(db, rdb, identity.KeyCacheConfig{
		L1TTL:                 redisCfg.EntitlementL1TTL,
		NegativeKeyTTL:        redisCfg.NegativeKeyTTL,
		NegativeKeyMaxEntries: redisCfg.NegativeKeyMaxEntries,
		PGFallbackTimeout:     redisCfg.PGFallbackTimeout,
		WatermarkTTL:          wmTTL,
	}, m)
	entCache := entitlement.NewCache(db, rdb, entitlement.CacheConfig{
		L1TTL:             redisCfg.EntitlementL1TTL,
		L1Size:            redisCfg.EntitlementL1Size,
		L2TTL:             redisCfg.EntitlementL2TTL,
		PGFallbackTimeout: redisCfg.PGFallbackTimeout,
		WatermarkTTL:      wmTTL,
	}, m)

	sub, err := entitlement.NewSubscriber(rdb, entCache, keyCache, m, entitlement.SubscriberConfig{
		Brokers:      kafkaCfg.Brokers,
		Topic:        kafkaCfg.EntitlementTopic,
		ClientID:     kafkaCfg.ClientID,
		InstanceID:   instanceID,
		WatermarkTTL: wmTTL,
		RedisTimeout: redisCfg.PGFallbackTimeout,
	}, log)
	if err != nil {
		t.Fatalf("new subscriber %s: %v", instanceID, err)
	}

	router := New(log, nil)
	RegisterRoutesWithOptions(router, cfg, db, nil, ledger.New(db), log, Options{
		Redis:            rdb,
		Metrics:          m,
		APIKeyCache:      keyCache,
		EntitlementCache: entCache,
	})
	return &testGatewayInstance{
		id:       instanceID,
		router:   router,
		entCache: entCache,
		keyCache: keyCache,
		sub:      sub,
	}
}

func (g *testGatewayInstance) do(method, path, token, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	rec := httptest.NewRecorder()
	g.router.ServeHTTP(rec, req)
	return rec
}

func TestDualInstanceEntitlementBroadcastUnderOneSecond(t *testing.T) {
	const adminToken = "dual-inst-admin-secret"
	const serviceToken = "dual-inst-kb-secret"

	_, priv := mustTestEd25519(t)
	db := pgtest.Open(t)
	rdb, redisURL := redistest.Start(t)
	brokers := kafkatest.Start(t)
	kafkatest.EnsureTopics(t, brokers, map[string]int32{
		"entitlement.v1": 2,
		"usage.v1":       1,
	})
	ctx := t.Context()

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"choices":[{"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":2,"completion_tokens":2,"total_tokens":4}}`)
	}))
	t.Cleanup(upstream.Close)

	cfg := config.Config{
		Redis: config.RedisConfig{
			URL:               redisURL,
			EntitlementL1TTL:  30 * time.Second,
			EntitlementL2TTL:  10 * time.Minute,
			NegativeKeyTTL:    60 * time.Second,
			PGFallbackTimeout: 15 * time.Second,
		}.WithDefaults(),
		Kafka: config.KafkaConfig{
			Brokers:          brokers,
			EntitlementTopic: "entitlement.v1",
			ClientID:         "gw-dual-test",
		}.WithDefaults(),
		Upstreams: []config.Upstream{
			{ID: "up-chat", Protocol: protocol.ProtocolChat, BaseURL: upstream.URL + "/v1", MaxConcurrency: 10},
		},
		Capabilities: []config.Capability{
			{Name: "chat-default", Kind: config.CapabilityChat, Candidates: []config.Candidate{{Upstream: "up-chat", Model: "m"}}},
			{Name: "free-chat", Kind: config.CapabilityChat, Candidates: []config.Candidate{{Upstream: "up-chat", Model: "m"}}},
		},
	}
	cfg.Auth.AdminToken = adminToken
	cfg.Auth.KBServiceToken = serviceToken
	cfg.Auth.Delegation.KeyID = "k1"
	cfg.Auth.Delegation.PrivateKey = priv

	log := slog.New(slog.DiscardHandler)
	gwA := newTestGatewayInstance(t, "dual-gw-a", cfg, db, rdb, log)
	gwB := newTestGatewayInstance(t, "dual-gw-b", cfg, db, rdb, log)
	defer gwA.sub.Close()
	defer gwB.sub.Close()

	if gwA.sub.Group() != "capgate-dual-gw-a" || gwB.sub.Group() != "capgate-dual-gw-b" {
		t.Fatalf("unexpected consumer groups: A=%q B=%q", gwA.sub.Group(), gwB.sub.Group())
	}

	prod, err := outbox.NewProducer(cfg.Kafka)
	if err != nil {
		t.Fatal(err)
	}
	defer prod.Close()
	relay := outbox.NewRelay(db, prod, outbox.RelayConfig{
		Interval:       20 * time.Millisecond,
		BatchSize:      50,
		ProduceTimeout: 5 * time.Second,
	}, log)

	runCtx, runCancel := context.WithCancel(ctx)
	doneCh := make(chan struct{}, 3)
	go func() { relay.Run(runCtx); doneCh <- struct{}{} }()
	go func() { gwA.sub.Run(runCtx); doneCh <- struct{}{} }()
	go func() { gwB.sub.Run(runCtx); doneCh <- struct{}{} }()
	defer func() {
		runCancel()
		for range 3 {
			select {
			case <-doneCh:
			case <-time.After(10 * time.Second):
				t.Fatal("background goroutine did not exit cleanly")
			}
		}
	}()

	for _, gw := range []*testGatewayInstance{gwA, gwB} {
		select {
		case <-gw.sub.Ready():
		case <-time.After(15 * time.Second):
			t.Fatalf("timed out waiting for %s entitlement subscriber Ready", gw.id)
		}
	}
	// Let franz-go finish initial ListOffsets before issuing mutations.
	time.Sleep(150 * time.Millisecond)

	mustAdmin := func(gw *testGatewayInstance, method, path, body string, want int) *httptest.ResponseRecorder {
		t.Helper()
		rec := gw.do(method, path, adminToken, body)
		if rec.Code != want {
			t.Fatalf("%s %s %s: status=%d want=%d body=%s", gw.id, method, path, rec.Code, want, rec.Body.String())
		}
		return rec
	}

	// Provision project, plan, consumers, and keys.
	mustAdmin(gwA, "POST", "/admin/projects", `{"id":"acme","name":"Acme"}`, 201)
	mustAdmin(gwA, "POST", "/admin/plans", `{"id":"plan-dual","project_id":"acme","name":"Dual","capabilities":{"chat-default":{},"free-chat":{}},"max_concurrency":4,"enforce_balance":false}`, 201)
	mustAdmin(gwA, "POST", "/admin/consumers", `{"id":"alice","name":"Alice","project_id":"acme","plan_id":"plan-dual","kind":"end_user"}`, 201)
	mustAdmin(gwA, "POST", "/admin/consumers", `{"id":"bob","name":"Bob","project_id":"acme","plan_id":"plan-dual","kind":"end_user"}`, 201)
	mustAdmin(gwA, "POST", "/admin/consumers", `{"id":"carol","name":"Carol","project_id":"acme","plan_id":"plan-dual","kind":"end_user"}`, 201)

	type issuedKey struct {
		ID  string `json:"id"`
		Key string `json:"key"`
	}
	aliceKey := decodeTenantResponse[issuedKey](t, mustAdmin(gwA, "POST", "/admin/consumers/alice/keys", "", 201))
	bobKey1 := decodeTenantResponse[issuedKey](t, mustAdmin(gwA, "POST", "/admin/consumers/bob/keys", "", 201))
	bobKey2 := decodeTenantResponse[issuedKey](t, mustAdmin(gwA, "POST", "/admin/consumers/bob/keys", "", 201))
	carolKey := decodeTenantResponse[issuedKey](t, mustAdmin(gwA, "POST", "/admin/consumers/carol/keys", "", 201))

	// --- 1. Dual-instance consumer disable: both gw-a and gw-b warm L1, disable -> both 401 in <1s ---
	for _, gw := range []*testGatewayInstance{gwA, gwB} {
		if rec := gw.do("GET", "/v1/models", aliceKey.Key, ""); rec.Code != 200 {
			t.Fatalf("%s warm-up alice /v1/models: status=%d body=%s", gw.id, rec.Code, rec.Body.String())
		}
		if !gw.keyCache.HasL1Entry(aliceKey.Key) {
			t.Fatalf("%s did not warm alice key L1 cache", gw.id)
		}
		if _, ok := gw.entCache.L1Expiry("alice"); !ok {
			t.Fatalf("%s did not warm alice entitlement L1 cache", gw.id)
		}
	}

	disableStart := time.Now()
	mustAdmin(gwA, "POST", "/admin/consumers/alice/disable", "", 204)

	var disableElapsed time.Duration
	for {
		codeA := gwA.do("GET", "/v1/models", aliceKey.Key, "").Code
		codeB := gwB.do("GET", "/v1/models", aliceKey.Key, "").Code
		if codeA == http.StatusUnauthorized && codeB == http.StatusUnauthorized {
			disableElapsed = time.Since(disableStart)
			break
		}
		if time.Since(disableStart) > 3*time.Second {
			t.Fatalf("timed out waiting for dual-instance disable revocation: gw-a=%d gw-b=%d", codeA, codeB)
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Logf("dual-instance consumer disable propagation elapsed=%v", disableElapsed)
	if disableElapsed >= time.Second {
		t.Fatalf("consumer disable took %v across gw-a/gw-b, want < 1s", disableElapsed)
	}

	// --- 2. Dual-instance key revocation: both gw-a and gw-b warm bobKey1 & bobKey2, revoke bobKey1 -> <1s 401 while bobKey2 stays 200 ---
	for _, gw := range []*testGatewayInstance{gwA, gwB} {
		if rec := gw.do("GET", "/v1/models", bobKey1.Key, ""); rec.Code != 200 {
			t.Fatalf("%s warm-up bobKey1: status=%d", gw.id, rec.Code)
		}
		if rec := gw.do("GET", "/v1/models", bobKey2.Key, ""); rec.Code != 200 {
			t.Fatalf("%s warm-up bobKey2: status=%d", gw.id, rec.Code)
		}
	}

	revokeStart := time.Now()
	mustAdmin(gwB, "DELETE", "/admin/keys/"+bobKey1.ID, "", 204)

	var revokeElapsed time.Duration
	for {
		codeA := gwA.do("GET", "/v1/models", bobKey1.Key, "").Code
		codeB := gwB.do("GET", "/v1/models", bobKey1.Key, "").Code
		if codeA == http.StatusUnauthorized && codeB == http.StatusUnauthorized {
			revokeElapsed = time.Since(revokeStart)
			break
		}
		if time.Since(revokeStart) > 3*time.Second {
			t.Fatalf("timed out waiting for dual-instance key revoke: gw-a=%d gw-b=%d", codeA, codeB)
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Logf("dual-instance key revoke propagation elapsed=%v", revokeElapsed)
	if revokeElapsed >= time.Second {
		t.Fatalf("key revoke took %v across gw-a/gw-b, want < 1s", revokeElapsed)
	}
	for _, gw := range []*testGatewayInstance{gwA, gwB} {
		if rec := gw.do("GET", "/v1/models", bobKey2.Key, ""); rec.Code != 200 {
			t.Fatalf("%s bobKey2 should remain active after bobKey1 revoked: status=%d body=%s", gw.id, rec.Code, rec.Body.String())
		}
	}

	// --- 3. Dual-instance plan update: remove chat-default -> both gw-a and gw-b return 403 in <1s while free-chat stays 200 ---
	chatBody := `{"model":"chat-default","messages":[{"role":"user","content":"hi"}]}`
	freeBody := `{"model":"free-chat","messages":[{"role":"user","content":"hi"}]}`
	for _, gw := range []*testGatewayInstance{gwA, gwB} {
		if rec := gw.do("POST", "/v1/chat/completions", bobKey2.Key, chatBody); rec.Code != 200 {
			t.Fatalf("%s warm-up chat-default: status=%d body=%s", gw.id, rec.Code, rec.Body.String())
		}
	}

	planStart := time.Now()
	mustAdmin(gwA, "PUT", "/admin/plans/plan-dual", `{"name":"Dual Restricted","capabilities":{"free-chat":{}},"max_concurrency":4,"enforce_balance":false}`, 204)

	var planElapsed time.Duration
	for {
		codeA := gwA.do("POST", "/v1/chat/completions", bobKey2.Key, chatBody).Code
		codeB := gwB.do("POST", "/v1/chat/completions", bobKey2.Key, chatBody).Code
		if codeA == http.StatusForbidden && codeB == http.StatusForbidden {
			planElapsed = time.Since(planStart)
			break
		}
		if time.Since(planStart) > 3*time.Second {
			t.Fatalf("timed out waiting for dual-instance plan update: gw-a=%d gw-b=%d", codeA, codeB)
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Logf("dual-instance plan update propagation elapsed=%v", planElapsed)
	if planElapsed >= time.Second {
		t.Fatalf("plan update took %v across gw-a/gw-b, want < 1s", planElapsed)
	}
	for _, gw := range []*testGatewayInstance{gwA, gwB} {
		if rec := gw.do("POST", "/v1/chat/completions", bobKey2.Key, freeBody); rec.Code != 200 {
			t.Fatalf("%s free-chat should remain allowed: status=%d body=%s", gw.id, rec.Code, rec.Body.String())
		}
	}

	// --- 4. AddGrant & DeleteGrant emit monotonic entitlement.v1 outbox events ---
	grantResp := mustAdmin(gwA, "POST", "/admin/consumers/bob/grants", `{"mode":"read","prefix":"docs/"}`, 201)
	var grantID struct {
		ID int64 `json:"id"`
	}
	if err := json.Unmarshal(grantResp.Body.Bytes(), &grantID); err != nil || grantID.ID <= 0 {
		t.Fatalf("decode grant id: %v (%s)", err, grantResp.Body.String())
	}
	mustAdmin(gwB, "DELETE", "/admin/grants/"+jsonInt(grantID.ID), "", 204)

	var grantEvents []string
	if err := db.Raw(`
		SELECT payload->>'action'
		FROM capgate.outbox
		WHERE topic = 'entitlement.v1' AND key = 'bob' AND payload->>'action' IN ('grant_added', 'grant_deleted')
		ORDER BY id ASC`).Scan(&grantEvents).Error; err != nil {
		t.Fatal(err)
	}
	if len(grantEvents) != 2 || grantEvents[0] != "grant_added" || grantEvents[1] != "grant_deleted" {
		t.Fatalf("expected grant_added and grant_deleted outbox rows, got %v", grantEvents)
	}

	// --- 5. End-to-end HTTP anti-resurrection check on gw-a vs disable on gw-b ---
	carolDigest := sha256.Sum256([]byte(carolKey.Key))
	carolHex := hex.EncodeToString(carolDigest[:])

	carolSuspended := make(chan int64, 1)
	releaseCarol := make(chan struct{})
	gwA.keyCache.WithBeforeWriteBackHook(func(hCtx context.Context, epoch int64) {
		select {
		case carolSuspended <- epoch:
		default:
		}
		select {
		case <-releaseCarol:
		case <-hCtx.Done():
		}
	})

	inFlightDone := make(chan int, 1)
	go func() {
		inFlightDone <- gwA.do("GET", "/v1/models", carolKey.Key, "").Code
	}()

	var staleEpoch int64
	select {
	case staleEpoch = <-carolSuspended:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for carol PG key lookup to suspend")
	}

	// Admin disables carol on gw-b while gw-a holds the suspended old-epoch PG read.
	mustAdmin(gwB, "POST", "/admin/consumers/carol/disable", "", 204)

	wmDeadline := time.Now().Add(5 * time.Second)
	for {
		wmVal, err := rdb.Get(ctx, identity.ConsumerWatermarkKey("carol")).Int64()
		if err == nil && wmVal > staleEpoch {
			break
		}
		if time.Now().After(wmDeadline) {
			t.Fatalf("timed out waiting for carol watermark > %d (got %d, err=%v)", staleEpoch, wmVal, err)
		}
		time.Sleep(15 * time.Millisecond)
	}

	close(releaseCarol)
	if code := <-inFlightDone; code != http.StatusUnauthorized {
		t.Fatalf("suspended carol request must fail closed after bounded recheck, got %d", code)
	}
	gwA.keyCache.WithBeforeWriteBackHook(nil)

	if gwA.keyCache.StaleWriteRejections() < 1 {
		t.Fatalf("expected gw-a keyCache to reject stale write-back, count=%d", gwA.keyCache.StaleWriteRejections())
	}
	if val, err := rdb.Get(ctx, identity.KeyCacheKey(carolHex)).Result(); err != nil || val != "none" {
		t.Fatalf("expected disabled carol negative marker none (not stale v7), got %q err=%v", val, err)
	}
	if p, ok := gwA.keyCache.ResolveKey(ctx, carolKey.Key); ok {
		t.Fatalf("carol stale key resurrected in gw-a: %+v", p)
	}
	// Immediate follow-up requests on both gw-a and gw-b MUST return 401.
	for _, gw := range []*testGatewayInstance{gwA, gwB} {
		if code := gw.do("GET", "/v1/models", carolKey.Key, "").Code; code != http.StatusUnauthorized {
			t.Fatalf("%s expected 401 for disabled carol immediately after anti-resurrection, got %d", gw.id, code)
		}
	}
}

func TestStaticMembershipImmediateReconnectAfterDisconnect(t *testing.T) {
	const adminToken = "static-reconnect-admin-secret"
	const serviceToken = "static-reconnect-kb-secret"

	_, priv := mustTestEd25519(t)
	db := pgtest.Open(t)
	rdb, redisURL := redistest.Start(t)
	brokers := kafkatest.Start(t)
	kafkatest.EnsureTopics(t, brokers, map[string]int32{
		"entitlement.v1": 2,
		"usage.v1":       1,
	})
	ctx := t.Context()

	cfg := config.Config{
		Redis: config.RedisConfig{
			URL:               redisURL,
			EntitlementL1TTL:  30 * time.Second,
			EntitlementL2TTL:  10 * time.Minute,
			NegativeKeyTTL:    60 * time.Second,
			PGFallbackTimeout: 15 * time.Second,
		}.WithDefaults(),
		Kafka: config.KafkaConfig{
			Brokers:          brokers,
			EntitlementTopic: "entitlement.v1",
			ClientID:         "gw-static-test",
		}.WithDefaults(),
	}
	cfg.Auth.AdminToken = adminToken
	cfg.Auth.KBServiceToken = serviceToken
	cfg.Auth.Delegation.KeyID = "k1"
	cfg.Auth.Delegation.PrivateKey = priv

	log := slog.New(slog.DiscardHandler)
	gwA := newTestGatewayInstance(t, "static-gw-a", cfg, db, rdb, log)
	gwB1 := newTestGatewayInstance(t, "static-gw-b", cfg, db, rdb, log)
	defer gwA.sub.Close()

	prod, err := outbox.NewProducer(cfg.Kafka)
	if err != nil {
		t.Fatal(err)
	}
	defer prod.Close()
	relay := outbox.NewRelay(db, prod, outbox.RelayConfig{
		Interval:       20 * time.Millisecond,
		BatchSize:      50,
		ProduceTimeout: 5 * time.Second,
	}, log)

	baseCtx, baseCancel := context.WithCancel(ctx)
	baseDone := make(chan struct{}, 2)
	go func() { relay.Run(baseCtx); baseDone <- struct{}{} }()
	go func() { gwA.sub.Run(baseCtx); baseDone <- struct{}{} }()
	defer func() {
		baseCancel()
		for range 2 {
			select {
			case <-baseDone:
			case <-time.After(10 * time.Second):
				t.Fatal("base goroutine did not exit cleanly")
			}
		}
	}()

	b1Ctx, b1Cancel := context.WithCancel(ctx)
	b1Done := make(chan struct{}, 1)
	go func() { gwB1.sub.Run(b1Ctx); b1Done <- struct{}{} }()

	for _, gw := range []*testGatewayInstance{gwA, gwB1} {
		select {
		case <-gw.sub.Ready():
		case <-time.After(15 * time.Second):
			t.Fatalf("timed out waiting for %s Ready", gw.id)
		}
	}

	mustAdmin := func(gw *testGatewayInstance, method, path, body string, want int) *httptest.ResponseRecorder {
		t.Helper()
		rec := gw.do(method, path, adminToken, body)
		if rec.Code != want {
			t.Fatalf("%s %s %s: status=%d want=%d body=%s", gw.id, method, path, rec.Code, want, rec.Body.String())
		}
		return rec
	}

	mustAdmin(gwA, "POST", "/admin/projects", `{"id":"acme","name":"Acme"}`, 201)
	mustAdmin(gwA, "POST", "/admin/plans", `{"id":"plan-static","project_id":"acme","name":"Static","capabilities":{},"max_concurrency":4,"enforce_balance":false}`, 201)
	mustAdmin(gwA, "POST", "/admin/consumers", `{"id":"dave","name":"Dave","project_id":"acme","plan_id":"plan-static","kind":"end_user"}`, 201)
	type issuedKey struct {
		ID  string `json:"id"`
		Key string `json:"key"`
	}
	daveKey := decodeTenantResponse[issuedKey](t, mustAdmin(gwA, "POST", "/admin/consumers/dave/keys", "", 201))

	if rec := gwB1.do("GET", "/v1/models", daveKey.Key, ""); rec.Code != http.StatusOK {
		t.Fatalf("gw-b1 warm-up dave: status=%d body=%s", rec.Code, rec.Body.String())
	}

	// Simulate abrupt disconnect of gw-b: static membership does not send LeaveGroup on Close.
	b1Cancel()
	<-b1Done
	gwB1.sub.Close()

	// Disable dave while gw-b is offline.
	mustAdmin(gwA, "POST", "/admin/consumers/dave/disable", "", 204)

	// Reconnect immediately with the exact same instanceID ("gw-b").
	reconnectStart := time.Now()
	gwB2 := newTestGatewayInstance(t, "static-gw-b", cfg, db, rdb, log)
	defer gwB2.sub.Close()
	b2Ctx, b2Cancel := context.WithCancel(ctx)
	b2Done := make(chan struct{}, 1)
	go func() { gwB2.sub.Run(b2Ctx); b2Done <- struct{}{} }()
	defer func() {
		b2Cancel()
		select {
		case <-b2Done:
		case <-time.After(10 * time.Second):
			t.Fatal("gw-b2 did not exit cleanly")
		}
	}()

	select {
	case <-gwB2.sub.Ready():
	case <-time.After(10 * time.Second):
		t.Fatal("gw-b2 timed out waiting for static-membership Ready")
	}
	if readyElapsed := time.Since(reconnectStart); readyElapsed >= 10*time.Second {
		t.Fatalf("gw-b2 Ready took %v, expected fast static-membership rejoin", readyElapsed)
	}

	deadline := time.Now().Add(5 * time.Second)
	for {
		if code := gwB2.do("GET", "/v1/models", daveKey.Key, "").Code; code == http.StatusUnauthorized {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("gw-b2 did not enforce dave revocation after static-membership reconnect")
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func jsonInt(v int64) string {
	b, _ := json.Marshal(v)
	return string(b)
}
