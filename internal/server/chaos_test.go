package server

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tsukisic/capgate/internal/admin"
	"github.com/tsukisic/capgate/internal/admission"
	"github.com/tsukisic/capgate/internal/admission/redistest"
	"github.com/tsukisic/capgate/internal/call"
	"github.com/tsukisic/capgate/internal/config"
	"github.com/tsukisic/capgate/internal/identity"
	"github.com/tsukisic/capgate/internal/ledger"
	"github.com/tsukisic/capgate/internal/metrics"
	"github.com/tsukisic/capgate/internal/outbox"
	"github.com/tsukisic/capgate/internal/outbox/kafkatest"
	"github.com/tsukisic/capgate/internal/pg/pgtest"
	"github.com/tsukisic/capgate/internal/protocol"
	"github.com/tsukisic/capgate/internal/rollup"
	"github.com/tsukisic/capgate/internal/settle"
	"github.com/tsukisic/capgate/internal/wallet"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestAdminReconcileEndpoint(t *testing.T) {
	const adminToken = "reconcile-admin-token"
	const serviceToken = "reconcile-kb-token"

	_, priv := mustTestEd25519(t)
	db := pgtest.Open(t)
	ctx := t.Context()

	cfg := config.Config{}
	cfg.Auth.AdminToken = adminToken
	cfg.Auth.KBServiceToken = serviceToken
	cfg.Auth.Delegation.KeyID = "k1"
	cfg.Auth.Delegation.PrivateKey = priv

	log := slog.New(slog.DiscardHandler)
	accounting := ledger.New(db)
	router := New(log, nil)
	RegisterRoutesWithOptions(router, cfg, db, nil, accounting, log, Options{
		Metrics: metrics.New(),
	})

	doReq := func(method, path, body string, headers map[string]string, want int) *httptest.ResponseRecorder {
		t.Helper()
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+adminToken)
		for k, v := range headers {
			req.Header.Set(k, v)
		}
		return serveKB(t, router, req, want)
	}

	// Provision consumer with initial balance (top-up writes 1 durable wallet_sync outbox row).
	doReq("POST", "/admin/projects", `{"id":"acme","name":"Acme"}`, nil, 201)
	doReq("POST", "/admin/plans", `{"id":"p1","project_id":"acme","name":"P1","capabilities":{},"max_concurrency":4,"enforce_balance":true}`, nil, 201)
	doReq("POST", "/admin/consumers", `{"id":"alice","name":"Alice","project_id":"acme","plan_id":"p1","kind":"end_user"}`, nil, 201)
	doReq("POST", "/admin/consumers/alice/topup", `{"amount":2000}`, map[string]string{"Idempotency-Key": "init-alice"}, 201)

	// Any query parameters including ?repair=true must be rejected with 400.
	doReq("GET", "/admin/reconcile?repair=true", "", nil, 400)
	doReq("GET", "/admin/reconcile?repair=false", "", nil, 400)
	doReq("GET", "/admin/reconcile?unknown=1", "", nil, 400)

	// Top-up created 1 unpublished wallet_sync outbox row; marking it published yields clean baseline.
	preRep := decodeTenantResponse[admin.ReconcileReport](t, doReq("GET", "/admin/reconcile", "", nil, 200))
	if preRep.Clean || preRep.OutboxBacklog != 1 || preRep.UnsettledTerminalRequests != 0 || len(preRep.WalletMismatches) != 0 {
		t.Fatalf("expected 1 wallet_sync outbox backlog right after topup, got %+v", preRep)
	}
	if err := db.Exec(`UPDATE capgate.outbox SET published_at = now() WHERE published_at IS NULL`).Error; err != nil {
		t.Fatal(err)
	}
	rep := decodeTenantResponse[admin.ReconcileReport](t, doReq("GET", "/admin/reconcile", "", nil, 200))
	if !rep.Clean || len(rep.WalletMismatches) != 0 || rep.UnsettledTerminalRequests != 0 || rep.OutboxBacklog != 0 {
		t.Fatalf("unexpected clean reconcile report: %+v", rep)
	}

	// Seed an unsettled terminal request + unpublished outbox row and verify read-only report detects both.
	now := time.Now().UTC()
	if err := db.Exec(`INSERT INTO capgate.requests (id, project_id, consumer_id, caller_id, kind, capability, status, cost, started_at, finished_at)
	                   VALUES ('req-unsettled', 'acme', 'alice', 'alice', 'chat', 'chat-default', 'ok', 400, ?, ?)`, now, now).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Exec(`INSERT INTO capgate.outbox (topic, key, payload) VALUES ('usage.v1', 'alice', '{"event_id":"e1"}'::jsonb)`).Error; err != nil {
		t.Fatal(err)
	}
	dirty := decodeTenantResponse[admin.ReconcileReport](t, doReq("GET", "/admin/reconcile", "", nil, 200))
	if dirty.Clean || dirty.UnsettledTerminalRequests != 1 || dirty.OutboxBacklog != 1 || len(dirty.WalletMismatches) != 0 {
		t.Fatalf("unexpected dirty reconcile report: %+v", dirty)
	}

	// Settle via wallet.ChargeTx and mark outbox published -> clean again.
	if _, err := wallet.ChargeTx(db, "alice", "req-unsettled", 400); err != nil {
		t.Fatal(err)
	}
	if err := db.Exec(`UPDATE capgate.outbox SET published_at = now() WHERE published_at IS NULL`).Error; err != nil {
		t.Fatal(err)
	}
	_ = ctx
	cleanAgain := decodeTenantResponse[admin.ReconcileReport](t, doReq("GET", "/admin/reconcile", "", nil, 200))
	if !cleanAgain.Clean || cleanAgain.UnsettledTerminalRequests != 0 || cleanAgain.OutboxBacklog != 0 {
		t.Fatalf("expected clean reconcile report after settlement, got %+v", cleanAgain)
	}
}

func TestDeterministicChaosBreakpoints(t *testing.T) {
	const adminToken = "chaos-admin-token"
	const serviceToken = "chaos-kb-token"

	_, priv := mustTestEd25519(t)
	db := pgtest.Open(t)
	rdb, redisURL := redistest.Start(t)
	brokers := kafkatest.Start(t)
	kafkatest.EnsureTopics(t, brokers, map[string]int32{
		"usage.chaos.v1":  1,
		"usage.poison.v1": 1,
	})
	ctx := t.Context()

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"choices":[{"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":10,"completion_tokens":10,"total_tokens":20}}`)
	}))
	t.Cleanup(upstream.Close)

	cfg := config.Config{
		Redis: config.RedisConfig{URL: redisURL, LeaseTTL: 15 * time.Second, RenewInterval: 3 * time.Second}.WithDefaults(),
		Kafka: config.KafkaConfig{
			Brokers:        brokers,
			UsageTopic:     "usage.chaos.v1",
			ProduceTimeout: 5 * time.Second,
			ClientID:       "gw-chaos",
		}.WithDefaults(),
		Upstreams: []config.Upstream{
			{ID: "up-chat", Protocol: protocol.ProtocolChat, BaseURL: upstream.URL + "/v1", MaxConcurrency: 10},
		},
		Capabilities: []config.Capability{
			{
				Name: "priced-chat", Kind: config.CapabilityChat,
				Candidates: []config.Candidate{{Upstream: "up-chat", Model: "m"}},
				Price:      &config.PriceConfig{Currency: "CNY", PerCall: new(int64(250))},
			},
		},
	}
	cfg.Auth.AdminToken = adminToken
	cfg.Auth.KBServiceToken = serviceToken
	cfg.Auth.Delegation.KeyID = "k1"
	cfg.Auth.Delegation.PrivateKey = priv

	log := slog.New(slog.DiscardHandler)
	accounting := ledger.New(db)
	router := New(log, nil)
	RegisterRoutesWithOptions(router, cfg, db, nil, accounting, log, Options{
		Redis:   rdb,
		Metrics: metrics.New(),
	})

	doReq := func(method, path, token string, headers map[string]string, body string, want int) *httptest.ResponseRecorder {
		t.Helper()
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		for k, v := range headers {
			req.Header.Set(k, v)
		}
		return serveKB(t, router, req, want)
	}

	doReq("POST", "/admin/projects", adminToken, nil, `{"id":"acme","name":"Acme"}`, 201)
	doReq("POST", "/admin/plans", adminToken, nil, `{"id":"plan-chaos","project_id":"acme","name":"Chaos","capabilities":{"priced-chat":{}},"max_concurrency":4,"enforce_balance":true}`, 201)
	doReq("POST", "/admin/consumers", adminToken, nil, `{"id":"alice","name":"Alice","project_id":"acme","plan_id":"plan-chaos","kind":"end_user"}`, 201)
	aliceKey := decodeTenantResponse[struct{ Key string }](t, doReq("POST", "/admin/consumers/alice/keys", adminToken, nil, "", 201)).Key
	doReq("POST", "/admin/consumers/alice/topup", adminToken, map[string]string{"Idempotency-Key": "init-alice"}, `{"amount":5000}`, 201)
	// Mark fixture top-up's wallet_sync outbox row published so BP1/BP2 assert deterministic offsets starting at 0.
	if err := db.Exec(`UPDATE capgate.outbox SET published_at = now() WHERE published_at IS NULL`).Error; err != nil {
		t.Fatal(err)
	}

	adm := admission.New(rdb, db, cfg.Redis, metrics.New(), log)
	pAlice := identity.Principal{ProjectID: "acme", ConsumerID: "alice", CallerID: "alice"}

	prod, err := outbox.NewProducer(cfg.Kafka)
	if err != nil {
		t.Fatal(err)
	}
	defer prod.Close()
	relay := outbox.NewRelay(db, prod, outbox.RelayConfig{Interval: 20 * time.Millisecond, BatchSize: 50, ProduceTimeout: 5 * time.Second}, log)

	// === Breakpoint #1: Crash after Redis admission succeeds, before PromoteToRunning / upstream ===
	bp1RID := "req-bp1-crash"
	oldStart := time.Now().Add(-10 * time.Minute)
	if err := accounting.StartAdmitting(ctx, call.Call{
		ID: bp1RID, Protocol: protocol.ProtocolChat, Capability: "priced-chat", ReservedAmount: 250, StartedAt: oldStart,
	}, pAlice, "chaos", "trace-bp1"); err != nil {
		t.Fatal(err)
	}
	admitRes, lease, err := adm.Admit(ctx, admission.Request{
		RequestID: bp1RID, ConsumerID: "alice", SlotKey: "alice", SlotLimit: 4,
		ReserveAmount: 250, EnforceBalance: true,
	})
	if err != nil || !admitRes.Allowed {
		t.Fatalf("BP1 admit failed: res=%+v err=%v", admitRes, err)
	}
	// Simulate crash before PromoteToRunning: stop lease renewal and do not call PromoteToRunning.
	lease.Release()

	// Worker sweeps overdue admitting row under advisory lock -> status=abandoned, cost=0, writes release outbox event + clears p:<rid>.
	sweepRes, err := accounting.SweepWithAdvisoryLock(ctx, time.Now().Add(-time.Minute), time.Now().Add(-time.Minute))
	if err != nil || sweepRes.Skipped || sweepRes.AdmittingAbandoned != 1 {
		t.Fatalf("BP1 sweep failed: res=%+v err=%v", sweepRes, err)
	}
	if published, err := relay.RelayOnce(ctx); err != nil || published != 1 {
		t.Fatalf("BP1 release relay failed: published=%d err=%v", published, err)
	}
	var bp1Row struct {
		Status string
		Cost   *int64
	}
	if err := db.Raw(`SELECT status, cost FROM capgate.requests WHERE id = ?`, bp1RID).Scan(&bp1Row).Error; err != nil {
		t.Fatal(err)
	}
	if bp1Row.Status != string(call.RequestAbandoned) || bp1Row.Cost == nil || *bp1Row.Cost != 0 {
		t.Fatalf("BP1 request row unexpected: %+v", bp1Row)
	}
	snap, err := wallet.Balance(ctx, db, "alice")
	if err != nil || snap.Balance != 5000 {
		t.Fatalf("BP1 balance must remain 5000, got %+v err=%v", snap, err)
	}
	walMap, _ := rdb.HGetAll(ctx, admission.WalletKey("alice")).Result()
	if walMap["pending"] != "0" || walMap["p:"+bp1RID] != "" {
		t.Fatalf("BP1 redis pending not cleared: %+v", walMap)
	}
	repBP1 := decodeTenantResponse[admin.ReconcileReport](t, doReq("GET", "/admin/reconcile", adminToken, nil, "", 200))
	if !repBP1.Clean {
		t.Fatalf("BP1 reconcile not clean: %+v", repBP1)
	}

	// === Breakpoint #2: Crash after PG charge commits, before Redis settle.lua repair ===
	respBP2 := doReq("POST", "/v1/chat/completions", aliceKey, nil, `{"model":"priced-chat","messages":[{"role":"user","content":"bp2"}]}`, 200)
	bp2RID := respBP2.Header().Get("X-Request-Id")

	if published, err := relay.RelayOnce(ctx); err != nil || published != 1 {
		t.Fatalf("BP2 relay failed: published=%d err=%v", published, err)
	}

	bp2Crash := errors.New("simulated crash after PG commit before Redis repair")
	var failBP2 atomic.Bool
	failBP2.Store(true)
	const bp2Group = "capgate-settler-bp2"
	settlerBP2, err := settle.New(db, adm, settle.Config{
		Kafka:        cfg.Kafka,
		Group:        bp2Group,
		BatchSize:    50,
		RetryBackoff: 20 * time.Millisecond,
		Hooks: settle.Hooks{
			AfterPGCommitBeforeRedis: func(_ context.Context, _ []outbox.UsageEvent) error {
				if failBP2.Swap(false) {
					return bp2Crash
				}
				return nil
			},
		},
	}, log)
	if err != nil {
		t.Fatal(err)
	}
	defer settlerBP2.Close()

	pollCtx, pollCancel := context.WithTimeout(ctx, 10*time.Second)
	for {
		_, err = settlerBP2.PollOnce(pollCtx)
		if errors.Is(err, bp2Crash) {
			break
		}
		if pollCtx.Err() != nil {
			pollCancel()
			t.Fatalf("timed out waiting for BP2 hook, last err=%v", err)
		}
	}
	pollCancel()

	// Verify BP2 mid-crash state: PG debited to 4750, offset NOT past BP2 (offset 0 was BP1 release, offset 1 is BP2),
	// Redis still has p:<bp2RID>.
	admCl, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		t.Fatal(err)
	}
	defer admCl.Close()
	kadmCl := kadm.NewClient(admCl)

	offs, err := kadmCl.FetchOffsets(ctx, bp2Group)
	if err != nil {
		t.Fatal(err)
	}
	if off, ok := offs.Lookup("usage.chaos.v1", 0); ok && off.At > 1 {
		t.Fatalf("BP2 offset must not commit past offset 1 before Redis repair: %+v", off)
	}
	snap, err = wallet.Balance(ctx, db, "alice")
	if err != nil || snap.Balance != 4750 {
		t.Fatalf("BP2 PG wallet should already be debited to 4750, got %+v err=%v", snap, err)
	}
	walMap, _ = rdb.HGetAll(ctx, admission.WalletKey("alice")).Result()
	if walMap["p:"+bp2RID] == "" || walMap["balance"] != "5000" {
		t.Fatalf("BP2 expected stale Redis before recovery, got %+v", walMap)
	}

	// Retry/replay settles Redis via settle.lua without duplicating wallet_entries, and advances offset to 2.
	retryCtx, retryCancel := context.WithTimeout(ctx, 5*time.Second)
	_, retryErr := settlerBP2.PollOnce(retryCtx)
	retryCancel()
	if retryErr != nil && !errors.Is(retryErr, context.DeadlineExceeded) {
		t.Fatalf("BP2 recovery PollOnce failed: %v", retryErr)
	}
	var bp2Entries int64
	if err := db.Raw(`SELECT count(*) FROM capgate.wallet_entries WHERE request_id = ?`, bp2RID).Scan(&bp2Entries).Error; err != nil || bp2Entries != 1 {
		t.Fatalf("BP2 wallet_entries count=%d (want 1), err=%v", bp2Entries, err)
	}
	if bal, sum, ok, err := wallet.VerifyInvariant(ctx, db, "alice"); err != nil || !ok || bal != 4750 || sum != 4750 {
		t.Fatalf("BP2 invariant broken: bal=%d sum=%d ok=%t err=%v", bal, sum, ok, err)
	}
	walMap, _ = rdb.HGetAll(ctx, admission.WalletKey("alice")).Result()
	if walMap["balance"] != "4750" || walMap["pending"] != "0" || walMap["p:"+bp2RID] != "" {
		t.Fatalf("BP2 redis not cleanly repaired after replay: %+v", walMap)
	}
	offs, _ = kadmCl.FetchOffsets(ctx, bp2Group)
	if off, ok := offs.Lookup("usage.chaos.v1", 0); !ok || off.At != 2 {
		t.Fatalf("BP2 offset after recovery=%+v (want At=2)", off)
	}

	// === Poison message skipped with metrics/log while subsequent valid charge settles idempotently ===
	const poisonGroup = "capgate-settler-poison-chaos"
	badRec := &kgo.Record{Topic: "usage.poison.v1", Key: []byte("bad"), Value: []byte("{corrupt-json")}
	goodPayload, _ := json.Marshal(outbox.UsageEvent{
		EventID:    "evt-poison-good",
		RequestID:  "req-poison-good",
		ConsumerID: "alice",
		Capability: "priced-chat",
		Kind:       "chat",
		Cost:       300,
		FinishedAt: time.Now().UTC(),
	})
	goodRec := &kgo.Record{Topic: "usage.poison.v1", Key: []byte("alice"), Value: goodPayload}
	if err := prod.ProduceSync(ctx, badRec, goodRec).FirstErr(); err != nil {
		t.Fatal(err)
	}

	mPoison := metrics.New()
	settlerPoison, err := settle.New(db, adm, settle.Config{
		Kafka: config.KafkaConfig{
			Brokers:        brokers,
			UsageTopic:     "usage.poison.v1",
			ProduceTimeout: 5 * time.Second,
			ClientID:       "gw-chaos-poison",
		},
		Group:        poisonGroup,
		BatchSize:    10,
		RetryBackoff: 20 * time.Millisecond,
		Metrics:      mPoison,
	}, log)
	if err != nil {
		t.Fatal(err)
	}
	defer settlerPoison.Close()

	poisonDeadline := time.Now().Add(10 * time.Second)
	for {
		pCtx, pCancel := context.WithTimeout(ctx, 500*time.Millisecond)
		_, _ = settlerPoison.PollOnce(pCtx)
		pCancel()
		offsP, err := kadmCl.FetchOffsets(ctx, poisonGroup)
		if err == nil {
			if off, ok := offsP.Lookup("usage.poison.v1", 0); ok && off.At == 2 {
				break
			}
		}
		if time.Now().After(poisonDeadline) {
			t.Fatal("timed out waiting for poison+good partition recovery")
		}
	}
	if bal, sum, ok, err := wallet.VerifyInvariant(ctx, db, "alice"); err != nil || !ok || bal != 4450 || sum != 4450 {
		t.Fatalf("final invariant failed: bal=%d sum=%d ok=%t err=%v", bal, sum, ok, err)
	}
	repFinal := decodeTenantResponse[admin.ReconcileReport](t, doReq("GET", "/admin/reconcile", adminToken, nil, "", 200))
	if !repFinal.Clean || len(repFinal.WalletMismatches) != 0 || repFinal.UnsettledTerminalRequests != 0 || repFinal.OutboxBacklog != 0 {
		t.Fatalf("final reconcile report unexpected: %+v", repFinal)
	}
}

func TestKafkaOutageRecoveryAndColdLoadOverdraftProtection(t *testing.T) {
	const adminToken = "outage-admin-token"
	const serviceToken = "outage-kb-token"

	_, priv := mustTestEd25519(t)
	db := pgtest.Open(t)
	rdb, redisURL := redistest.Start(t)
	broker := kafkatest.StartRestartable(t)
	kafkatest.EnsureTopics(t, broker.Brokers, map[string]int32{
		"usage.outage.v1": 2,
	})
	ctx := t.Context()

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"choices":[{"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":10,"completion_tokens":5,"total_tokens":15}}`)
	}))
	t.Cleanup(upstream.Close)

	cfg := config.Config{
		Redis: config.RedisConfig{URL: redisURL, LeaseTTL: 15 * time.Second, RenewInterval: 3 * time.Second}.WithDefaults(),
		Kafka: config.KafkaConfig{
			Brokers:        broker.Brokers,
			UsageTopic:     "usage.outage.v1",
			ProduceTimeout: 2 * time.Second,
			ClientID:       "gw-outage",
		}.WithDefaults(),
		Upstreams: []config.Upstream{
			{ID: "up-chat", Protocol: protocol.ProtocolChat, BaseURL: upstream.URL + "/v1", MaxConcurrency: 10},
		},
		Capabilities: []config.Capability{
			{
				Name: "fixed-chat", Kind: config.CapabilityChat,
				Candidates: []config.Candidate{{Upstream: "up-chat", Model: "m"}},
				Price:      &config.PriceConfig{Currency: "CNY", PerCall: new(int64(250))},
			},
		},
	}
	cfg.Auth.AdminToken = adminToken
	cfg.Auth.KBServiceToken = serviceToken
	cfg.Auth.Delegation.KeyID = "k1"
	cfg.Auth.Delegation.PrivateKey = priv

	log := slog.New(slog.DiscardHandler)
	accounting := ledger.New(db)
	router := New(log, nil)
	RegisterRoutesWithOptions(router, cfg, db, nil, accounting, log, Options{
		Redis:   rdb,
		Metrics: metrics.New(),
	})

	doReq := func(method, path, token string, headers map[string]string, body string, want int) *httptest.ResponseRecorder {
		t.Helper()
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		for k, v := range headers {
			req.Header.Set(k, v)
		}
		return serveKB(t, router, req, want)
	}

	// Provision consumer with exact budget for 4 calls (4 * 250 = 1000).
	doReq("POST", "/admin/projects", adminToken, nil, `{"id":"acme","name":"Acme"}`, 201)
	doReq("POST", "/admin/plans", adminToken, nil, `{"id":"plan-outage","project_id":"acme","name":"Outage","capabilities":{"fixed-chat":{}},"max_concurrency":4,"enforce_balance":true}`, 201)
	doReq("POST", "/admin/consumers", adminToken, nil, `{"id":"alice","name":"Alice","project_id":"acme","plan_id":"plan-outage","kind":"end_user"}`, 201)
	aliceKey := decodeTenantResponse[struct{ Key string }](t, doReq("POST", "/admin/consumers/alice/keys", adminToken, nil, "", 201)).Key
	doReq("POST", "/admin/consumers/alice/topup", adminToken, map[string]string{"Idempotency-Key": "init-alice"}, `{"amount":1000}`, 201)

	admitter := admission.New(rdb, db, cfg.Redis, metrics.New(), log)
	prod, err := outbox.NewProducer(cfg.Kafka)
	if err != nil {
		t.Fatal(err)
	}
	defer prod.Close()
	relay := outbox.NewRelay(db, prod, outbox.RelayConfig{Interval: 50 * time.Millisecond, BatchSize: 50, ProduceTimeout: 2 * time.Second}, log)
	settler, err := settle.New(db, admitter, settle.Config{Kafka: cfg.Kafka, Group: "capgate-settler-outage", BatchSize: 50, RetryBackoff: 100 * time.Millisecond}, log)
	if err != nil {
		t.Fatal(err)
	}
	defer settler.Close()
	aggregator, err := rollup.New(db, rollup.Config{Kafka: cfg.Kafka, Group: "capgate-rollup-outage", BatchSize: 50, RetryBackoff: 100 * time.Millisecond}, log)
	if err != nil {
		t.Fatal(err)
	}
	defer aggregator.Close()

	workerCtx, workerCancel := context.WithCancel(ctx)
	doneCh := make(chan struct{}, 3)
	go func() { relay.Run(workerCtx); doneCh <- struct{}{} }()
	go func() { settler.Run(workerCtx); doneCh <- struct{}{} }()
	go func() { aggregator.Run(workerCtx); doneCh <- struct{}{} }()
	t.Cleanup(func() {
		workerCancel()
		for range 3 {
			<-doneCh
		}
	})

	// 1. Warmup call #1 settles cleanly while Kafka is up (balance: 1000 -> 750).
	doReq("POST", "/v1/chat/completions", aliceKey, nil, `{"model":"fixed-chat","messages":[{"role":"user","content":"call1"}]}`, 200)
	waitClean := func(timeout time.Duration) admin.ReconcileReport {
		t.Helper()
		deadline := time.Now().Add(timeout)
		for {
			rep := decodeTenantResponse[admin.ReconcileReport](t, doReq("GET", "/admin/reconcile", adminToken, nil, "", 200))
			walMap, _ := rdb.HGetAll(ctx, admission.WalletKey("alice")).Result()
			if rep.Clean && walMap["pending"] == "0" {
				return rep
			}
			if time.Now().After(deadline) {
				t.Fatalf("timed out waiting for clean reconcile+redis: rep=%+v walMap=%+v", rep, walMap)
			}
			time.Sleep(100 * time.Millisecond)
		}
	}
	waitClean(20 * time.Second)
	snap, err := wallet.Balance(ctx, db, "alice")
	if err != nil || snap.Balance != 750 {
		t.Fatalf("warmup balance=%+v (want 750), err=%v", snap, err)
	}

	// 2. Stop Kafka broker!
	broker.StopBroker(t)

	// Calls #2 and #3 succeed while Kafka is down; outbox backlog grows to 2 and Redis pending reaches 500.
	doReq("POST", "/v1/chat/completions", aliceKey, nil, `{"model":"fixed-chat","messages":[{"role":"user","content":"call2"}]}`, 200)
	doReq("POST", "/v1/chat/completions", aliceKey, nil, `{"model":"fixed-chat","messages":[{"role":"user","content":"call3"}]}`, 200)

	outageRep := decodeTenantResponse[admin.ReconcileReport](t, doReq("GET", "/admin/reconcile", adminToken, nil, "", 200))
	if outageRep.Clean || outageRep.OutboxBacklog != 2 || outageRep.UnsettledTerminalRequests != 2 {
		t.Fatalf("unexpected report during Kafka outage: %+v", outageRep)
	}
	walMap, _ := rdb.HGetAll(ctx, admission.WalletKey("alice")).Result()
	if walMap["pending"] != "500" {
		t.Fatalf("expected Redis pending=500 during Kafka outage, got %+v", walMap)
	}

	// 3. Flush Redis DURING Kafka outage -> cold load MUST include unsettled terminal charges (500)
	//    from PG snapshot so call #4 (250) succeeds and call #5 is rejected with 402 insufficient_balance!
	if err := rdb.FlushDB(ctx).Err(); err != nil {
		t.Fatal(err)
	}
	doReq("POST", "/v1/chat/completions", aliceKey, nil, `{"model":"fixed-chat","messages":[{"role":"user","content":"call4"}]}`, 200)
	overdraftResp := doReq("POST", "/v1/chat/completions", aliceKey, nil, `{"model":"fixed-chat","messages":[{"role":"user","content":"call5"}]}`, 402)
	if !strings.Contains(overdraftResp.Body.String(), "insufficient_balance") {
		t.Fatalf("expected insufficient_balance on 5th call after cold load during outage, got %s", overdraftResp.Body.String())
	}

	// 4. Restart Kafka broker and wait for automatic outbox drain + settlement + Redis cleanup.
	broker.StartBroker(t)
	finalRep := waitClean(45 * time.Second)

	if finalRep.OutboxBacklog != 0 || finalRep.UnsettledTerminalRequests != 0 ||
		len(finalRep.WalletMismatches) != 0 || !finalRep.Clean {
		t.Fatalf("final reconcile report not clean: %+v", finalRep)
	}
	var chargeCount int64
	if err := db.Raw(`SELECT count(*) FROM capgate.wallet_entries WHERE consumer_id = 'alice' AND kind = 'charge'`).Scan(&chargeCount).Error; err != nil || chargeCount != 4 {
		t.Fatalf("charge entries=%d (want 4), err=%v", chargeCount, err)
	}
	if bal, sum, ok, err := wallet.VerifyInvariant(ctx, db, "alice"); err != nil || !ok || bal != 0 || sum != 0 {
		t.Fatalf("alice final invariant broken: bal=%d sum=%d ok=%t err=%v", bal, sum, ok, err)
	}
	walMap, _ = rdb.HGetAll(ctx, admission.WalletKey("alice")).Result()
	if walMap["balance"] != "0" || walMap["pending"] != "0" {
		t.Fatalf("final redis wallet unexpected: %+v", walMap)
	}
	for k := range walMap {
		if strings.HasPrefix(k, "p:") {
			t.Fatalf("lingering pending key %s in redis: %+v", k, walMap)
		}
	}
}
