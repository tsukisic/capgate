package server

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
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
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestAsyncSettlementEndToEndWithRelaySettlerRollupAndDLQReplay(t *testing.T) {
	const adminToken = "async-admin-secret"
	const serviceToken = "async-kb-service-secret"

	_, priv := mustTestEd25519(t)
	db := pgtest.Open(t)
	rdb, redisURL := redistest.Start(t)
	brokers := kafkatest.Start(t)
	kafkatest.EnsureTopics(t, brokers, map[string]int32{
		"usage.v1":     2,
		"usage.v1.dlq": 1,
	})
	ctx := t.Context()

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/v1/chat/completions":
			// 10 input + 5 output @ 1M/MTok each => cost = 15 micro-units.
			_, _ = io.WriteString(w, `{"choices":[{"message":{"role":"assistant","content":"hi"},"finish_reason":"stop"}],"usage":{"prompt_tokens":10,"completion_tokens":5,"total_tokens":15}}`)
		case "/v1/fail/chat/completions":
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = io.WriteString(w, `{"error":{"message":"upstream down"}}`)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(upstream.Close)

	cfg := config.Config{
		Redis: config.RedisConfig{
			URL:           redisURL,
			LeaseTTL:      15 * time.Second,
			RenewInterval: 3 * time.Second,
		}.WithDefaults(),
		Settlement: config.SettlementConfig{Mode: config.SettlementAsync},
		Kafka: config.KafkaConfig{
			Brokers:        brokers,
			UsageTopic:     "usage.v1",
			UsageDLQTopic:  "usage.v1.dlq",
			ProduceTimeout: 5 * time.Second,
			ClientID:       "gw-e2e",
		}.WithDefaults(),
		Worker: config.WorkerConfig{
			RelayInterval:   25 * time.Millisecond,
			RelayBatchSize:  50,
			SettleGroup:     "capgate-settler-e2e",
			RollupGroup:     "capgate-rollup-e2e",
			SettleBatchSize: 50,
		}.WithDefaults(),
		Upstreams: []config.Upstream{
			{ID: "up-chat", Protocol: protocol.ProtocolChat, BaseURL: upstream.URL + "/v1", MaxConcurrency: 10},
			{ID: "up-fail", Protocol: protocol.ProtocolChat, BaseURL: upstream.URL + "/v1/fail", MaxConcurrency: 10},
		},
		Capabilities: []config.Capability{
			{
				Name: "priced-chat", Kind: config.CapabilityChat,
				Candidates: []config.Candidate{{Upstream: "up-chat", Model: "m"}},
				Price: &config.PriceConfig{
					Currency:      "CNY",
					InputPerMTok:  new(int64(1_000_000)),
					OutputPerMTok: new(int64(1_000_000)),
				},
			},
			{
				Name: "free-chat", Kind: config.CapabilityChat,
				Candidates: []config.Candidate{{Upstream: "up-chat", Model: "m"}},
			},
			{
				Name: "failing-chat", Kind: config.CapabilityChat,
				Candidates: []config.Candidate{{Upstream: "up-fail", Model: "m"}},
				Price:      &config.PriceConfig{Currency: "CNY", PerCall: new(int64(500))},
			},
		},
	}
	cfg.Auth.Mode = config.AuthAPIKey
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

	// Provision tenant, plan, consumer, key, and top-up.
	doReq("POST", "/admin/projects", adminToken, nil, `{"id":"acme","name":"Acme"}`, 201)
	doReq("POST", "/admin/plans", adminToken, nil, `{"id":"plan-async","project_id":"acme","name":"Async","capabilities":{"priced-chat":{},"free-chat":{},"failing-chat":{}},"max_concurrency":4,"enforce_balance":true}`, 201)
	doReq("POST", "/admin/consumers", adminToken, nil, `{"id":"alice","name":"Alice","project_id":"acme","plan_id":"plan-async","kind":"end_user"}`, 201)
	aliceKey := decodeTenantResponse[struct{ Key string }](t, doReq("POST", "/admin/consumers/alice/keys", adminToken, nil, "", 201)).Key
	doReq("POST", "/admin/consumers/alice/topup", adminToken, map[string]string{"Idempotency-Key": "init-alice"}, `{"amount":20000}`, 201)

	// 1. Send priced call, free call, and failing call through /v1 BEFORE starting worker.
	pricedResp := doReq("POST", "/v1/chat/completions", aliceKey, nil, `{"model":"priced-chat","messages":[{"role":"user","content":"hello"}],"max_tokens":100}`, 200)
	pricedRID := pricedResp.Header().Get("X-Request-Id")
	doReq("POST", "/v1/chat/completions", aliceKey, nil, `{"model":"free-chat","messages":[{"role":"user","content":"hello"}],"max_tokens":100}`, 200)
	failResp := doReq("POST", "/v1/chat/completions", aliceKey, nil, `{"model":"failing-chat","messages":[{"role":"user","content":"hello"}]}`, 500)
	failRID := failResp.Header().Get("X-Request-Id")

	// Before worker runs:
	// - PG wallet must NOT be debited yet (still 20000, version 1).
	// - capgate.outbox has 2 unpublished rows (priced-chat + free-chat; failing-chat emitted none).
	// - Redis wal:{alice} holds p:<pricedRID>="finalized:15", pending="15", and p:<failRID> is already cleared!
	snap, err := wallet.Balance(ctx, db, "alice")
	if err != nil || snap.Balance != 20000 || snap.Version != 1 {
		t.Fatalf("wallet before async worker: %+v, err=%v", snap, err)
	}
	var outboxCount int64
	if err := db.Raw(`SELECT count(*) FROM capgate.outbox WHERE published_at IS NULL`).Scan(&outboxCount).Error; err != nil || outboxCount != 2 {
		t.Fatalf("unpublished outbox before worker=%d (want 2), err=%v", outboxCount, err)
	}
	walMap, err := rdb.HGetAll(ctx, admission.WalletKey("alice")).Result()
	if err != nil {
		t.Fatal(err)
	}
	if walMap["p:"+pricedRID] != "finalized:15" || walMap["pending"] != "15" {
		t.Fatalf("expected finalized:15 pending in redis before settler: %+v", walMap)
	}
	if _, leaked := walMap["p:"+failRID]; leaked {
		t.Fatalf("failing zero-cost request leaked pending entry: %+v", walMap)
	}

	// 2. Also test async Sweep: overdue running row emits outbox with cost=reserved_amount and keeps finalized pending,
	//    while overdue admitting row emits NO outbox and immediately releases pending.
	oldStart := time.Now().Add(-time.Hour)
	pAlice := identity.Principal{ProjectID: "acme", ConsumerID: "alice", CallerID: "alice"}
	admitter := admission.New(rdb, db, cfg.Redis, metrics.New(), log)

	if err := accounting.Start(ctx, call.Call{ID: "sweep-run-1", Protocol: protocol.ProtocolChat, Capability: "priced-chat", ReservedAmount: 400, StartedAt: oldStart}, pAlice, "c", "t"); err != nil {
		t.Fatal(err)
	}
	if err := rdb.HSet(ctx, admission.WalletKey("alice"), "p:sweep-run-1", "reserved:400", "pending", "415").Err(); err != nil {
		t.Fatal(err)
	}
	if err := accounting.StartAdmitting(ctx, call.Call{ID: "sweep-adm-1", Protocol: protocol.ProtocolChat, Capability: "priced-chat", ReservedAmount: 300, StartedAt: oldStart}, pAlice, "c", "t"); err != nil {
		t.Fatal(err)
	}
	if err := rdb.HSet(ctx, admission.WalletKey("alice"), "p:sweep-adm-1", "reserved:300", "pending", "715").Err(); err != nil {
		t.Fatal(err)
	}
	sweepRes, err := accounting.SweepWithCutoffs(ctx, time.Now().Add(-time.Minute), time.Now().Add(-time.Minute))
	if err != nil || sweepRes.AdmittingAbandoned != 1 || sweepRes.RunningAbandoned != 1 {
		t.Fatalf("async sweep: res=%+v err=%v", sweepRes, err)
	}
	walMap, _ = rdb.HGetAll(ctx, admission.WalletKey("alice")).Result()
	if walMap["p:sweep-run-1"] != "finalized:400" || walMap["pending"] != "415" {
		t.Fatalf("expected sweep-run-1 finalized:400 and sweep-adm-1 cleared: %+v", walMap)
	}
	if _, leaked := walMap["p:sweep-adm-1"]; leaked {
		t.Fatalf("sweep-adm-1 leaked pending: %+v", walMap)
	}

	// 3. Start Relay + Settler + Rollup against real PG + Redis + Kafka.
	workerCtx, workerCancel := context.WithCancel(ctx)
	defer workerCancel()

	prod, err := outbox.NewProducer(cfg.Kafka)
	if err != nil {
		t.Fatal(err)
	}
	defer prod.Close()

	relay := outbox.NewRelay(db, prod, outbox.RelayConfig{
		Interval:       cfg.Worker.RelayInterval,
		BatchSize:      cfg.Worker.RelayBatchSize,
		ProduceTimeout: cfg.Kafka.ProduceTimeout,
		Retention:      cfg.Worker.OutboxRetention,
	}, log)
	settler, err := settle.New(db, admitter, settle.Config{
		Kafka:        cfg.Kafka,
		Group:        cfg.Worker.SettleGroup,
		BatchSize:    cfg.Worker.SettleBatchSize,
		RetryBackoff: 50 * time.Millisecond,
	}, log)
	if err != nil {
		t.Fatal(err)
	}
	defer settler.Close()
	aggregator, err := rollup.New(db, rollup.Config{
		Kafka:        cfg.Kafka,
		Group:        cfg.Worker.RollupGroup,
		BatchSize:    cfg.Worker.SettleBatchSize,
		RetryBackoff: 50 * time.Millisecond,
	}, log)
	if err != nil {
		t.Fatal(err)
	}
	defer aggregator.Close()

	doneCh := make(chan struct{}, 3)
	go func() { relay.Run(workerCtx); doneCh <- struct{}{} }()
	go func() { settler.Run(workerCtx); doneCh <- struct{}{} }()
	go func() { aggregator.Run(workerCtx); doneCh <- struct{}{} }()

	// Wait until alice's wallet reaches 20000 - 15 - 400 = 19585, Redis pending == 0, and usage_daily populated.
	today := time.Now().UTC().Format("2006-01-02")
	deadline := time.Now().Add(20 * time.Second)
	for {
		snap, err = wallet.Balance(ctx, db, "alice")
		walMap, _ = rdb.HGetAll(ctx, admission.WalletKey("alice")).Result()
		usageResp := doReq("GET", "/admin/usage?consumer_id=alice&day="+today, adminToken, nil, "", 200)
		var usageList admin.UsageDailyList
		if err := json.Unmarshal(usageResp.Body.Bytes(), &usageList); err != nil {
			t.Fatal(err)
		}
		var unpublished int64
		_ = db.Raw(`SELECT count(*) FROM capgate.outbox WHERE published_at IS NULL`).Scan(&unpublished).Error

		if err == nil && snap.Balance == 19585 && walMap["balance"] == "19585" && walMap["pending"] == "0" &&
			unpublished == 0 && len(usageList.Items) == 2 {
			// Verify no p:* entries remain.
			for k := range walMap {
				if strings.HasPrefix(k, "p:") {
					t.Fatalf("unexpected lingering pending entry %s in redis: %+v", k, walMap)
				}
			}
			// Verify usage_daily numbers: priced-chat (2 calls: 1 ok + 1 swept, cost 415, tokens 10/5) and free-chat (1 call, cost 0, tokens 10/5).
			byCap := make(map[string]rollup.DailyUsage)
			for _, it := range usageList.Items {
				byCap[it.Capability] = it
			}
			if p := byCap["priced-chat"]; p.Calls != 2 || p.InputTokens != 10 || p.OutputTokens != 5 || p.Cost != 415 {
				t.Fatalf("unexpected priced-chat usage_daily: %+v", p)
			}
			if f := byCap["free-chat"]; f.Calls != 1 || f.InputTokens != 10 || f.OutputTokens != 5 || f.Cost != 0 {
				t.Fatalf("unexpected free-chat usage_daily: %+v", f)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for async settlement E2E: snap=%+v walMap=%+v usage=%s unpublished=%d",
				snap, walMap, usageResp.Body.String(), unpublished)
		}
		time.Sleep(50 * time.Millisecond)
	}

	if bal, sum, ok, err := wallet.VerifyInvariant(ctx, db, "alice"); err != nil || !ok || bal != 19585 || sum != 19585 {
		t.Fatalf("alice invariant failed: bal=%d sum=%d ok=%t err=%v", bal, sum, ok, err)
	}

	// Verify /admin/usage validation.
	doReq("GET", "/admin/usage?day=not-a-date", adminToken, nil, "", 400)
	doReq("GET", "/admin/usage?unknown=1", adminToken, nil, "", 400)

	// 4. End-to-end DLQ + POST /admin/dlq/:topic/messages/:id/replay + idempotent second replay.
	doReq("POST", "/admin/consumers", adminToken, nil, `{"id":"bob","name":"Bob","project_id":"acme","plan_id":"plan-async","kind":"end_user"}`, 201)
	// Temporarily delete bob's wallet so a valid usage event deterministically lands in DLQ.
	if err := db.Exec(`DELETE FROM capgate.wallets WHERE consumer_id = 'bob'`).Error; err != nil {
		t.Fatal(err)
	}
	bobPayload, _ := json.Marshal(outbox.UsageEvent{
		EventID:    "evt-bob-dlq-1",
		RequestID:  "req-bob-dlq-1",
		ConsumerID: "bob",
		Capability: "priced-chat",
		Kind:       "chat",
		Cost:       250,
		FinishedAt: time.Now().UTC(),
	})
	if err := prod.ProduceSync(ctx, &kgo.Record{Topic: "usage.v1", Key: []byte("bob"), Value: bobPayload}).FirstErr(); err != nil {
		t.Fatal(err)
	}

	var dlqID int64
	dlqDeadline := time.Now().Add(15 * time.Second)
	for {
		err := db.Raw(`SELECT id FROM capgate.dlq_messages WHERE dlq_topic = 'usage.v1.dlq' AND message_key = 'bob'`).Row().Scan(&dlqID)
		if err == nil && dlqID > 0 {
			break
		}
		if time.Now().After(dlqDeadline) {
			t.Fatalf("timed out waiting for bob DLQ row: err=%v", err)
		}
		time.Sleep(50 * time.Millisecond)
	}

	// Restore bob's wallet and top up 1000 micro-units, then replay the single DLQ message via Admin API.
	if err := db.Exec(`INSERT INTO capgate.wallets (consumer_id, balance) VALUES ('bob', 0)`).Error; err != nil {
		t.Fatal(err)
	}
	doReq("POST", "/admin/consumers/bob/topup", adminToken, map[string]string{"Idempotency-Key": "init-bob"}, `{"amount":1000}`, 201)

	replayPath := fmt.Sprintf("/admin/dlq/usage.v1.dlq/messages/%d/replay", dlqID)
	replayResp := doReq("POST", replayPath, adminToken, nil, "", 202)
	replay1 := decodeTenantResponse[admin.DLQReplayResult](t, replayResp)
	if replay1.ID != dlqID || replay1.ReplayCount != 1 || replay1.LastReplayRequestID != replayResp.Header().Get("X-Request-Id") || replay1.LastReplayRequestID == "" {
		t.Fatalf("unexpected first replay audit: %+v", replay1)
	}

	// Wait until bob's wallet is settled to 1000 - 250 = 750.
	bobDeadline := time.Now().Add(15 * time.Second)
	for {
		bobSnap, err := wallet.Balance(ctx, db, "bob")
		if err == nil && bobSnap.Balance == 750 {
			break
		}
		if time.Now().After(bobDeadline) {
			t.Fatalf("timed out waiting for bob replay settlement: snap=%+v err=%v", bobSnap, err)
		}
		time.Sleep(50 * time.Millisecond)
	}

	// Second replay of the same DLQ message increments audit count to 2, and Settler remains idempotent (balance stays 750!).
	replayResp2 := doReq("POST", replayPath, adminToken, nil, "", 202)
	replay2 := decodeTenantResponse[admin.DLQReplayResult](t, replayResp2)
	if replay2.ReplayCount != 2 || replay2.LastReplayRequestID != replayResp2.Header().Get("X-Request-Id") {
		t.Fatalf("unexpected second replay audit: %+v", replay2)
	}
	// Wait for outbox row from second replay to be published and processed.
	outboxDeadline := time.Now().Add(10 * time.Second)
	for {
		var unpub int64
		_ = db.Raw(`SELECT count(*) FROM capgate.outbox WHERE published_at IS NULL`).Scan(&unpub).Error
		if unpub == 0 {
			break
		}
		if time.Now().After(outboxDeadline) {
			t.Fatal("timed out waiting for second replay outbox flush")
		}
		time.Sleep(50 * time.Millisecond)
	}
	time.Sleep(300 * time.Millisecond)
	if bal, sum, ok, err := wallet.VerifyInvariant(ctx, db, "bob"); err != nil || !ok || bal != 750 || sum != 750 {
		t.Fatalf("bob balance after idempotent second replay: bal=%d sum=%d ok=%t err=%v", bal, sum, ok, err)
	}

	// Verify DLQ replay 404 / 400 validation.
	doReq("POST", "/admin/dlq/usage.v1.dlq/messages/999999/replay", adminToken, nil, "", 404)
	doReq("POST", "/admin/dlq/usage.v1.dlq/messages/not-an-int/replay", adminToken, nil, "", 400)

	// Graceful worker shutdown.
	workerCancel()
	for range 3 {
		select {
		case <-doneCh:
		case <-time.After(10 * time.Second):
			t.Fatal("worker goroutine did not exit cleanly")
		}
	}
}
