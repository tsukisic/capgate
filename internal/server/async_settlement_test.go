package server

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/spf13/viper"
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
	"github.com/tsukisic/capgate/internal/pricing"
	"github.com/tsukisic/capgate/internal/protocol"
	"github.com/tsukisic/capgate/internal/rollup"
	"github.com/tsukisic/capgate/internal/settle"
	"github.com/tsukisic/capgate/internal/settlement"
	"github.com/tsukisic/capgate/internal/wallet"
)

func TestAsyncSettlementEndToEndWithReleaseIntentsAndRollup(t *testing.T) {
	const adminToken = "async-admin-secret"
	const serviceToken = "async-kb-service-secret"

	_, priv := mustTestEd25519(t)
	db := pgtest.Open(t)
	rdb, redisURL := redistest.Start(t)
	brokers := kafkatest.Start(t)
	kafkatest.EnsureTopics(t, brokers, map[string]int32{
		"usage.v1": 2,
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
		Kafka: config.KafkaConfig{
			Brokers:        brokers,
			UsageTopic:     "usage.v1",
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
	// - capgate.outbox has 4 unpublished rows (topup wallet_sync + priced-chat + free-chat + failing-chat release intent).
	// - Redis wal:{alice} holds p:<pricedRID>="finalized:15", pending="15", and p:<failRID> is already cleared by hot-path Complete.
	snap, err := wallet.Balance(ctx, db, "alice")
	if err != nil || snap.Balance != 20000 || snap.Version != 1 {
		t.Fatalf("wallet before async worker: %+v, err=%v", snap, err)
	}
	var outboxCount int64
	if err := db.Raw(`SELECT count(*) FROM capgate.outbox WHERE published_at IS NULL`).Scan(&outboxCount).Error; err != nil || outboxCount != 4 {
		t.Fatalf("unpublished outbox before worker=%d (want 4), err=%v", outboxCount, err)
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

	// 2. Simulate skipped direct Complete/CancelReservation/postSweep across all 3 release-intent paths:
	//    (a) zero-cost terminal failure after running (skipping Complete)
	//    (b) PromoteToRunning abort via RejectAdmittingWithRelease (skipping CancelReservation)
	//    (c) overdue admitting sweep with postSweep disabled (simulating crash before Redis cleanup)
	//    Also include an overdue running sweep (cost=400).
	oldStart := time.Now().Add(-time.Hour)
	pAlice := identity.Principal{ProjectID: "acme", ConsumerID: "alice", CallerID: "alice"}
	admitter := admission.New(rdb, db, cfg.Redis, metrics.New(), log)

	// Separate ledger instance with NO postSweep hook to prove Outbox -> settle cleans Redis on its own.
	noPostSweepLedger := ledger.New(db)
	settlement.ConfigureLedger(noPostSweepLedger, nil, cfg, log)

	// (a) Zero-cost failure skipping direct Complete.
	if err := noPostSweepLedger.StartAdmitting(ctx, call.Call{ID: "rel-fail-nocomplete", Protocol: protocol.ProtocolChat, Capability: "failing-chat", ReservedAmount: 500, StartedAt: time.Now()}, pAlice, "c", "t"); err != nil {
		t.Fatal(err)
	}
	if res, lease, err := admitter.Admit(ctx, admission.Request{RequestID: "rel-fail-nocomplete", ConsumerID: "alice", SlotKey: "alice", SlotLimit: 4, ReserveAmount: 500, EnforceBalance: true}); err != nil || !res.Allowed {
		t.Fatalf("admit rel-fail-nocomplete: res=%+v err=%v", res, err)
	} else {
		lease.Release()
	}
	if won, err := noPostSweepLedger.PromoteToRunning(ctx, "rel-fail-nocomplete"); err != nil || !won {
		t.Fatalf("promote rel-fail-nocomplete: won=%t err=%v", won, err)
	}
	if _, err := noPostSweepLedger.FinishWithResult(
		call.Call{ID: "rel-fail-nocomplete", StartedAt: time.Now()},
		call.Outcome{Status: call.StatusUpstreamError, EndedAt: time.Now()},
		pricing.NewSnapshot(pricing.Rates{Currency: "CNY", PerCall: 500}),
	); err != nil {
		t.Fatal(err)
	}

	// (b) Promote uncertain-outcome failure via AbortBeforeDispatchWithRelease (on already-promoted running row) skipping CancelReservation.
	if err := noPostSweepLedger.StartAdmitting(ctx, call.Call{ID: "rel-promote-fail", Protocol: protocol.ProtocolChat, Capability: "failing-chat", ReservedAmount: 200, StartedAt: time.Now()}, pAlice, "c", "t"); err != nil {
		t.Fatal(err)
	}
	if res, lease, err := admitter.Admit(ctx, admission.Request{RequestID: "rel-promote-fail", ConsumerID: "alice", SlotKey: "alice", SlotLimit: 4, ReserveAmount: 200, EnforceBalance: true}); err != nil || !res.Allowed {
		t.Fatalf("admit rel-promote-fail: res=%+v err=%v", res, err)
	} else {
		lease.Release()
	}
	if won, err := noPostSweepLedger.PromoteToRunning(ctx, "rel-promote-fail"); err != nil || !won {
		t.Fatalf("PromoteToRunning rel-promote-fail: won=%t err=%v", won, err)
	}
	if won, err := noPostSweepLedger.AbortBeforeDispatchWithRelease(ctx, "rel-promote-fail", "promote_failed"); err != nil || !won {
		t.Fatalf("AbortBeforeDispatchWithRelease: won=%t err=%v", won, err)
	}

	// (c) Overdue admitting sweep without postSweep + overdue running sweep.
	if err := noPostSweepLedger.StartAdmitting(ctx, call.Call{ID: "sweep-adm-1", Protocol: protocol.ProtocolChat, Capability: "priced-chat", ReservedAmount: 300, StartedAt: oldStart}, pAlice, "c", "t"); err != nil {
		t.Fatal(err)
	}
	if res, lease, err := admitter.Admit(ctx, admission.Request{RequestID: "sweep-adm-1", ConsumerID: "alice", SlotKey: "alice", SlotLimit: 4, ReserveAmount: 300, EnforceBalance: true}); err != nil || !res.Allowed {
		t.Fatalf("admit sweep-adm-1: res=%+v err=%v", res, err)
	} else {
		lease.Release()
	}
	if err := accounting.Start(ctx, call.Call{ID: "sweep-run-1", Protocol: protocol.ProtocolChat, Capability: "priced-chat", ReservedAmount: 400, StartedAt: oldStart}, pAlice, "c", "t"); err != nil {
		t.Fatal(err)
	}
	if res, lease, err := admitter.Admit(ctx, admission.Request{RequestID: "sweep-run-1", ConsumerID: "alice", SlotKey: "alice", SlotLimit: 4, ReserveAmount: 400, EnforceBalance: true}); err != nil || !res.Allowed {
		t.Fatalf("admit sweep-run-1: res=%+v err=%v", res, err)
	} else {
		lease.Release()
	}

	// Sweep admitting via noPostSweepLedger (so Redis still holds p:sweep-adm-1 until settler runs)
	// and sweep running via accounting.
	admSweepRes, err := noPostSweepLedger.SweepWithCutoffs(ctx, time.Now().Add(-time.Minute), time.Time{})
	if err != nil || admSweepRes.AdmittingAbandoned != 1 {
		t.Fatalf("admitting sweep: res=%+v err=%v", admSweepRes, err)
	}
	runSweepRes, err := accounting.SweepWithCutoffs(ctx, time.Time{}, time.Now().Add(-time.Minute))
	if err != nil || runSweepRes.RunningAbandoned != 1 {
		t.Fatalf("running sweep: res=%+v err=%v", runSweepRes, err)
	}

	// Confirm all 3 skipped-Complete release reservations + 2 positive charges sit in Redis before worker starts:
	// pending = 15 (priced) + 500 (rel-fail-nocomplete) + 200 (rel-promote-fail) + 300 (sweep-adm-1) + 400 (sweep-run-1) = 1415.
	walMap, _ = rdb.HGetAll(ctx, admission.WalletKey("alice")).Result()
	if walMap["pending"] != "1415" ||
		walMap["p:rel-fail-nocomplete"] != "reserved:500" ||
		walMap["p:rel-promote-fail"] != "reserved:200" ||
		walMap["p:sweep-adm-1"] != "reserved:300" ||
		walMap["p:sweep-run-1"] != "finalized:400" {
		t.Fatalf("expected all pending entries in redis before worker: %+v", walMap)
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

	// Wait until alice's wallet reaches 20000 - 15 - 400 = 19585, Redis pending == 0 (all 3 release intents cleaned!),
	// outbox_backlog == 0, and usage_daily populated ONLY for priced-chat and free-chat (release intents skipped!).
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
			for k := range walMap {
				if strings.HasPrefix(k, "p:") {
					t.Fatalf("unexpected lingering pending entry %s in redis: %+v", k, walMap)
				}
			}
			// Verify usage_daily: priced-chat (2 calls: 1 ok + 1 running sweep, cost 415, tokens 10/5)
			// and free-chat (1 call, cost 0, tokens 10/5). Zero failing-chat or admitting-release calls!
			byCap := make(map[string]rollup.DailyUsage)
			for _, it := range usageList.Items {
				byCap[it.Capability] = it
			}
			if _, hasFail := byCap["failing-chat"]; hasFail {
				t.Fatalf("release-only failing-chat events must NOT appear in usage_daily: %+v", byCap)
			}
			if p := byCap["priced-chat"]; p.Calls != 2 || p.InputTokens != 10 || p.OutputTokens != 5 || p.Cost != 415 ||
				p.CachedTokens != 0 || p.ReasoningTokens != 0 || p.ReroutedCalls != 0 || p.FirstOutputSamples != 1 || p.FirstOutputMsSum < 0 {
				t.Fatalf("unexpected priced-chat usage_daily: %+v", p)
			}
			if f := byCap["free-chat"]; f.Calls != 1 || f.InputTokens != 10 || f.OutputTokens != 5 || f.Cost != 0 ||
				f.CachedTokens != 0 || f.ReasoningTokens != 0 || f.ReroutedCalls != 0 || f.FirstOutputSamples != 1 || f.FirstOutputMsSum < 0 {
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
	rep := decodeTenantResponse[admin.ReconcileReport](t, doReq("GET", "/admin/reconcile", adminToken, nil, "", 200))
	if !rep.Clean || len(rep.WalletMismatches) != 0 || rep.UnsettledTerminalRequests != 0 || rep.OutboxBacklog != 0 {
		t.Fatalf("reconcile report not clean after E2E: %+v", rep)
	}

	// 4. Release-before-Admit race: StartAdmitting -> sweepAdmitting emits release -> wait until
	//    settler writes tombstone & commits -> delayed Admit must be rejected with ReasonAlreadySettled
	//    and leave zero p:<rid> / pending.
	if err := noPostSweepLedger.StartAdmitting(ctx, call.Call{ID: "rel-before-admit", Protocol: protocol.ProtocolChat, Capability: "priced-chat", ReservedAmount: 250, StartedAt: oldStart}, pAlice, "c", "t"); err != nil {
		t.Fatal(err)
	}
	earlySweep, err := noPostSweepLedger.SweepWithCutoffs(ctx, time.Now().Add(-time.Minute), time.Time{})
	if err != nil || earlySweep.AdmittingAbandoned != 1 {
		t.Fatalf("early admitting sweep: res=%+v err=%v", earlySweep, err)
	}
	tombDeadline := time.Now().Add(15 * time.Second)
	for {
		if _, zErr := rdb.ZScore(ctx, admission.SettledKey("alice"), "rel-before-admit").Result(); zErr == nil {
			break
		}
		if time.Now().After(tombDeadline) {
			t.Fatal("timed out waiting for settler to record settled tombstone for rel-before-admit")
		}
		time.Sleep(50 * time.Millisecond)
	}
	lateRes, lateLease, lateErr := admitter.Admit(ctx, admission.Request{
		RequestID: "rel-before-admit", ConsumerID: "alice", SlotKey: "alice", SlotLimit: 4, ReserveAmount: 250, EnforceBalance: true,
	})
	if lateErr != nil || lateRes.Allowed || lateRes.Reason != admission.ReasonAlreadySettled || lateLease != nil {
		t.Fatalf("expected ReasonAlreadySettled on delayed Admit, got res=%+v lease=%v err=%v", lateRes, lateLease, lateErr)
	}
	walAfterLate, _ := rdb.HGetAll(ctx, admission.WalletKey("alice")).Result()
	if _, leaked := walAfterLate["p:rel-before-admit"]; leaked || walAfterLate["pending"] != "0" {
		t.Fatalf("delayed Admit leaked reservation: %+v", walAfterLate)
	}

	// 5. Durable top-up refresh: invoke AccessHandler.TopUpConsumer WITHOUT any onTopUp fast-path hook
	//    (simulating failed immediate Redis refresh / crash right after PG commit) while Redis holds stale
	//    balance=100, v=1; Outbox -> Relay -> Settler wallet_sync must monotonically heal Redis to 20585
	//    without incrementing usage_daily.
	if err := rdb.HSet(ctx, admission.WalletKey("alice"), "balance", "100", "version", "1").Err(); err != nil {
		t.Fatal(err)
	}
	noFastRefreshAccess := admin.NewAccess(db, log).WithUsageTopic(cfg.Kafka.UsageTopic)
	topReq := httptest.NewRequest("POST", "/admin/consumers/alice/topup", strings.NewReader(`{"amount":1000}`))
	topReq.Header.Set("Content-Type", "application/json")
	topReq.Header.Set("Idempotency-Key", "durable-topup-heal")
	topRec := httptest.NewRecorder()
	noFastRefreshAccess.TopUpConsumer(topRec, topReq, "alice")
	if topRec.Code != 201 {
		t.Fatalf("no-fast-refresh TopUpConsumer status=%d body=%s", topRec.Code, topRec.Body.String())
	}
	healDeadline := time.Now().Add(15 * time.Second)
	for {
		balStr, _ := rdb.HGet(ctx, admission.WalletKey("alice"), "balance").Result()
		var unpub int64
		_ = db.Raw(`SELECT count(*) FROM capgate.outbox WHERE published_at IS NULL`).Scan(&unpub).Error
		if balStr == "20585" && unpub == 0 {
			break
		}
		if time.Now().After(healDeadline) {
			t.Fatalf("timed out waiting for durable topup wallet_sync heal: redis balance=%q unpublished=%d", balStr, unpub)
		}
		time.Sleep(50 * time.Millisecond)
	}

	// Verify /admin/usage validation.
	doReq("GET", "/admin/usage?day=not-a-date", adminToken, nil, "", 400)
	doReq("GET", "/admin/usage?unknown=1", adminToken, nil, "", 400)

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

func TestComposeKafkaVolumeAndWorkerHealthContract(t *testing.T) {
	v := viper.New()
	v.SetConfigFile(filepath.Join("..", "..", "deploy", "docker-compose.yml"))
	if err := v.ReadInConfig(); err != nil {
		t.Fatalf("read deploy/docker-compose.yml: %v", err)
	}

	logDirs := strings.TrimSpace(v.GetString("services.kafka.environment.KAFKA_LOG_DIRS"))
	if logDirs == "" {
		t.Fatal("services.kafka.environment.KAFKA_LOG_DIRS must be explicitly set")
	}
	if strings.TrimSpace(v.GetString("services.kafka.environment.CLUSTER_ID")) == "" {
		t.Fatal("services.kafka.environment.CLUSTER_ID must be explicitly set for persistent KRaft volume")
	}

	topVolumes := v.GetStringMap("volumes")
	kafkaVolumes := v.GetStringSlice("services.kafka.volumes")
	matchedVolume := ""
	for _, spec := range kafkaVolumes {
		parts := strings.Split(spec, ":")
		if len(parts) < 2 {
			continue
		}
		src, dst := strings.TrimSpace(parts[0]), strings.TrimSpace(parts[1])
		if dst != logDirs {
			continue
		}
		if src == "" || strings.HasPrefix(src, ".") || strings.HasPrefix(src, "/") {
			t.Fatalf("kafka log dir %q must mount a named Docker volume, got %q", logDirs, spec)
		}
		matchedVolume = src
		break
	}
	if matchedVolume == "" {
		t.Fatalf("services.kafka.volumes (%v) does not mount KAFKA_LOG_DIRS (%q)", kafkaVolumes, logDirs)
	}
	if _, ok := topVolumes[matchedVolume]; !ok {
		t.Fatalf("named volume %q mounted by kafka is not declared in top-level volumes (%v)", matchedVolume, topVolumes)
	}

	healthListen := strings.TrimSpace(v.GetString("services.worker.environment.CAPGATE_WORKER_HEALTH_LISTEN"))
	if healthListen == "" {
		t.Fatal("services.worker.environment.CAPGATE_WORKER_HEALTH_LISTEN must pin a non-empty container listen address matching worker healthcheck")
	}
	_, listenPort, err := net.SplitHostPort(healthListen)
	if err != nil || listenPort == "" {
		t.Fatalf("invalid pinned CAPGATE_WORKER_HEALTH_LISTEN=%q: %v", healthListen, err)
	}

	hcArgs := v.GetStringSlice("services.worker.healthcheck.test")
	var probeURL string
	for _, arg := range hcArgs {
		if after, ok := strings.CutPrefix(arg, "-healthcheck-url="); ok {
			probeURL = after
			break
		}
	}
	if probeURL == "" {
		t.Fatalf("worker healthcheck.test missing -healthcheck-url flag: %v", hcArgs)
	}
	u, err := url.Parse(probeURL)
	if err != nil {
		t.Fatalf("parse worker healthcheck URL %q: %v", probeURL, err)
	}
	if u.Port() != listenPort || u.Path != "/readyz" {
		t.Fatalf("worker healthcheck URL %q does not match pinned CAPGATE_WORKER_HEALTH_LISTEN=%q", probeURL, healthListen)
	}
}

func TestAsyncSettlementSurvivesKafkaContainerRecreate(t *testing.T) {
	const adminToken = "recreate-admin-secret"
	const serviceToken = "recreate-kb-service-secret"

	volName := kafkatest.NewVolume(t)
	_, priv := mustTestEd25519(t)
	db := pgtest.Open(t)
	rdb, redisURL := redistest.Start(t)
	brokers1, destroyKafka1 := kafkatest.StartWithVolume(t, volName)
	kafkatest.EnsureTopics(t, brokers1, map[string]int32{
		"usage.v1": 3,
	})
	ctx := t.Context()

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/v1/chat/completions" {
			// 10 input + 5 output @ 1M/MTok each => cost = 15 micro-units.
			_, _ = io.WriteString(w, `{"choices":[{"message":{"role":"assistant","content":"hi"},"finish_reason":"stop"}],"usage":{"prompt_tokens":10,"completion_tokens":5,"total_tokens":15}}`)
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	t.Cleanup(upstream.Close)

	cfg := config.Config{
		Redis: config.RedisConfig{
			URL:           redisURL,
			LeaseTTL:      15 * time.Second,
			RenewInterval: 3 * time.Second,
		}.WithDefaults(),
		Kafka: config.KafkaConfig{
			Brokers:        brokers1,
			UsageTopic:     "usage.v1",
			ProduceTimeout: 5 * time.Second,
			ClientID:       "gw-recreate",
		}.WithDefaults(),
		Worker: config.WorkerConfig{
			RelayInterval:   25 * time.Millisecond,
			RelayBatchSize:  50,
			SettleGroup:     "capgate-settler-recreate",
			RollupGroup:     "capgate-rollup-recreate",
			SettleBatchSize: 50,
		}.WithDefaults(),
		Upstreams: []config.Upstream{
			{ID: "up-chat", Protocol: protocol.ProtocolChat, BaseURL: upstream.URL + "/v1", MaxConcurrency: 10},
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
	doReq("POST", "/admin/plans", adminToken, nil, `{"id":"plan-recreate","project_id":"acme","name":"Recreate","capabilities":{"priced-chat":{}},"max_concurrency":4,"enforce_balance":true}`, 201)
	doReq("POST", "/admin/consumers", adminToken, nil, `{"id":"alice","name":"Alice","project_id":"acme","plan_id":"plan-recreate","kind":"end_user"}`, 201)
	aliceKey := decodeTenantResponse[struct{ Key string }](t, doReq("POST", "/admin/consumers/alice/keys", adminToken, nil, "", 201)).Key
	doReq("POST", "/admin/consumers/alice/topup", adminToken, map[string]string{"Idempotency-Key": "init-recreate"}, `{"amount":10000}`, 201)

	// 1. Send a positive-cost request through /v1 before settler/rollup exist.
	pricedResp := doReq("POST", "/v1/chat/completions", aliceKey, nil, `{"model":"priced-chat","messages":[{"role":"user","content":"hello"}],"max_tokens":100}`, 200)
	pricedRID := pricedResp.Header().Get("X-Request-Id")

	// 2. Run ONLY the Outbox Relay against Kafka container #1 so broker acks the
	//    event and PG marks published_at IS NOT NULL before settler/rollup consume it.
	prod1, err := outbox.NewProducer(cfg.Kafka)
	if err != nil {
		t.Fatal(err)
	}
	relay1 := outbox.NewRelay(db, prod1, outbox.RelayConfig{
		Interval:       cfg.Worker.RelayInterval,
		BatchSize:      cfg.Worker.RelayBatchSize,
		ProduceTimeout: cfg.Kafka.ProduceTimeout,
		Retention:      cfg.Worker.OutboxRetention,
	}, log)
	relay1Ctx, relay1Cancel := context.WithCancel(ctx)
	relay1Done := make(chan struct{})
	go func() {
		relay1.Run(relay1Ctx)
		close(relay1Done)
	}()

	pubDeadline := time.Now().Add(15 * time.Second)
	for {
		var unpublished int64
		if err := db.Raw(`SELECT count(*) FROM capgate.outbox WHERE published_at IS NULL`).Scan(&unpublished).Error; err != nil {
			t.Fatal(err)
		}
		if unpublished == 0 {
			break
		}
		if time.Now().After(pubDeadline) {
			t.Fatalf("timed out waiting for relay1 to publish outbox rows, remaining=%d", unpublished)
		}
		time.Sleep(50 * time.Millisecond)
	}
	relay1Cancel()
	<-relay1Done
	prod1.Close()

	// Confirm we are inside the exact trigger window:
	// - outbox.published_at IS NOT NULL (unpublished == 0)
	// - settler has NOT debited alice (0 debit entries, balance still 10000, Redis pending == 15)
	// - rollup has NOT written usage_daily
	// - /admin/reconcile reports UnsettledTerminalRequests == 1, OutboxBacklog == 0
	var chargeCountBefore int64
	if err := db.Raw(`SELECT count(*) FROM capgate.wallet_entries WHERE request_id = ? AND kind = 'charge'`, pricedRID).Scan(&chargeCountBefore).Error; err != nil || chargeCountBefore != 0 {
		t.Fatalf("expected 0 charge entries before kafka recreate, got %d err=%v", chargeCountBefore, err)
	}
	snapBefore, err := wallet.Balance(ctx, db, "alice")
	if err != nil || snapBefore.Balance != 10000 {
		t.Fatalf("unexpected wallet before recreate: %+v err=%v", snapBefore, err)
	}
	repBefore := decodeTenantResponse[admin.ReconcileReport](t, doReq("GET", "/admin/reconcile", adminToken, nil, "", 200))
	if repBefore.Clean || repBefore.UnsettledTerminalRequests != 1 || repBefore.OutboxBacklog != 0 {
		t.Fatalf("expected exactly 1 unsettled request with 0 outbox backlog before recreate, got %+v", repBefore)
	}

	// 3. Simulate `docker compose down` -> `docker compose up`: completely destroy
	//    Kafka container #1 and start a brand-new Kafka container #2 mounting the
	//    same named volume.
	destroyKafka1()
	brokers2, _ := kafkatest.StartWithVolume(t, volName)

	kafka2Cfg := cfg.Kafka
	kafka2Cfg.Brokers = brokers2
	admitter := admission.New(rdb, db, cfg.Redis, metrics.New(), log)

	prod2, err := outbox.NewProducer(kafka2Cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer prod2.Close()
	relay2 := outbox.NewRelay(db, prod2, outbox.RelayConfig{
		Interval:       cfg.Worker.RelayInterval,
		BatchSize:      cfg.Worker.RelayBatchSize,
		ProduceTimeout: kafka2Cfg.ProduceTimeout,
		Retention:      cfg.Worker.OutboxRetention,
	}, log)
	settler, err := settle.New(db, admitter, settle.Config{
		Kafka:        kafka2Cfg,
		Group:        cfg.Worker.SettleGroup,
		BatchSize:    cfg.Worker.SettleBatchSize,
		RetryBackoff: 50 * time.Millisecond,
	}, log)
	if err != nil {
		t.Fatal(err)
	}
	defer settler.Close()
	aggregator, err := rollup.New(db, rollup.Config{
		Kafka:        kafka2Cfg,
		Group:        cfg.Worker.RollupGroup,
		BatchSize:    cfg.Worker.SettleBatchSize,
		RetryBackoff: 50 * time.Millisecond,
	}, log)
	if err != nil {
		t.Fatal(err)
	}
	defer aggregator.Close()

	workerCtx, workerCancel := context.WithCancel(ctx)
	defer workerCancel()
	doneCh := make(chan struct{}, 3)
	go func() { relay2.Run(workerCtx); doneCh <- struct{}{} }()
	go func() { settler.Run(workerCtx); doneCh <- struct{}{} }()
	go func() { aggregator.Run(workerCtx); doneCh <- struct{}{} }()

	// 4. Verify Kafka container #2 preserved the published record across container
	//    recreation: exactly 1 debit entry, wallet == 9985, Redis pending == 0,
	//    exactly 1 usage_daily call, and clean /admin/reconcile.
	var finishedAt time.Time
	if err := db.Raw(`SELECT finished_at FROM capgate.requests WHERE id = ?`, pricedRID).Scan(&finishedAt).Error; err != nil || finishedAt.IsZero() {
		t.Fatalf("load finished_at for %s: finishedAt=%v err=%v", pricedRID, finishedAt, err)
	}
	usageDay := finishedAt.UTC().Format("2006-01-02")
	deadline := time.Now().Add(20 * time.Second)
	for {
		snap, sErr := wallet.Balance(ctx, db, "alice")
		walMap, _ := rdb.HGetAll(ctx, admission.WalletKey("alice")).Result()
		usageResp := doReq("GET", "/admin/usage?consumer_id=alice&day="+usageDay, adminToken, nil, "", 200)
		var usageList admin.UsageDailyList
		if err := json.Unmarshal(usageResp.Body.Bytes(), &usageList); err != nil {
			t.Fatal(err)
		}
		if sErr == nil && snap.Balance == 9985 && walMap["balance"] == "9985" && walMap["pending"] == "0" && len(usageList.Items) == 1 {
			if _, leaked := walMap["p:"+pricedRID]; leaked {
				t.Fatalf("pending entry leaked after recreate settlement: %+v", walMap)
			}
			it := usageList.Items[0]
			if it.Capability != "priced-chat" || it.Calls != 1 || it.InputTokens != 10 || it.OutputTokens != 5 || it.Cost != 15 {
				t.Fatalf("unexpected usage_daily after recreate: %+v", it)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for settlement after kafka recreate: snap=%+v walMap=%+v usage=%s", snap, walMap, usageResp.Body.String())
		}
		time.Sleep(50 * time.Millisecond)
	}

	var chargeCountAfter int64
	if err := db.Raw(`SELECT count(*) FROM capgate.wallet_entries WHERE request_id = ? AND kind = 'charge' AND amount = -15`, pricedRID).Scan(&chargeCountAfter).Error; err != nil || chargeCountAfter != 1 {
		t.Fatalf("expected exactly 1 charge entry (-15) after kafka recreate, got %d err=%v", chargeCountAfter, err)
	}
	if bal, sum, ok, err := wallet.VerifyInvariant(ctx, db, "alice"); err != nil || !ok || bal != 9985 || sum != 9985 {
		t.Fatalf("alice invariant failed after kafka recreate: bal=%d sum=%d ok=%t err=%v", bal, sum, ok, err)
	}
	repAfter := decodeTenantResponse[admin.ReconcileReport](t, doReq("GET", "/admin/reconcile", adminToken, nil, "", 200))
	if !repAfter.Clean || len(repAfter.WalletMismatches) != 0 || repAfter.UnsettledTerminalRequests != 0 || repAfter.OutboxBacklog != 0 {
		t.Fatalf("reconcile report not clean after kafka recreate: %+v", repAfter)
	}

	workerCancel()
	for range 3 {
		select {
		case <-doneCh:
		case <-time.After(10 * time.Second):
			t.Fatal("worker goroutine did not exit cleanly after recreate test")
		}
	}
}
