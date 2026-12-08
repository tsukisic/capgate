package server

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/tsukisic/capgate/internal/admin"
	"github.com/tsukisic/capgate/internal/admission"
	"github.com/tsukisic/capgate/internal/admission/redistest"
	"github.com/tsukisic/capgate/internal/call"
	"github.com/tsukisic/capgate/internal/config"
	"github.com/tsukisic/capgate/internal/identity"
	"github.com/tsukisic/capgate/internal/ledger"
	"github.com/tsukisic/capgate/internal/mcproxy"
	"github.com/tsukisic/capgate/internal/metrics"
	"github.com/tsukisic/capgate/internal/observe"
	"github.com/tsukisic/capgate/internal/outbox"
	"github.com/tsukisic/capgate/internal/outbox/kafkatest"
	"github.com/tsukisic/capgate/internal/pg/pgtest"
	"github.com/tsukisic/capgate/internal/protocol"
	"github.com/tsukisic/capgate/internal/rollup"
	"github.com/tsukisic/capgate/internal/settle"
	"github.com/tsukisic/capgate/internal/settlement"
	"github.com/tsukisic/capgate/internal/wallet"
	"gorm.io/gorm"
)

func TestMCPRemoteBillingSettlementTraceAndSweep(t *testing.T) {
	const adminToken = "mcp-remote-admin-secret"
	const serviceToken = "mcp-remote-kb-service-secret"

	_, priv := mustTestEd25519(t)
	db := pgtest.Open(t)
	rdb, redisURL := redistest.Start(t)
	brokers := kafkatest.Start(t)
	kafkatest.EnsureTopics(t, brokers, map[string]int32{
		"usage.v1": 2,
	})
	ctx := t.Context()

	var okCalls atomic.Int32
	blockStarted := make(chan struct{}, 2)
	blockRelease := make(chan struct{})
	blockCanceled := make(chan struct{}, 2)
	remote := newTestRemoteMCPServer(t, func(s *mcp.Server) {
		s.AddTool(&mcp.Tool{
			Name:        "lookup",
			Description: "Look up priced record.",
			InputSchema: json.RawMessage(`{"type":"object","properties":{"k":{"type":"string"}}}`),
		}, func(_ context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			okCalls.Add(1)
			return &mcp.CallToolResult{
				Content: []mcp.Content{&mcp.TextContent{Text: "found:" + string(req.Params.Arguments)}},
			}, nil
		})
		s.AddTool(&mcp.Tool{
			Name:        "fail_tool",
			Description: "Returns MCP IsError tool error.",
			InputSchema: json.RawMessage(`{"type":"object"}`),
		}, func(_ context.Context, _ *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			res := &mcp.CallToolResult{}
			res.SetError(errors.New("upstream domain error"))
			return res, nil
		})
		s.AddTool(&mcp.Tool{
			Name:        "slow_tool",
			Description: "Exceeds upstream timeout.",
			InputSchema: json.RawMessage(`{"type":"object"}`),
		}, func(callCtx context.Context, _ *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			select {
			case <-time.After(2 * time.Second):
			case <-callCtx.Done():
				return nil, callCtx.Err()
			}
			return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "late"}}}, nil
		})
		s.AddTool(&mcp.Tool{
			Name:        "gated_tool",
			Description: "Synchronized tool for disconnect and sweep-race tests.",
			InputSchema: json.RawMessage(`{"type":"object"}`),
		}, func(callCtx context.Context, _ *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			select {
			case blockStarted <- struct{}{}:
			default:
			}
			select {
			case <-blockRelease:
				return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "gated-ok"}}}, nil
			case <-callCtx.Done():
				select {
				case blockCanceled <- struct{}{}:
				default:
				}
				return nil, callCtx.Err()
			case <-time.After(5 * time.Second):
				return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "late"}}}, nil
			}
		})
	}, nil)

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
			ClientID:       "gw-mcp-e2e",
		}.WithDefaults(),
		Worker: config.WorkerConfig{
			RelayInterval:   25 * time.Millisecond,
			RelayBatchSize:  50,
			SettleGroup:     "capgate-settler-mcp-e2e",
			RollupGroup:     "capgate-rollup-mcp-e2e",
			SettleBatchSize: 50,
		}.WithDefaults(),
		MCPUpstreams: []config.MCPUpstream{
			{
				ID:      "ext",
				URL:     remote.URL,
				Timeout: 250 * time.Millisecond,
				Price:   &config.PriceConfig{Currency: "CNY", PerCall: new(int64(500))},
			},
			{
				ID:      "gated",
				URL:     remote.URL,
				Timeout: 4 * time.Second,
				Price:   &config.PriceConfig{Currency: "CNY", PerCall: new(int64(500))},
			},
			{
				ID:        "nokey",
				URL:       remote.URL,
				APIKeyEnv: "UNSET_MCP_INTEGRATION_KEY",
				Timeout:   2 * time.Second,
				Price:     &config.PriceConfig{Currency: "CNY", PerCall: new(int64(500))},
			},
		},
		MCP: config.MCPConfig{OnDemandThreshold: new(1)},
	}
	cfg.Auth.AdminToken = adminToken
	cfg.Auth.KBServiceToken = serviceToken
	cfg.Auth.Delegation.KeyID = "k1"
	cfg.Auth.Delegation.PrivateKey = priv

	log := slog.New(slog.DiscardHandler)
	m := metrics.New()
	mcpManager := mcproxy.New(cfg.MCPUpstreams, log)
	t.Cleanup(mcpManager.Close)

	accounting := ledger.New(db)
	router := NewWithMetrics(log, nil, m)
	RegisterRoutesWithOptions(router, cfg, db, nil, accounting, log, Options{
		Redis:      rdb,
		Metrics:    m,
		MCPManager: mcpManager,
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

	callMCP := func(token, traceID, body string) (bool, string, string) {
		t.Helper()
		req := mcpPost(ctx, "/mcp", "2025-11-25", body)
		req.Header.Set("Authorization", "Bearer "+token)
		if traceID != "" {
			req.Header.Set("X-Trace-Id", traceID)
		}
		rec := serveKB(t, router, req, http.StatusOK)
		isErr, text := decodeMCPCallResult(t, rec.Body.Bytes())
		return isErr, text, rec.Header().Get("X-Request-Id")
	}

	// Provision tenant, plan, two consumers: broke (balance 100 < 500) and alice (balance 5000).
	doReq("POST", "/admin/projects", adminToken, nil, `{"id":"acme","name":"Acme"}`, 201)
	doReq("POST", "/admin/plans", adminToken, nil, `{"id":"plan-mcp","project_id":"acme","name":"MCP","capabilities":{"ext__lookup":{},"ext__fail_tool":{},"ext__slow_tool":{},"gated__gated_tool":{},"nokey__lookup":{}},"max_concurrency":4,"enforce_balance":true}`, 201)
	doReq("POST", "/admin/consumers", adminToken, nil, `{"id":"broke","name":"Broke","project_id":"acme","plan_id":"plan-mcp","kind":"end_user"}`, 201)
	doReq("POST", "/admin/consumers", adminToken, nil, `{"id":"alice","name":"Alice","project_id":"acme","plan_id":"plan-mcp","kind":"end_user"}`, 201)
	brokeKey := decodeTenantResponse[struct{ Key string }](t, doReq("POST", "/admin/consumers/broke/keys", adminToken, nil, "", 201)).Key
	aliceKey := decodeTenantResponse[struct{ Key string }](t, doReq("POST", "/admin/consumers/alice/keys", adminToken, nil, "", 201)).Key
	doReq("POST", "/admin/consumers/broke/topup", adminToken, map[string]string{"Idempotency-Key": "top-broke"}, `{"amount":100}`, 201)
	doReq("POST", "/admin/consumers/alice/topup", adminToken, map[string]string{"Idempotency-Key": "top-alice"}, `{"amount":5000}`, 201)

	// 1. Insufficient balance rejected BEFORE upstream call.
	isErr, text, _ := callMCP(brokeKey, "trace-broke", `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"ext__lookup","arguments":{"k":"v"}}}`)
	if !isErr || !strings.Contains(text, "insufficient_balance") {
		t.Fatalf("expected insufficient_balance for broke consumer, got isErr=%t text=%q", isErr, text)
	}
	if got := okCalls.Load(); got != 0 {
		t.Fatalf("upstream must not be called when balance is insufficient, got %d calls", got)
	}

	const traceID = "trace-mcp-e2e"
	// 2. Direct positive-price call (cost=500).
	isErr, text, directRID := callMCP(aliceKey, traceID, `{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"ext__lookup","arguments":{"k":"direct"}}}`)
	if isErr || !strings.Contains(text, `"direct"`) {
		t.Fatalf("direct priced call failed: isErr=%t text=%q", isErr, text)
	}
	// 3. Deferred call_tool positive-price call with stringified args (cost=500).
	isErr, text, viaCallToolRID := callMCP(aliceKey, traceID, `{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"call_tool","arguments":{"name":"ext__lookup","arguments":"{\"k\":\"via-call-tool\"}"}}}`)
	if isErr || !strings.Contains(text, `"via-call-tool"`) {
		t.Fatalf("call_tool priced call failed: isErr=%t text=%q", isErr, text)
	}
	// 4. Upstream IsError call -> zero-cost release & Redis pending cleared for this request.
	isErr, text, errRID := callMCP(aliceKey, traceID, `{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"ext__fail_tool","arguments":{}}}`)
	if !isErr || !strings.Contains(text, "upstream domain error") {
		t.Fatalf("expected IsError from ext__fail_tool: isErr=%t text=%q", isErr, text)
	}
	// 5. Timeout call -> zero-cost release & Redis pending cleared for this request.
	isErr, text, timeoutRID := callMCP(aliceKey, traceID, `{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"ext__slow_tool","arguments":{}}}`)
	if !isErr || !strings.Contains(text, "timed out") {
		t.Fatalf("expected timeout from ext__slow_tool: isErr=%t text=%q", isErr, text)
	}

	// 5b. Pre-dispatch key-missing failure writes ZERO rows in capgate.attempts and releases at zero cost.
	isErr, text, nokeyRID := callMCP(aliceKey, "trace-nokey", `{"jsonrpc":"2.0","id":51,"method":"tools/call","params":{"name":"nokey__lookup","arguments":{}}}`)
	if !isErr || !strings.Contains(text, "credentials") {
		t.Fatalf("expected missing key error: isErr=%t text=%q", isErr, text)
	}
	var nokeyAttempts int64
	if err := db.Raw(`SELECT count(*) FROM capgate.attempts WHERE request_id = ?`, nokeyRID).Scan(&nokeyAttempts).Error; err != nil {
		t.Fatal(err)
	}
	if nokeyAttempts != 0 {
		t.Fatalf("pre-dispatch key-missing failure wrote %d attempts, want 0", nokeyAttempts)
	}

	// 5c. Paid 2025-03-26 JSON-RPC batch mixing find_tools (0 ledger/0 slot) + direct ext__lookup + call_tool ext__lookup.
	batchBody := `[` +
		`{"jsonrpc":"2.0","id":60,"method":"tools/call","params":{"name":"find_tools","arguments":{"query":"lookup"}}},` +
		`{"jsonrpc":"2.0","id":61,"method":"tools/call","params":{"name":"ext__lookup","arguments":{"k":"batch-direct"}}},` +
		`{"jsonrpc":"2.0","id":62,"method":"tools/call","params":{"name":"call_tool","arguments":{"name":"ext__lookup","arguments":{"k":"batch-call"}}}}` +
		`]`
	batchReq := mcpPost(ctx, "/mcp", "2025-03-26", batchBody)
	batchReq.Header.Set("Authorization", "Bearer "+aliceKey)
	batchReq.Header.Set("X-Trace-Id", "trace-batch-paid")
	batchRec := serveKB(t, router, batchReq, http.StatusOK)
	var batchResps []json.RawMessage
	if err := json.Unmarshal(batchRec.Body.Bytes(), &batchResps); err != nil || len(batchResps) != 3 {
		t.Fatalf("paid batch response len=%d err=%v body=%s", len(batchResps), err, batchRec.Body.String())
	}
	for idx, rawItem := range batchResps {
		if itemErr, itemText := decodeMCPCallResult(t, rawItem); itemErr {
			t.Fatalf("paid batch item %d failed: %q", idx, itemText)
		}
	}
	var batchReqRows []struct {
		ID         string
		Capability string
	}
	if err := db.Raw(`SELECT id, capability FROM capgate.requests WHERE trace_id = 'trace-batch-paid' ORDER BY id`).Scan(&batchReqRows).Error; err != nil {
		t.Fatal(err)
	}
	if len(batchReqRows) != 2 || batchReqRows[0].ID == batchReqRows[1].ID ||
		batchReqRows[0].Capability != "ext__lookup" || batchReqRows[1].Capability != "ext__lookup" {
		t.Fatalf("paid batch should create exactly 2 distinct ext__lookup ledger rows (0 for find_tools), got %+v", batchReqRows)
	}
	for _, row := range batchReqRows {
		var cnt int64
		if err := db.Raw(`SELECT count(*) FROM capgate.attempts WHERE request_id = ?`, row.ID).Scan(&cnt).Error; err != nil || cnt != 1 {
			t.Fatalf("batch row %s attempts=%d err=%v, want 1", row.ID, cnt, err)
		}
	}

	// 5d. Real HTTP disconnect on legacy 2025-11-25 cancels paid gated_tool and releases at zero cost.
	gwSrv := httptest.NewServer(router)
	t.Cleanup(gwSrv.Close)
	discCtx, discCancel := context.WithCancel(ctx)
	discReq, err := http.NewRequestWithContext(discCtx, http.MethodPost, gwSrv.URL+"/mcp", strings.NewReader(`{"jsonrpc":"2.0","id":70,"method":"tools/call","params":{"name":"gated__gated_tool","arguments":{}}}`))
	if err != nil {
		t.Fatal(err)
	}
	discReq.Header.Set("Authorization", "Bearer "+aliceKey)
	discReq.Header.Set("Content-Type", "application/json")
	discReq.Header.Set("Accept", "application/json, text/event-stream")
	discReq.Header.Set("MCP-Protocol-Version", "2025-11-25")
	discReq.Header.Set("X-Trace-Id", "trace-disconnect")
	discDone := make(chan error, 1)
	go func() {
		resp, reqErr := gwSrv.Client().Do(discReq)
		if resp != nil {
			_ = resp.Body.Close()
		}
		discDone <- reqErr
	}()
	select {
	case <-blockStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("gated_tool did not start for disconnect test")
	}
	discCancel()
	select {
	case <-blockCanceled:
	case <-time.After(2 * time.Second):
		t.Fatal("2025-11-25 disconnect did not cancel paid remote tool")
	}
	if discErr := <-discDone; !errors.Is(discErr, context.Canceled) {
		t.Fatalf("disconnect client err = %v, want context.Canceled", discErr)
	}
	// Wait until server handler finishes detached FinishWithResult + Complete + telemetry.
	discDeadline := time.Now().Add(3 * time.Second)
	for {
		var discID, discStatus string
		var discCost *int64
		err := db.Raw(`SELECT id, status, cost FROM capgate.requests WHERE trace_id = 'trace-disconnect'`).Row().Scan(&discID, &discStatus, &discCost)
		if err == nil && discStatus == string(call.RequestClientCanceled) && (discCost == nil || *discCost == 0) {
			walDisc, _ := rdb.HGetAll(ctx, admission.WalletKey("alice")).Result()
			var obsCnt int64
			_ = db.Raw(`SELECT count(*) FROM capgate.request_observations WHERE request_id = ?`, discID).Scan(&obsCnt).Error
			if _, stillPending := walDisc["p:"+discID]; !stillPending && obsCnt == 1 {
				break
			}
		}
		if time.Now().After(discDeadline) {
			t.Fatalf("disconnect row did not finalize cleanly: status=%q cost=%v err=%v", discStatus, discCost, err)
		}
		time.Sleep(25 * time.Millisecond)
	}

	// 5e. PG settlement failure MUST withhold success result (never deliver unbilled paid success).
	origCallsBeforeFail := okCalls.Load()
	accounting.SetSettlementHook(func(_ *gorm.DB, _ ledger.SettlementEvent) error {
		return errors.New("injected outbox failure")
	})
	isErr, text, failCommitRID := callMCP(aliceKey, "trace-commit-fail", `{"jsonrpc":"2.0","id":71,"method":"tools/call","params":{"name":"ext__lookup","arguments":{"k":"must-withhold"}}}`)
	// Restore production settlement hook immediately.
	admitter := admission.New(rdb, db, cfg.Redis, m, log)
	settlement.ConfigureLedger(accounting, admitter, cfg, log)
	if !isErr || strings.Contains(text, "must-withhold") || !strings.Contains(text, "could not be confirmed") {
		t.Fatalf("failed PG settlement must withhold success result: isErr=%t text=%q", isErr, text)
	}
	if okCalls.Load() != origCallsBeforeFail+1 {
		t.Fatalf("failed PG settlement must not replay upstream tool: before=%d after=%d", origCallsBeforeFail, okCalls.Load())
	}
	// Sweep this still-running failed-commit row cleanly before continuing.
	if err := db.Exec(`UPDATE capgate.requests SET started_at = now() - interval '1 hour' WHERE id = ?`, failCommitRID).Error; err != nil {
		t.Fatal(err)
	}
	if sr, err := accounting.SweepWithCutoffs(ctx, time.Time{}, time.Now().Add(-time.Minute)); err != nil || sr.RunningAbandoned != 1 {
		t.Fatalf("sweep failed-commit row: sr=%+v err=%v", sr, err)
	}

	// Verify Redis before worker: ONLY the 4 succeeded calls (2 single + 2 batch = 2000) remain pending;
	// IsError, timeout, nokey, disconnect, and swept failed-commit reservations are already cleared.
	walMap, err := rdb.HGetAll(ctx, admission.WalletKey("alice")).Result()
	if err != nil {
		t.Fatal(err)
	}
	if walMap["pending"] != "2000" || walMap["p:"+directRID] != "finalized:500" || walMap["p:"+viaCallToolRID] != "finalized:500" {
		t.Fatalf("unexpected redis wallet state before worker: %+v", walMap)
	}
	if _, leaked := walMap["p:"+errRID]; leaked {
		t.Fatalf("IsError call leaked pending entry: %+v", walMap)
	}
	if _, leaked := walMap["p:"+timeoutRID]; leaked {
		t.Fatalf("timeout call leaked pending entry: %+v", walMap)
	}
	if _, leaked := walMap["p:"+failCommitRID]; leaked {
		t.Fatalf("failed-commit swept row leaked pending entry: %+v", walMap)
	}

	// 6. Overdue running kind='tool' Sweep MUST write a release Outbox event that clears Redis
	//    even when postSweep does NOT execute (proving Outbox durability fallback).
	pAlice := identity.Principal{ProjectID: "acme", ConsumerID: "alice", CallerID: "alice"}
	oldStart := time.Now().Add(-time.Hour)
	if err := accounting.StartAdmitting(ctx, call.Call{
		ID: "sweep-tool-1", Protocol: protocol.ProtocolMCP, Capability: "ext__lookup", ReservedAmount: 500, StartedAt: oldStart,
	}, pAlice, "c", "t-sweep"); err != nil {
		t.Fatal(err)
	}
	if res, lease, err := admitter.Admit(ctx, admission.Request{
		RequestID: "sweep-tool-1", ConsumerID: "alice", SlotKey: "alice", SlotLimit: 4, ReserveAmount: 500, EnforceBalance: true,
	}); err != nil || !res.Allowed {
		t.Fatalf("admit sweep-tool-1: res=%+v err=%v", res, err)
	} else {
		lease.Release()
	}
	if won, err := accounting.PromoteToRunning(ctx, "sweep-tool-1"); err != nil || !won {
		t.Fatalf("promote sweep-tool-1: won=%t err=%v", won, err)
	}
	// Disable postSweep so ONLY the transactional Outbox release event can clear p:sweep-tool-1 in Redis!
	accounting.SetPostSweepHook(nil)
	sweepRes, err := accounting.SweepWithCutoffs(ctx, time.Time{}, time.Now().Add(-time.Minute))
	settlement.ConfigureLedger(accounting, admitter, cfg, log)
	if err != nil || sweepRes.RunningAbandoned != 1 {
		t.Fatalf("tool running sweep: res=%+v err=%v", sweepRes, err)
	}
	var sweptStatus string
	var sweptCost *int64
	if err := db.Raw(`SELECT status, cost FROM capgate.requests WHERE id = 'sweep-tool-1'`).Row().Scan(&sweptStatus, &sweptCost); err != nil {
		t.Fatal(err)
	}
	if sweptStatus != string(call.RequestAbandoned) || sweptCost == nil || *sweptCost != 0 {
		t.Fatalf("swept tool row = status:%s cost:%v, want abandoned cost=0", sweptStatus, sweptCost)
	}
	// Verify Outbox contains the release event with cost=0 AND Redis STILL holds p:sweep-tool-1 before worker runs.
	var sweepOutboxPayload []byte
	if err := db.Raw(`SELECT payload FROM capgate.outbox WHERE payload->>'request_id' = 'sweep-tool-1'`).Row().Scan(&sweepOutboxPayload); err != nil {
		t.Fatalf("missing sweep release outbox event for sweep-tool-1: %v", err)
	}
	var sweepEvent outbox.UsageEvent
	if err := json.Unmarshal(sweepOutboxPayload, &sweepEvent); err != nil {
		t.Fatal(err)
	}
	if sweepEvent.EventType != outbox.UsageEventTypeRelease || sweepEvent.Cost != 0 {
		t.Fatalf("unexpected sweep outbox event: %+v", sweepEvent)
	}
	walBeforeWorker, _ := rdb.HGetAll(ctx, admission.WalletKey("alice")).Result()
	if walBeforeWorker["p:sweep-tool-1"] != "reserved:500" || walBeforeWorker["pending"] != "2500" {
		t.Fatalf("expected p:sweep-tool-1 still pending before worker (proving Outbox cleans it): %+v", walBeforeWorker)
	}

	// 6b. Sweep winning the terminal race against an in-flight paid call MUST withhold success result.
	raceRecCh := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		req := mcpPost(ctx, "/mcp", "2025-11-25", `{"jsonrpc":"2.0","id":72,"method":"tools/call","params":{"name":"gated__gated_tool","arguments":{}}}`)
		req.Header.Set("Authorization", "Bearer "+aliceKey)
		req.Header.Set("X-Trace-Id", "trace-sweep-race")
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		raceRecCh <- rec
	}()
	select {
	case <-blockStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("gated_tool did not start for sweep-race test")
	}
	// Age the in-flight running row and let Sweep claim it BEFORE gated_tool returns!
	if err := db.Exec(`UPDATE capgate.requests SET started_at = now() - interval '1 hour' WHERE trace_id = 'trace-sweep-race'`).Error; err != nil {
		t.Fatal(err)
	}
	if sr, err := accounting.SweepWithCutoffs(ctx, time.Time{}, time.Now().Add(-time.Minute)); err != nil || sr.RunningAbandoned != 1 {
		t.Fatalf("sweep-race claim failed: sr=%+v err=%v", sr, err)
	}
	close(blockRelease)
	raceRec := <-raceRecCh
	if raceRec.Code != http.StatusOK {
		t.Fatalf("sweep-race status=%d body=%s", raceRec.Code, raceRec.Body.String())
	}
	raceErr, raceText := decodeMCPCallResult(t, raceRec.Body.Bytes())
	if !raceErr || strings.Contains(raceText, "gated-ok") || !strings.Contains(raceText, "lost terminal settlement ownership") {
		t.Fatalf("sweep-race loser must withhold success result: isErr=%t text=%q", raceErr, raceText)
	}

	// 7. Run Relay + Settler + Rollup against real PG + Redis + Kafka.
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

	// Wait until alice wallet is 5000 - 2000 = 3000 (4 succeeded calls), Redis pending == 0
	// (including p:sweep-tool-1 cleared ONLY via Outbox release event!), usage_daily has ext__lookup (4 calls, cost 2000).
	today := time.Now().UTC().Format("2006-01-02")
	deadline := time.Now().Add(20 * time.Second)
	for {
		snap, balErr := wallet.Balance(ctx, db, "alice")
		walNow, _ := rdb.HGetAll(ctx, admission.WalletKey("alice")).Result()
		usageResp := doReq("GET", "/admin/usage?consumer_id=alice&day="+today, adminToken, nil, "", 200)
		var usageList admin.UsageDailyList
		if err := json.Unmarshal(usageResp.Body.Bytes(), &usageList); err != nil {
			t.Fatal(err)
		}
		var unpub int64
		_ = db.Raw(`SELECT count(*) FROM capgate.outbox WHERE published_at IS NULL`).Scan(&unpub).Error

		if balErr == nil && snap.Balance == 3000 && walNow["balance"] == "3000" && walNow["pending"] == "0" &&
			unpub == 0 && len(usageList.Items) == 1 {
			item := usageList.Items[0]
			if item.Capability != "ext__lookup" || item.Calls != 4 || item.Cost != 2000 {
				t.Fatalf("unexpected remote tool usage_daily: %+v", item)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for MCP async settlement: snap=%+v wal=%+v usage=%s unpub=%d",
				snap, walNow, usageResp.Body.String(), unpub)
		}
		time.Sleep(50 * time.Millisecond)
	}

	// Verify wallet invariant and reconcile cleanliness.
	if bal, sum, ok, err := wallet.VerifyInvariant(ctx, db, "alice"); err != nil || !ok || bal != 3000 || sum != 3000 {
		t.Fatalf("wallet invariant failed: bal=%d sum=%d ok=%t err=%v", bal, sum, ok, err)
	}
	rep := decodeTenantResponse[admin.ReconcileReport](t, doReq("GET", "/admin/reconcile", adminToken, nil, "", 200))
	if !rep.Clean {
		t.Fatalf("reconcile not clean: %+v", rep)
	}

	// 8. Verify GET /admin/traces/{trace_id}: 4 requests (2 ok + 1 IsError + 1 timeout), each with 1 mcp attempt and mcp_tool observation, tool_cost == 1000.
	traceResp := doReq("GET", "/admin/traces/"+traceID+"?project_id=acme", adminToken, nil, "", 200)
	var detail observe.TraceDetail
	if err := json.Unmarshal(traceResp.Body.Bytes(), &detail); err != nil {
		t.Fatal(err)
	}
	if detail.Cost.TotalCost != 1000 || detail.Cost.ToolCost != 1000 || len(detail.Requests) != 4 {
		t.Fatalf("unexpected trace detail: cost=%+v len=%d body=%s", detail.Cost, len(detail.Requests), traceResp.Body.String())
	}
	for _, reqItem := range detail.Requests {
		if len(reqItem.Attempts) != 1 || reqItem.Attempts[0].UpstreamID != "ext" ||
			reqItem.Attempts[0].ProtocolOut == nil || *reqItem.Attempts[0].ProtocolOut != string(protocol.ProtocolMCP) {
			t.Fatalf("request %s attempts = %+v, want 1 mcp attempt", reqItem.ID, reqItem.Attempts)
		}
		if reqItem.Observation == nil || reqItem.Observation.Kind != observe.KindMCPTool || reqItem.Observation.MCPTool == nil {
			t.Fatalf("request %s missing mcp_tool observation: %+v", reqItem.ID, reqItem.Observation)
		}
		if reqItem.Observation.MCPTool.Upstream != "ext" {
			t.Fatalf("request %s mcp_tool upstream = %+v", reqItem.ID, reqItem.Observation.MCPTool)
		}
	}

	// 9. Verify bounded-cardinality Prometheus metrics on /metrics (upstream + status only).
	promRec := doReq("GET", "/metrics", "", nil, "", 200)
	prom := promRec.Body.String()
	for _, want := range []string{
		`capgate_mcp_tool_calls_total{status="ok",upstream="ext"} 4`,
		`capgate_mcp_tool_calls_total{status="upstream_failed",upstream="ext"} 3`,
		`capgate_mcp_tool_calls_total{status="abandoned",upstream="gated"} 1`,
		`capgate_mcp_tool_calls_total{status="client_canceled",upstream="gated"} 1`,
		`capgate_mcp_tool_duration_seconds_count{upstream="ext"} 7`,
	} {
		if !strings.Contains(prom, want) {
			t.Fatalf("metrics missing %q:\n%s", want, prom)
		}
	}

	workerCancel()
	for range 3 {
		select {
		case <-doneCh:
		case <-time.After(10 * time.Second):
			t.Fatal("worker goroutine did not exit cleanly")
		}
	}
}
