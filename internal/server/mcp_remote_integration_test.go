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
	"github.com/tsukisic/capgate/internal/wallet"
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
		MCPUpstreams: []config.MCPUpstream{{
			ID:      "ext",
			URL:     remote.URL,
			Timeout: 250 * time.Millisecond,
			Price:   &config.PriceConfig{Currency: "CNY", PerCall: new(int64(500))},
		}},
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
	doReq("POST", "/admin/plans", adminToken, nil, `{"id":"plan-mcp","project_id":"acme","name":"MCP","capabilities":{"ext__lookup":{},"ext__fail_tool":{},"ext__slow_tool":{}},"max_concurrency":4,"enforce_balance":true}`, 201)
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

	// Verify Redis before worker: ONLY the 2 succeeded calls (500 + 500 = 1000) remain pending;
	// IsError and timeout reservations are already cleared.
	walMap, err := rdb.HGetAll(ctx, admission.WalletKey("alice")).Result()
	if err != nil {
		t.Fatal(err)
	}
	if walMap["pending"] != "1000" || walMap["p:"+directRID] != "finalized:500" || walMap["p:"+viaCallToolRID] != "finalized:500" {
		t.Fatalf("unexpected redis wallet state before worker: %+v", walMap)
	}
	if _, leaked := walMap["p:"+errRID]; leaked {
		t.Fatalf("IsError call leaked pending entry: %+v", walMap)
	}
	if _, leaked := walMap["p:"+timeoutRID]; leaked {
		t.Fatalf("timeout call leaked pending entry: %+v", walMap)
	}

	// 6. Overdue running kind='tool' Sweep MUST release at zero cost & clear Redis pending.
	admitter := admission.New(rdb, db, cfg.Redis, m, log)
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
	sweepRes, err := accounting.SweepWithCutoffs(ctx, time.Time{}, time.Now().Add(-time.Minute))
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
	walAfterSweep, _ := rdb.HGetAll(ctx, admission.WalletKey("alice")).Result()
	if _, leaked := walAfterSweep["p:sweep-tool-1"]; leaked || walAfterSweep["pending"] != "1000" {
		t.Fatalf("overdue tool sweep must clear p:sweep-tool-1 at zero cost: %+v", walAfterSweep)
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

	// Wait until alice wallet is 5000 - 1000 = 4000, Redis pending == 0, usage_daily has ext__lookup (2 calls, cost 1000).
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

		if balErr == nil && snap.Balance == 4000 && walNow["balance"] == "4000" && walNow["pending"] == "0" &&
			unpub == 0 && len(usageList.Items) == 1 {
			item := usageList.Items[0]
			if item.Capability != "ext__lookup" || item.Calls != 2 || item.Cost != 1000 {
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
	if bal, sum, ok, err := wallet.VerifyInvariant(ctx, db, "alice"); err != nil || !ok || bal != 4000 || sum != 4000 {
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

	// 9. Verify Prometheus metrics on /metrics.
	promRec := doReq("GET", "/metrics", "", nil, "", 200)
	prom := promRec.Body.String()
	for _, want := range []string{
		`capgate_mcp_tool_calls_total{status="ok",tool="lookup",upstream="ext"} 2`,
		`capgate_mcp_tool_calls_total{status="upstream_failed",tool="fail_tool",upstream="ext"} 1`,
		`capgate_mcp_tool_calls_total{status="upstream_failed",tool="slow_tool",upstream="ext"} 1`,
		`capgate_mcp_tool_duration_seconds_count{tool="lookup",upstream="ext"} 2`,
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
