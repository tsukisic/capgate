package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/tsukisic/capgate/internal/call"
	"github.com/tsukisic/capgate/internal/config"
	"github.com/tsukisic/capgate/internal/entitlement"
	"github.com/tsukisic/capgate/internal/identity"
	"github.com/tsukisic/capgate/internal/mcproxy"
	"github.com/tsukisic/capgate/internal/metrics"
)

func newTestRemoteMCPServer(t *testing.T, register func(*mcp.Server), wrap func(http.Handler) http.Handler) *httptest.Server {
	t.Helper()
	h := mcp.NewStreamableHTTPHandler(func(_ *http.Request) *mcp.Server {
		srv := mcp.NewServer(&mcp.Implementation{Name: "remote-fixture"}, &mcp.ServerOptions{
			Logger: slog.New(slog.DiscardHandler),
		})
		if register != nil {
			register(srv)
		}
		return srv
	}, &mcp.StreamableHTTPOptions{
		Stateless:                    true,
		JSONResponse:                 true,
		PropagateRequestCancellation: true,
		Logger:                       slog.New(slog.DiscardHandler),
	})
	var handler http.Handler = h
	if wrap != nil {
		handler = wrap(h)
	}
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)
	return srv
}

func decodeMCPCallResult(t *testing.T, body []byte) (isError bool, text string) {
	t.Helper()
	var resp struct {
		Result struct {
			IsError bool                    `json:"isError"`
			Content []struct{ Text string } `json:"content"`
		} `json:"result"`
		Error *jsonrpc.Error `json:"error"`
	}
	if err := json.Unmarshal(body, &resp); err != nil {
		t.Fatalf("unmarshal tools/call: %v (%s)", err, body)
	}
	if resp.Error != nil {
		t.Fatalf("unexpected JSON-RPC error: %+v (%s)", resp.Error, body)
	}
	if len(resp.Result.Content) > 0 {
		text = resp.Result.Content[0].Text
	}
	return resp.Result.IsError, text
}

func scrapeMetrics(t *testing.T, m *metrics.Metrics) string {
	t.Helper()
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	m.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("/metrics status=%d", rec.Code)
	}
	return rec.Body.String()
}

func TestMCPRemoteAggregationTenantIsolationAndDegradation(t *testing.T) {
	var alphaAuth, alphaTrace atomic.Value
	alpha := newTestRemoteMCPServer(t, func(s *mcp.Server) {
		s.AddTool(&mcp.Tool{
			Name:        "zeta",
			Description: "Zeta tool on alpha.",
			InputSchema: json.RawMessage(`{"type":"object","properties":{"msg":{"type":"string"}}}`),
		}, func(_ context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "alpha-zeta:" + string(req.Params.Arguments)}}}, nil
		})
		s.AddTool(&mcp.Tool{
			Name:        "echo",
			Description: "Echo tool on alpha.",
			InputSchema: json.RawMessage(`{"type":"object","properties":{"msg":{"type":"string"}}}`),
		}, func(_ context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "alpha-echo:" + string(req.Params.Arguments)}}}, nil
		})
	}, func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			alphaAuth.Store(r.Header.Get("Authorization"))
			alphaTrace.Store(r.Header.Get("X-Trace-Id"))
			next.ServeHTTP(w, r)
		})
	})

	beta := newTestRemoteMCPServer(t, func(s *mcp.Server) {
		s.AddTool(&mcp.Tool{
			Name:        "secret",
			Description: "Secret tool on beta.",
			InputSchema: json.RawMessage(`{"type":"object"}`),
		}, func(_ context.Context, _ *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "beta-secret"}}}, nil
		})
	}, nil)

	broken := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	t.Cleanup(broken.Close)

	t.Setenv("TEST_ALPHA_MCP_KEY", "alpha-upstream-secret")
	log := slog.New(slog.DiscardHandler)
	mgr := mcproxy.New([]config.MCPUpstream{
		{ID: "alpha", URL: alpha.URL, APIKeyEnv: "TEST_ALPHA_MCP_KEY", Timeout: 2 * time.Second},
		{ID: "beta", URL: beta.URL, Timeout: 2 * time.Second},
		{ID: "broken", URL: broken.URL, Timeout: 2 * time.Second},
	}, log)
	t.Cleanup(mgr.Close)

	readPrefix := "docs/"
	readGrant := entitlement.Grant{Mode: entitlement.Read, Prefix: &readPrefix}
	resolver := staticEntitlementResolver{
		consumers: map[string]struct {
			principal identity.Principal
			snapshot  *entitlement.Snapshot
		}{
			"tenant-a": {
				principal: identity.Principal{ProjectID: "p1", ConsumerID: "c-a", CallerID: "c-a"},
				snapshot:  testEntitlementSnapshot("c-a", 4, []string{listKnowledge, "alpha__echo", "alpha__zeta", "broken__down"}, readGrant),
			},
			"tenant-b": {
				principal: identity.Principal{ProjectID: "p2", ConsumerID: "c-b", CallerID: "c-b"},
				snapshot:  testEntitlementSnapshot("c-b", 4, []string{"beta__secret"}),
			},
		},
	}

	m := metrics.New()
	router := New(log, nil)
	mcpGroup := router.Group("/mcp", Authenticate(resolver), resolver.Middleware())
	registerMCPWithOptions(mcpGroup, nil, nil, log, mcpOptions{
		metrics:           m,
		mcpManager:        mgr,
		onDemandThreshold: 10,
	})

	post := func(token, traceID, body string) *httptest.ResponseRecorder {
		t.Helper()
		req := mcpPost(t.Context(), "/mcp", "2025-11-25", body)
		req.Header.Set("Authorization", "Bearer "+token)
		if traceID != "" {
			req.Header.Set("X-Trace-Id", traceID)
		}
		return serveKB(t, router, req, http.StatusOK)
	}

	listToolNames := func(token string) []string {
		t.Helper()
		rec := post(token, "", `{"jsonrpc":"2.0","id":1,"method":"tools/list","params":{}}`)
		var resp struct {
			Result mcp.ListToolsResult `json:"result"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatal(err)
		}
		out := make([]string, 0, len(resp.Result.Tools))
		for _, tool := range resp.Result.Tools {
			out = append(out, tool.Name)
		}
		return out
	}

	// Tenant A sees its KB tool + sorted alpha tools; broken upstream degrades without blocking KB or alpha; beta is invisible.
	if got := listToolNames("tenant-a"); !slices.Equal(got, []string{listKnowledge, "alpha__echo", "alpha__zeta"}) {
		t.Fatalf("tenant-a tools/list = %v, want [list_knowledge alpha__echo alpha__zeta]", got)
	}
	// Tenant B sees only beta__secret (no KB grant needed for remote MCP tools).
	if got := listToolNames("tenant-b"); !slices.Equal(got, []string{"beta__secret"}) {
		t.Fatalf("tenant-b tools/list = %v, want [beta__secret]", got)
	}

	// Tenant A executes alpha__echo: upstream receives ONLY its configured API key and X-Trace-Id, never tenant-a token.
	rec := post("tenant-a", "trace-alpha-1", `{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"alpha__echo","arguments":{"msg":"hello"}}}`)
	isErr, text := decodeMCPCallResult(t, rec.Body.Bytes())
	if isErr || !strings.Contains(text, "alpha-echo:") {
		t.Fatalf("alpha__echo failed: isErr=%t text=%q", isErr, text)
	}
	if got := alphaAuth.Load(); got != "Bearer alpha-upstream-secret" {
		t.Fatalf("upstream auth = %v, want Bearer alpha-upstream-secret", got)
	}
	if got := alphaTrace.Load(); got != "trace-alpha-1" {
		t.Fatalf("upstream X-Trace-Id = %v, want trace-alpha-1", got)
	}

	// Cross-tenant probing: calling configured beta__secret vs non-existent ghost__tool returns the exact same error.
	recBeta := post("tenant-a", "", `{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"beta__secret","arguments":{}}}`)
	isErrBeta, textBeta := decodeMCPCallResult(t, recBeta.Body.Bytes())
	recGhost := post("tenant-a", "", `{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"ghost__tool","arguments":{}}}`)
	isErrGhost, textGhost := decodeMCPCallResult(t, recGhost.Body.Bytes())
	if !isErrBeta || !isErrGhost || textBeta != textGhost || !strings.Contains(textBeta, "not allowed") {
		t.Fatalf("cross-tenant probing mismatch: beta=(%t,%q) ghost=(%t,%q)", isErrBeta, textBeta, isErrGhost, textGhost)
	}

	// Prometheus metrics recorded ONLY for authorized configured remote tools (never beta or ghost),
	// with bounded cardinality (upstream + status only).
	prom := scrapeMetrics(t, m)
	if !strings.Contains(prom, `capgate_mcp_tool_calls_total{status="ok",upstream="alpha"} 1`) {
		t.Fatalf("missing alpha counter in metrics:\n%s", prom)
	}
	if !strings.Contains(prom, `capgate_mcp_tool_duration_seconds_count{upstream="alpha"} 1`) {
		t.Fatalf("missing alpha duration histogram in metrics:\n%s", prom)
	}
	if strings.Contains(prom, `upstream="beta"`) || strings.Contains(prom, `upstream="ghost"`) {
		t.Fatalf("unauthorized tools must never emit Prometheus metrics:\n%s", prom)
	}
}

func TestMCPRemoteStatefulNeedsInputOversizeAndNoReplay(t *testing.T) {
	// 1. Stateful peer returns Mcp-Session-Id.
	stateful := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Mcp-Session-Id", "sess-xyz")
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":"2025-11-25","capabilities":{},"serverInfo":{"name":"s","version":"1"}}}`)
	}))
	t.Cleanup(stateful.Close)

	// 2. Interactive peer returns inputRequired (NeedsInput() == true).
	interactive := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		var req struct {
			ID     any    `json:"id"`
			Method string `json:"method"`
		}
		_ = json.Unmarshal(body, &req)
		w.Header().Set("Content-Type", "application/json")
		idJSON, _ := json.Marshal(req.ID)
		switch req.Method {
		case "initialize":
			_, _ = fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%s,"result":{"protocolVersion":"2025-11-25","capabilities":{"tools":{}},"serverInfo":{"name":"inter","version":"1"}}}`, idJSON)
		case "notifications/initialized":
			w.WriteHeader(http.StatusAccepted)
		case "tools/call":
			_, _ = fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%s,"result":{"resultType":"input_required","inputRequests":{"r1":{"method":"elicitation/create","params":{"message":"confirm?"}}},"requestState":"st-1"}}`, idJSON)
		default:
			w.WriteHeader(http.StatusBadRequest)
		}
	}))
	t.Cleanup(interactive.Close)

	// 3. Oversize + flaky timeout peer (verifies zero auto-replay & session rebuild).
	var flakyCalls atomic.Int32
	flaky := newTestRemoteMCPServer(t, func(s *mcp.Server) {
		s.AddTool(&mcp.Tool{
			Name:        "big",
			InputSchema: json.RawMessage(`{"type":"object"}`),
		}, func(_ context.Context, _ *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: strings.Repeat("x", 512)}}}, nil
		})
		s.AddTool(&mcp.Tool{
			Name:        "slow",
			InputSchema: json.RawMessage(`{"type":"object"}`),
		}, func(ctx context.Context, _ *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			n := flakyCalls.Add(1)
			if n == 1 {
				select {
				case <-time.After(500 * time.Millisecond):
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			}
			return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: fmt.Sprintf("done-%d", n)}}}, nil
		})
	}, nil)

	log := slog.New(slog.DiscardHandler)
	mgr := mcproxy.New([]config.MCPUpstream{
		{ID: "stateful", URL: stateful.URL, Timeout: 2 * time.Second},
		{ID: "inter", URL: interactive.URL, Timeout: 2 * time.Second},
		{ID: "flaky", URL: flaky.URL, Timeout: 120 * time.Millisecond, MaxResponseBytes: 256},
	}, log)
	t.Cleanup(mgr.Close)

	m := metrics.New()
	router := New(log, nil)
	mcpGroup := router.Group("/mcp", Authenticate(testStaticResolver{StaticToken: "door"}))
	registerMCPWithOptions(mcpGroup, nil, nil, log, mcpOptions{
		metrics:           m,
		mcpManager:        mgr,
		onDemandThreshold: 10,
	})

	callTool := func(name string) (bool, string) {
		t.Helper()
		body := fmt.Sprintf(`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":%q,"arguments":{}}}`, name)
		rec := serveKB(t, router, mcpPost(t.Context(), "/mcp", "2025-11-25", body), http.StatusOK)
		return decodeMCPCallResult(t, rec.Body.Bytes())
	}

	if isErr, text := callTool("stateful__ping"); !isErr || !strings.Contains(text, "stateful") {
		t.Fatalf("stateful peer: isErr=%t text=%q", isErr, text)
	}
	if isErr, text := callTool("inter__ask"); !isErr || !strings.Contains(text, "interactive input") {
		t.Fatalf("NeedsInput peer: isErr=%t text=%q", isErr, text)
	}
	if isErr, text := callTool("flaky__big"); !isErr || !strings.Contains(text, "max_response_bytes") {
		t.Fatalf("oversize peer: isErr=%t text=%q", isErr, text)
	}

	// Timeout must NOT auto-replay; next call rebuilds session and succeeds.
	if isErr, text := callTool("flaky__slow"); !isErr || !strings.Contains(text, "timed out") {
		t.Fatalf("first slow call: isErr=%t text=%q", isErr, text)
	}
	if got := flakyCalls.Load(); got != 1 {
		t.Fatalf("expected zero auto-replay (1 call), got %d", got)
	}
	if isErr, text := callTool("flaky__slow"); isErr || text != "done-2" {
		t.Fatalf("second slow call after session rebuild: isErr=%t text=%q", isErr, text)
	}
	if got := flakyCalls.Load(); got != 2 {
		t.Fatalf("expected 2 total calls, got %d", got)
	}
}

func TestMCPOnDemandLazyLoadingAndFindCallTools(t *testing.T) {
	alpha := newTestRemoteMCPServer(t, func(s *mcp.Server) {
		tools := []struct{ name, desc string }{
			{"create_issue", "Create a new bug issue in the tracker. Supports labels and assignees."},
			{"close_issue", "Close an existing issue by ID."},
			{"list_repos", "List repositories available in the workspace."},
			{"deploy_service", "Deploy a service build to staging or production."},
		}
		for _, item := range tools {
			s.AddTool(&mcp.Tool{
				Name:        item.name,
				Description: item.desc,
				InputSchema: json.RawMessage(`{"type":"object","properties":{"id":{"type":"string"}}}`),
			}, func(_ context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
				return &mcp.CallToolResult{
					Content: []mcp.Content{&mcp.TextContent{Text: item.name + ":" + string(req.Params.Arguments)}},
				}, nil
			})
		}
	}, nil)

	beta := newTestRemoteMCPServer(t, func(s *mcp.Server) {
		for i := range 22 {
			name := fmt.Sprintf("search_metric_%02d", i)
			s.AddTool(&mcp.Tool{
				Name:        name,
				Description: fmt.Sprintf("Search metric series %02d in telemetry store. Extra details.", i),
				InputSchema: json.RawMessage(`{"type":"object","properties":{"metric":{"type":"string"}}}`),
			}, func(_ context.Context, _ *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
				return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: name + ":ok"}}}, nil
			})
		}
		s.AddTool(&mcp.Tool{
			Name:        "private_admin",
			Description: "Private beta admin tool.",
			InputSchema: json.RawMessage(`{"type":"object"}`),
		}, func(_ context.Context, _ *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "admin-ok"}}}, nil
		})
	}, nil)

	log := slog.New(slog.DiscardHandler)
	mgr := mcproxy.New([]config.MCPUpstream{
		{ID: "alpha", URL: alpha.URL, Timeout: 2 * time.Second},
		{ID: "beta", URL: beta.URL, Timeout: 2 * time.Second},
	}, log)
	t.Cleanup(mgr.Close)

	readPrefix := "docs/"
	readGrant := entitlement.Grant{Mode: entitlement.Read, Prefix: &readPrefix}

	largeCaps := []string{listKnowledge, "alpha__create_issue", "alpha__close_issue", "alpha__list_repos", "alpha__deploy_service"}
	for i := range 22 {
		largeCaps = append(largeCaps, fmt.Sprintf("beta__search_metric_%02d", i))
	}

	resolver := staticEntitlementResolver{
		consumers: map[string]struct {
			principal identity.Principal
			snapshot  *entitlement.Snapshot
		}{
			"large": {
				principal: identity.Principal{ProjectID: "p1", ConsumerID: "c-large", CallerID: "c-large"},
				snapshot:  testEntitlementSnapshot("c-large", 2, largeCaps, readGrant),
			},
			"small": {
				principal: identity.Principal{ProjectID: "p1", ConsumerID: "c-small", CallerID: "c-small"},
				snapshot:  testEntitlementSnapshot("c-small", 2, []string{listKnowledge, "alpha__create_issue", "alpha__close_issue"}, readGrant),
			},
			"kb-only": {
				principal: identity.Principal{ProjectID: "p1", ConsumerID: "c-kb", CallerID: "c-kb"},
				snapshot:  testEntitlementSnapshot("c-kb", 2, []string{listKnowledge}, readGrant),
			},
		},
	}

	// Saturated slots spy proves find_tools acquires ZERO slots (and nil accounting proves ZERO ledger writes).
	saturatedSlots := &spyConsumerSlots{allow: false}
	router := New(log, nil)
	mcpGroup := router.Group("/mcp", Authenticate(resolver), resolver.Middleware())
	registerMCPWithOptions(mcpGroup, nil, nil, log, mcpOptions{
		slots:             saturatedSlots,
		mcpManager:        mgr,
		onDemandThreshold: 3,
	})

	post := func(token, exposure, body string, wantStatus int) *httptest.ResponseRecorder {
		t.Helper()
		req := mcpPost(t.Context(), "/mcp", "2025-11-25", body)
		req.Header.Set("Authorization", "Bearer "+token)
		if exposure != "" {
			req.Header.Set(mcpExposureHeader, exposure)
		}
		return serveKB(t, router, req, wantStatus)
	}

	listTools := func(token, exposure string) []*mcp.Tool {
		t.Helper()
		rec := post(token, exposure, `{"jsonrpc":"2.0","id":1,"method":"tools/list","params":{}}`, http.StatusOK)
		var resp struct {
			Result mcp.ListToolsResult `json:"result"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatal(err)
		}
		return resp.Result.Tools
	}

	toolNames := func(ts []*mcp.Tool) []string {
		out := make([]string, len(ts))
		for i, tool := range ts {
			out[i] = tool.Name
		}
		return out
	}

	// 1. Invalid X-MCP-Exposure header returns HTTP 400.
	post("large", "invalid-mode", `{"jsonrpc":"2.0","id":1,"method":"tools/list","params":{}}`, http.StatusBadRequest)

	// 2. Auto-defer when authorized remote tools (26) > threshold (3): KB tool + find_tools + call_tool.
	largeDeferred := listTools("large", "")
	if got := toolNames(largeDeferred); !slices.Equal(got, []string{listKnowledge, findToolsName, callToolName}) {
		t.Fatalf("large auto-deferred tools = %v", got)
	}
	// find_tools description is bounded <= 1200 runes and NEVER leaks unauthorized beta__private_admin.
	findDesc := largeDeferred[1].Description
	if utf8.RuneCountInString(findDesc) > findDescriptionMaxRunes {
		t.Fatalf("find_tools description too long: %d runes", utf8.RuneCountInString(findDesc))
	}
	if !strings.Contains(findDesc, "alpha") || !strings.Contains(findDesc, "beta") || strings.Contains(findDesc, "private_admin") {
		t.Fatalf("unexpected find_tools description: %q", findDesc)
	}

	// 3. X-MCP-Exposure: full overrides auto-defer and lists all 26 remote tools + 1 KB tool.
	largeFull := listTools("large", "FULL")
	if len(largeFull) != 27 {
		t.Fatalf("large full tools len = %d, want 27", len(largeFull))
	}

	// 4. Small consumer (2 remote tools <= threshold 3): direct by default, deferred when X-MCP-Exposure: deferred.
	if got := toolNames(listTools("small", "")); !slices.Equal(got, []string{listKnowledge, "alpha__close_issue", "alpha__create_issue"}) {
		t.Fatalf("small default tools = %v", got)
	}
	smallDeferred := listTools("small", "deferred")
	if got := toolNames(smallDeferred); !slices.Equal(got, []string{listKnowledge, findToolsName, callToolName}) {
		t.Fatalf("small deferred tools = %v", got)
	}
	// Small consumer's find_tools description MUST NOT leak beta!
	if strings.Contains(smallDeferred[1].Description, "beta") {
		t.Fatalf("small tenant find_tools description leaked beta: %q", smallDeferred[1].Description)
	}

	// 5. KB-only consumer sees only KB tool even with X-MCP-Exposure: deferred.
	if got := toolNames(listTools("kb-only", "deferred")); !slices.Equal(got, []string{listKnowledge}) {
		t.Fatalf("kb-only tools = %v, want [%s]", got, listKnowledge)
	}

	// 6. Dynamic initialize Instructions reflect full vs deferred vs KB-only.
	getInstructions := func(token, exposure string) string {
		t.Helper()
		rec := post(token, exposure, `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-11-25","capabilities":{},"clientInfo":{"name":"t","version":"1"}}}`, http.StatusOK)
		var resp struct {
			Result mcp.InitializeResult `json:"result"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatal(err)
		}
		return resp.Result.Instructions
	}
	if ins := getInstructions("large", ""); !strings.Contains(ins, findToolsName) || !strings.Contains(ins, callToolName) {
		t.Fatalf("deferred instructions missing find_tools/call_tool: %q", ins)
	}
	if ins := getInstructions("small", ""); strings.Contains(ins, findToolsName) || !strings.Contains(ins, "<upstream_id>__<tool>") {
		t.Fatalf("full-mode remote instructions unexpected: %q", ins)
	}
	if ins := getInstructions("kb-only", ""); ins != mcpServerInstructions {
		t.Fatalf("kb-only instructions should remain unchanged: %q", ins)
	}

	// 7. find_tools executes with ZERO consumer slots & ZERO ledger rows:
	//    - empty query lists all authorized tools
	//    - query scoring ranks exact/name match first, top 5 full specs + next 15 summaries
	//    - upstream filter works and never leaks unauthorized upstreams
	//    - kb-only consumer rejected
	rec := post("small", "", `{"jsonrpc":"2.0","id":10,"method":"tools/call","params":{"name":"find_tools","arguments":{}}}`, http.StatusOK)
	isErr, text := decodeMCPCallResult(t, rec.Body.Bytes())
	if isErr || !strings.Contains(text, "alpha__create_issue") || !strings.Contains(text, "alpha__close_issue") || strings.Contains(text, "beta__") {
		t.Fatalf("small empty find_tools: isErr=%t text=%q", isErr, text)
	}
	rec = post("small", "", `{"jsonrpc":"2.0","id":11,"method":"tools/call","params":{"name":"find_tools","arguments":{"query":"create_issue"}}}`, http.StatusOK)
	isErr, text = decodeMCPCallResult(t, rec.Body.Bytes())
	if isErr || !strings.Contains(text, `"name": "alpha__create_issue"`) || !strings.Contains(text, `"inputSchema"`) {
		t.Fatalf("small query find_tools: isErr=%t text=%q", isErr, text)
	}
	// Exact/whole query match alpha__create_issue must outrank alpha__close_issue.
	if strings.Index(text, "alpha__create_issue") > strings.Index(text, "alpha__close_issue") {
		t.Fatalf("expected alpha__create_issue ranked before alpha__close_issue:\n%s", text)
	}
	// Large query matching 22 beta tools: top 5 full specs + next 15 summaries (total 20, omitting 20 & 21).
	rec = post("large", "", `{"jsonrpc":"2.0","id":12,"method":"tools/call","params":{"name":"find_tools","arguments":{"query":"search_metric","upstream":"beta"}}}`, http.StatusOK)
	isErr, text = decodeMCPCallResult(t, rec.Body.Bytes())
	if isErr || !strings.Contains(text, `"name": "beta__search_metric_00"`) || !strings.Contains(text, `"name": "beta__search_metric_04"`) ||
		strings.Contains(text, `"name": "beta__search_metric_05"`) || !strings.Contains(text, "- beta__search_metric_05:") ||
		!strings.Contains(text, "- beta__search_metric_19:") || strings.Contains(text, "beta__search_metric_20") ||
		strings.Contains(text, "private_admin") {
		t.Fatalf("large paginated find_tools output mismatch:\n%s", text)
	}
	// Unauthorized upstream filter for small tenant.
	rec = post("small", "", `{"jsonrpc":"2.0","id":13,"method":"tools/call","params":{"name":"find_tools","arguments":{"upstream":"beta"}}}`, http.StatusOK)
	if isErr, text = decodeMCPCallResult(t, rec.Body.Bytes()); !isErr || !strings.Contains(text, "No authorized remote MCP tools") {
		t.Fatalf("small upstream=beta should fail cleanly: isErr=%t text=%q", isErr, text)
	}
	// KB-only tenant calling find_tools is rejected.
	rec = post("kb-only", "", `{"jsonrpc":"2.0","id":14,"method":"tools/call","params":{"name":"find_tools","arguments":{}}}`, http.StatusOK)
	if isErr, text = decodeMCPCallResult(t, rec.Body.Bytes()); !isErr || !strings.Contains(text, "not allowed") {
		t.Fatalf("kb-only find_tools should be rejected: isErr=%t text=%q", isErr, text)
	}
	// Verify ZERO slots acquired by all find_tools calls AND invalid/unauthorized call_tool calls.
	for _, badCall := range []string{
		`{"jsonrpc":"2.0","id":15,"method":"tools/call","params":{"name":"call_tool","arguments":{"name":"list_knowledge"}}}`,
		`{"jsonrpc":"2.0","id":16,"method":"tools/call","params":{"name":"call_tool","arguments":{"name":"find_tools"}}}`,
		`{"jsonrpc":"2.0","id":17,"method":"tools/call","params":{"name":"call_tool","arguments":{"name":"alpha__create_issue","arguments":[1,2]}}}`,
		`{"jsonrpc":"2.0","id":18,"method":"tools/call","params":{"name":"call_tool","arguments":{"name":"beta__private_admin","arguments":{}}}}`,
	} {
		rec = post("large", "", badCall, http.StatusOK)
		if isErr, _ := decodeMCPCallResult(t, rec.Body.Bytes()); !isErr {
			t.Fatalf("expected error for %s, got: %s", badCall, rec.Body.String())
		}
	}
	if got := saturatedSlots.acquireCalls.Load(); got != 0 {
		t.Fatalf("find_tools and rejected call_tool acquired %d slots, want 0", got)
	}

	// 8. Test call_tool (with stringified args) AND direct <upstream>__<tool> in deferred mode with allowing slots.
	allowSlots := &spyConsumerSlots{allow: true}
	routerAllow := New(log, nil)
	mcpAllow := routerAllow.Group("/mcp", Authenticate(resolver), resolver.Middleware())
	registerMCPWithOptions(mcpAllow, nil, nil, log, mcpOptions{
		slots:             allowSlots,
		mcpManager:        mgr,
		onDemandThreshold: 3,
	})
	postAllow := func(token, exposure, body string) (bool, string) {
		t.Helper()
		req := mcpPost(t.Context(), "/mcp", "2025-11-25", body)
		req.Header.Set("Authorization", "Bearer "+token)
		if exposure != "" {
			req.Header.Set(mcpExposureHeader, exposure)
		}
		rec := serveKB(t, routerAllow, req, http.StatusOK)
		return decodeMCPCallResult(t, rec.Body.Bytes())
	}

	// call_tool with stringified JSON object arguments in deferred mode.
	isErr, text = postAllow("large", "deferred", `{"jsonrpc":"2.0","id":20,"method":"tools/call","params":{"name":"call_tool","arguments":{"name":"alpha__create_issue","arguments":"{\"id\":\"42\"}"}}}`)
	if isErr || text != `create_issue:{"id":"42"}` {
		t.Fatalf("call_tool stringified args: isErr=%t text=%q", isErr, text)
	}
	// Direct <upstream>__<tool> call STILL works in deferred mode.
	isErr, text = postAllow("large", "deferred", `{"jsonrpc":"2.0","id":21,"method":"tools/call","params":{"name":"alpha__close_issue","arguments":{"id":"42"}}}`)
	if isErr || text != `close_issue:{"id":"42"}` {
		t.Fatalf("direct call in deferred mode: isErr=%t text=%q", isErr, text)
	}
	if got := allowSlots.acquireCalls.Load(); got != 2 {
		t.Fatalf("expected exactly 2 consumer slot acquisitions (once per remote call), got %d", got)
	}

	// 9. on_demand_threshold: 0 disables automatic deferral even for 26 tools.
	routerZero := New(log, nil)
	mcpZero := routerZero.Group("/mcp", Authenticate(resolver), resolver.Middleware())
	registerMCPWithOptions(mcpZero, nil, nil, log, mcpOptions{
		mcpManager:        mgr,
		onDemandThreshold: 0,
	})
	req := mcpPost(t.Context(), "/mcp", "2025-11-25", `{"jsonrpc":"2.0","id":1,"method":"tools/list","params":{}}`)
	req.Header.Set("Authorization", "Bearer large")
	rec = serveKB(t, routerZero, req, http.StatusOK)
	var listResp struct {
		Result mcp.ListToolsResult `json:"result"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &listResp); err != nil {
		t.Fatal(err)
	}
	if len(listResp.Result.Tools) != 27 {
		t.Fatalf("threshold=0 should list all 27 tools directly, got %d", len(listResp.Result.Tools))
	}
}

func TestMCPRemoteDiscoverySkipsUnauthorizedHungUpstreamAndPropagatesLegacyCancel(t *testing.T) {
	// 1. Verify discovery for a tenant authorized ONLY on alpha never queries or waits on hung beta,
	//    and leading-underscore remote tools (_lookup) split unambiguously on alpha___lookup.
	var betaHits atomic.Int32
	hungBeta := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		betaHits.Add(1)
		select {
		case <-time.After(5 * time.Second):
			w.WriteHeader(http.StatusGatewayTimeout)
		case <-r.Context().Done():
		}
	}))
	t.Cleanup(hungBeta.Close)

	started := make(chan struct{}, 1)
	canceled := make(chan struct{}, 1)
	alpha := newTestRemoteMCPServer(t, func(s *mcp.Server) {
		s.AddTool(&mcp.Tool{
			Name:        "_lookup",
			Description: "Leading underscore remote tool.",
			InputSchema: json.RawMessage(`{"type":"object"}`),
		}, func(_ context.Context, _ *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "leading-underscore-ok"}}}, nil
		})
		s.AddTool(&mcp.Tool{
			Name:        "block",
			Description: "Blocks until context cancellation.",
			InputSchema: json.RawMessage(`{"type":"object"}`),
		}, func(ctx context.Context, _ *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			select {
			case started <- struct{}{}:
			default:
			}
			select {
			case <-ctx.Done():
				select {
				case canceled <- struct{}{}:
				default:
				}
				return nil, ctx.Err()
			case <-time.After(5 * time.Second):
				return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "late"}}}, nil
			}
		})
	}, nil)

	log := slog.New(slog.DiscardHandler)
	mgr := mcproxy.New([]config.MCPUpstream{
		{ID: "alpha", URL: alpha.URL, Timeout: 4 * time.Second},
		{ID: "beta", URL: hungBeta.URL, Timeout: 4 * time.Second},
	}, log)
	t.Cleanup(mgr.Close)

	resolver := staticEntitlementResolver{
		consumers: map[string]struct {
			principal identity.Principal
			snapshot  *entitlement.Snapshot
		}{
			"alpha-only": {
				principal: identity.Principal{ProjectID: "p1", ConsumerID: "c1", CallerID: "c1"},
				snapshot:  testEntitlementSnapshot("c1", 4, []string{"alpha___lookup", "alpha__block"}),
			},
		},
	}

	m := metrics.New()
	router := New(log, nil)
	mcpGroup := router.Group("/mcp", Authenticate(resolver), resolver.Middleware())
	registerMCPWithOptions(mcpGroup, nil, nil, log, mcpOptions{
		metrics:           m,
		mcpManager:        mgr,
		onDemandThreshold: 10,
	})

	start := time.Now()
	listReq := mcpPost(t.Context(), "/mcp", "2025-11-25", `{"jsonrpc":"2.0","id":1,"method":"tools/list","params":{}}`)
	listReq.Header.Set("Authorization", "Bearer alpha-only")
	rec := serveKB(t, router, listReq, http.StatusOK)
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("tools/list waited %v for unauthorized hung beta upstream", elapsed)
	}
	if betaHits.Load() != 0 {
		t.Fatalf("unauthorized beta upstream received %d requests, want 0", betaHits.Load())
	}
	var listResp struct {
		Result mcp.ListToolsResult `json:"result"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &listResp); err != nil {
		t.Fatal(err)
	}
	if len(listResp.Result.Tools) != 2 || listResp.Result.Tools[0].Name != "alpha___lookup" {
		t.Fatalf("unexpected tools: %+v", listResp.Result.Tools)
	}

	// Leading-underscore tool invokes cleanly via direct call and call_tool.
	for _, body := range []string{
		`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"alpha___lookup","arguments":{}}}`,
		`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"call_tool","arguments":{"name":"alpha___lookup","arguments":{}}}}`,
	} {
		req := mcpPost(t.Context(), "/mcp", "2025-11-25", body)
		req.Header.Set("Authorization", "Bearer alpha-only")
		r := serveKB(t, router, req, http.StatusOK)
		if isErr, text := decodeMCPCallResult(t, r.Body.Bytes()); isErr || text != "leading-underscore-ok" {
			t.Fatalf("leading underscore call failed: isErr=%t text=%q", isErr, text)
		}
	}

	// 2. Real HTTP disconnect on legacy protocol 2025-11-25 must cancel the in-flight upstream call promptly.
	gw := httptest.NewServer(router)
	t.Cleanup(gw.Close)

	reqCtx, cancelReq := context.WithCancel(t.Context())
	httpReq, err := http.NewRequestWithContext(reqCtx, http.MethodPost, gw.URL+"/mcp", strings.NewReader(`{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"alpha__block","arguments":{}}}`))
	if err != nil {
		t.Fatal(err)
	}
	httpReq.Header.Set("Authorization", "Bearer alpha-only")
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("Accept", "application/json, text/event-stream")
	httpReq.Header.Set("MCP-Protocol-Version", "2025-11-25")

	errCh := make(chan error, 1)
	go func() {
		resp, reqErr := gw.Client().Do(httpReq)
		if resp != nil {
			_ = resp.Body.Close()
		}
		errCh <- reqErr
	}()

	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("upstream alpha__block did not start")
	}
	cancelReq()

	select {
	case <-canceled:
	case <-time.After(time.Second):
		t.Fatal("legacy 2025-11-25 HTTP disconnect did not propagate cancellation to remote MCP upstream")
	}
	if reqErr := <-errCh; !errors.Is(reqErr, context.Canceled) {
		t.Fatalf("client err = %v, want context.Canceled", reqErr)
	}
}

func TestClassifyRemoteToolCallChecksRawHTTPContextSynchronously(t *testing.T) {
	// Even if merged parentCtx has not yet observed cancellation from context.AfterFunc,
	// a canceled or expired raw HTTP context MUST prevent classifying an upstream result as succeeded.
	okRes := mcproxy.CallResult{
		Dispatched: true,
		Result:     &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "ok"}}},
	}

	canceledHTTP, cancel := context.WithCancel(t.Context())
	cancel()
	status, res := classifyRemoteToolCall(context.Background(), canceledHTTP, "alpha", "lookup", okRes, nil)
	if status != call.StatusClientCanceled || res == nil || !res.IsError {
		t.Fatalf("canceled raw HTTP ctx: status=%s res=%+v, want client_canceled error", status, res)
	}

	expiredHTTP, expireCancel := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
	defer expireCancel()
	status, res = classifyRemoteToolCall(context.Background(), expiredHTTP, "alpha", "lookup", okRes, nil)
	if status != call.StatusRequestTimeout || res == nil || !res.IsError {
		t.Fatalf("expired raw HTTP ctx: status=%s res=%+v, want request_timeout error", status, res)
	}
}
