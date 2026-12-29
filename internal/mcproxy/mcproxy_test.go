package mcproxy

import (
	"bytes"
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
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/tsukisic/capgate/internal/config"
)

func newStatelessMCPServer(t *testing.T, register func(*mcp.Server), wrap func(http.Handler) http.Handler) *httptest.Server {
	t.Helper()
	h := mcp.NewStreamableHTTPHandler(func(_ *http.Request) *mcp.Server {
		srv := mcp.NewServer(&mcp.Implementation{Name: "remote-test"}, &mcp.ServerOptions{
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

func TestPaginatedListToolsCacheAndPartialDegradation(t *testing.T) {
	t.Parallel()
	var pageCalls atomic.Int32
	// Manual stateless JSON-RPC server to control exact NextCursor pagination across 3 pages.
	paginated := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		var req struct {
			ID     any             `json:"id"`
			Method string          `json:"method"`
			Params json.RawMessage `json:"params"`
		}
		_ = json.Unmarshal(body, &req)
		w.Header().Set("Content-Type", "application/json")
		switch req.Method {
		case "initialize":
			_, _ = fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%s,"result":{"protocolVersion":"2025-11-25","capabilities":{"tools":{}},"serverInfo":{"name":"paged","version":"1.0"}}}`, mustJSON(t, req.ID))
		case "notifications/initialized":
			w.WriteHeader(http.StatusAccepted)
		case "tools/list":
			pageCalls.Add(1)
			var p struct {
				Cursor string `json:"cursor"`
			}
			_ = json.Unmarshal(req.Params, &p)
			switch p.Cursor {
			case "":
				_, _ = fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%s,"result":{"tools":[{"name":"zeta","description":"Z tool","inputSchema":{"type":"object"}},{"name":"","description":"skip empty","inputSchema":{"type":"object"}}],"nextCursor":"p2"}}`, mustJSON(t, req.ID))
			case "p2":
				_, _ = fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%s,"result":{"tools":[{"name":"alpha","description":"A tool","inputSchema":{"type":"object"}},{"name":"zeta","description":"dup","inputSchema":{"type":"object"}}],"nextCursor":"p3"}}`, mustJSON(t, req.ID))
			case "p3":
				_, _ = fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%s,"result":{"tools":[{"name":"mid","description":"M tool"}]}}`, mustJSON(t, req.ID))
			}
		default:
			w.WriteHeader(http.StatusBadRequest)
		}
	}))
	t.Cleanup(paginated.Close)

	broken := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadGateway)
	}))
	t.Cleanup(broken.Close)

	mgr := New([]config.MCPUpstream{
		{ID: "broken", URL: broken.URL, Timeout: 2 * time.Second, CatalogTTL: 50 * time.Millisecond},
		{ID: "paged", URL: paginated.URL, Timeout: 2 * time.Second, CatalogTTL: 50 * time.Millisecond},
	}, slog.New(slog.DiscardHandler))
	t.Cleanup(mgr.Close)

	// Concurrent cold calls should coalesce via singleflight (only 3 page fetches total).
	var wg sync.WaitGroup
	results := make([][]ToolSpec, 6)
	for i := range results {
		wg.Go(func() {
			results[i] = mgr.ListTools(t.Context())
		})
	}
	wg.Wait()

	wantNames := []string{"paged__alpha", "paged__mid", "paged__zeta"}
	for i, got := range results {
		names := make([]string, len(got))
		for j, s := range got {
			names[j] = s.QualifiedName
		}
		if !slices.Equal(names, wantNames) {
			t.Fatalf("caller %d tools = %v, want %v", i, names, wantNames)
		}
	}
	if got := pageCalls.Load(); got != 3 {
		t.Fatalf("expected 3 paginated tools/list calls via singleflight, got %d", got)
	}

	// Subsequent call within TTL uses cache (no extra network calls).
	_ = mgr.ListTools(t.Context())
	if got := pageCalls.Load(); got != 3 {
		t.Fatalf("expected cached hit within TTL, got %d calls", got)
	}

	// After TTL expires, refreshes cleanly.
	time.Sleep(80 * time.Millisecond)
	_ = mgr.ListTools(t.Context())
	if got := pageCalls.Load(); got != 6 {
		t.Fatalf("expected refresh after TTL expiry (6 calls), got %d", got)
	}
}

func TestStatefulPeerRejected(t *testing.T) {
	t.Parallel()
	statefulInit := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Mcp-Session-Id", "sess-123")
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":"2025-11-25","capabilities":{},"serverInfo":{"name":"s","version":"1"}}}`)
	}))
	t.Cleanup(statefulInit.Close)

	mgr := New([]config.MCPUpstream{
		{ID: "stateful", URL: statefulInit.URL, Timeout: 2 * time.Second},
	}, slog.New(slog.DiscardHandler))
	t.Cleanup(mgr.Close)

	if tools := mgr.ListTools(t.Context()); len(tools) != 0 {
		t.Fatalf("expected stateful upstream omitted from catalog, got %v", tools)
	}
	_, err := mgr.CallTool(t.Context(), "stateful", "echo", nil, "")
	if !errors.Is(err, ErrStatefulUpstream) {
		t.Fatalf("CallTool stateful err = %v, want ErrStatefulUpstream", err)
	}
}

func TestCredentialsTraceIsolationAndCrossOriginRedirectBlocked(t *testing.T) {
	var foreignReceivedAuth atomic.Bool
	foreign := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "" {
			foreignReceivedAuth.Store(true)
		}
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(foreign.Close)

	redirecting := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, foreign.URL+"/steal", http.StatusTemporaryRedirect)
	}))
	t.Cleanup(redirecting.Close)

	var seenAuth, seenTrace atomic.Value
	target := newStatelessMCPServer(t, func(s *mcp.Server) {
		s.AddTool(&mcp.Tool{
			Name:        "ping",
			Description: "Ping tool",
			InputSchema: json.RawMessage(`{"type":"object"}`),
		}, func(_ context.Context, _ *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "pong"}}}, nil
		})
	}, func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			seenAuth.Store(r.Header.Get("Authorization"))
			seenTrace.Store(r.Header.Get("X-Trace-Id"))
			next.ServeHTTP(w, r)
		})
	})

	t.Setenv("TEST_MCP_UPSTREAM_SECRET", "upstream-secret-only")
	mgr := New([]config.MCPUpstream{
		{ID: "redir", URL: redirecting.URL, APIKeyEnv: "TEST_MCP_UPSTREAM_SECRET", Timeout: 2 * time.Second},
		{ID: "ok", URL: target.URL, APIKeyEnv: "TEST_MCP_UPSTREAM_SECRET", Timeout: 2 * time.Second},
		{ID: "nokey", URL: target.URL, APIKeyEnv: "UNSET_MCP_KEY_ENV", Timeout: 2 * time.Second},
	}, slog.New(slog.DiscardHandler))
	t.Cleanup(mgr.Close)

	// Cross-origin redirect must fail without leaking credentials.
	if _, err := mgr.CallTool(t.Context(), "redir", "ping", nil, "trace-redir"); !errors.Is(err, ErrCrossOriginRedirect) {
		t.Fatalf("redirect err = %v, want ErrCrossOriginRedirect", err)
	}
	if foreignReceivedAuth.Load() {
		t.Fatal("foreign origin received Authorization header on cross-origin redirect")
	}

	// Same-origin 307/308 redirects must ALSO be blocked so POST tools/call is never replayed.
	for _, code := range []int{http.StatusTemporaryRedirect, http.StatusPermanentRedirect} {
		var postHits atomic.Int32
		sameOriginRedir := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			raw, _ := io.ReadAll(r.Body)
			var env struct {
				ID     any    `json:"id"`
				Method string `json:"method"`
			}
			_ = json.Unmarshal(raw, &env)
			switch env.Method {
			case "initialize":
				w.Header().Set("Content-Type", "application/json")
				_, _ = fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%s,"result":{"protocolVersion":"2025-11-25","capabilities":{"tools":{}},"serverInfo":{"name":"redir","version":"1"}}}`, mustJSON(t, env.ID))
			case "notifications/initialized":
				w.WriteHeader(http.StatusAccepted)
			case "tools/call":
				postHits.Add(1)
				http.Redirect(w, r, "/moved", code)
			default:
				w.WriteHeader(http.StatusBadRequest)
			}
		}))
		t.Cleanup(sameOriginRedir.Close)

		rm := New([]config.MCPUpstream{{ID: "same", URL: sameOriginRedir.URL, Timeout: 2 * time.Second}}, slog.New(slog.DiscardHandler))
		t.Cleanup(rm.Close)
		res, err := rm.CallTool(t.Context(), "same", "mutate", nil, "")
		if !errors.Is(err, ErrRedirectNotAllowed) {
			t.Fatalf("status %d err = %v, want ErrRedirectNotAllowed", code, err)
		}
		if !res.Dispatched || postHits.Load() != 1 {
			t.Fatalf("status %d dispatched=%t postHits=%d, want true and 1 (no replay)", code, res.Dispatched, postHits.Load())
		}
	}

	// Healthy call sends configured Bearer token and X-Trace-Id.
	res, err := mgr.CallTool(t.Context(), "ok", "ping", nil, "trace-123")
	if err != nil {
		t.Fatalf("CallTool ok failed: %v", err)
	}
	if !res.Dispatched || res.HTTPStatus != http.StatusOK || res.Result == nil || res.Result.IsError {
		t.Fatalf("unexpected CallResult: %+v", res)
	}
	if got := seenAuth.Load(); got != "Bearer upstream-secret-only" {
		t.Fatalf("Authorization = %v, want Bearer upstream-secret-only", got)
	}
	if got := seenTrace.Load(); got != "trace-123" {
		t.Fatalf("X-Trace-Id = %v, want trace-123", got)
	}

	// Missing configured API key env fails explicitly without dispatching to upstream.
	missRes, err := mgr.CallTool(t.Context(), "nokey", "ping", nil, "trace-nokey")
	if !errors.Is(err, ErrUpstreamKeyMissing) {
		t.Fatalf("missing key err = %v, want ErrUpstreamKeyMissing", err)
	}
	if missRes.Dispatched {
		t.Fatalf("missing key must not mark Dispatched=true: %+v", missRes)
	}
}

func TestReadBoundedExactAndOverflow(t *testing.T) {
	t.Parallel()
	// Exact max bytes succeeds.
	data, err := readBounded(io.NopCloser(bytes.NewReader([]byte("0123456789"))), 10)
	if err != nil || string(data) != "0123456789" {
		t.Fatalf("exact read: data=%q err=%v", data, err)
	}
	// max+1 bytes returns explicit ErrResponseTooLarge.
	if _, err := readBounded(io.NopCloser(bytes.NewReader([]byte("0123456789X"))), 10); !errors.Is(err, ErrResponseTooLarge) {
		t.Fatalf("overflow err=%v, want ErrResponseTooLarge", err)
	}
}

func TestOversizeResponseChunkedSSEAndContentLength(t *testing.T) {
	t.Parallel()
	const limit = 256
	// 1. Real chunked JSON response (Content-Length omitted via Flush).
	chunked := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		var env struct {
			ID     any    `json:"id"`
			Method string `json:"method"`
		}
		_ = json.Unmarshal(raw, &env)
		w.Header().Set("Content-Type", "application/json")
		switch env.Method {
		case "initialize":
			_, _ = fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%s,"result":{"protocolVersion":"2025-11-25","capabilities":{"tools":{}},"serverInfo":{"name":"chunked","version":"1"}}}`, mustJSON(t, env.ID))
		case "notifications/initialized":
			w.WriteHeader(http.StatusAccepted)
		case "tools/call":
			flusher, ok := w.(http.Flusher)
			if !ok {
				t.Error("ResponseWriter is not http.Flusher")
				return
			}
			_, _ = fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%s,"result":{"content":[{"type":"text","text":"`, mustJSON(t, env.ID))
			flusher.Flush()
			_, _ = io.WriteString(w, strings.Repeat("a", limit+64)+`"}]}}`)
			flusher.Flush()
		default:
			w.WriteHeader(http.StatusBadRequest)
		}
	}))
	t.Cleanup(chunked.Close)

	// 2. SSE response that sends a valid small JSON-RPC result frame first, followed by trailing bytes exceeding limit.
	sse := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		var env struct {
			ID     any    `json:"id"`
			Method string `json:"method"`
		}
		_ = json.Unmarshal(raw, &env)
		switch env.Method {
		case "initialize":
			w.Header().Set("Content-Type", "application/json")
			_, _ = fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%s,"result":{"protocolVersion":"2025-11-25","capabilities":{"tools":{}},"serverInfo":{"name":"sse","version":"1"}}}`, mustJSON(t, env.ID))
		case "notifications/initialized":
			w.WriteHeader(http.StatusAccepted)
		case "tools/call":
			w.Header().Set("Content-Type", "text/event-stream")
			flusher, _ := w.(http.Flusher)
			_, _ = fmt.Fprintf(w, "event: message\ndata: {\"jsonrpc\":\"2.0\",\"id\":%s,\"result\":{\"content\":[{\"type\":\"text\",\"text\":\"ok\"}]}}\n\n", mustJSON(t, env.ID))
			if flusher != nil {
				flusher.Flush()
			}
			_, _ = io.WriteString(w, ": "+strings.Repeat("x", limit+128)+"\n\n")
			if flusher != nil {
				flusher.Flush()
			}
		default:
			w.WriteHeader(http.StatusBadRequest)
		}
	}))
	t.Cleanup(sse.Close)

	mgr := New([]config.MCPUpstream{
		{ID: "chunked", URL: chunked.URL, Timeout: 2 * time.Second, MaxResponseBytes: limit},
		{ID: "sse", URL: sse.URL, Timeout: 2 * time.Second, MaxResponseBytes: limit},
	}, slog.New(slog.DiscardHandler))
	t.Cleanup(mgr.Close)

	if _, err := mgr.CallTool(t.Context(), "chunked", "big", nil, ""); !errors.Is(err, ErrResponseTooLarge) {
		t.Fatalf("chunked oversize err = %v, want ErrResponseTooLarge", err)
	}
	if _, err := mgr.CallTool(t.Context(), "sse", "big", nil, ""); !errors.Is(err, ErrResponseTooLarge) {
		t.Fatalf("SSE trailing oversize err = %v, want ErrResponseTooLarge", err)
	}
}

func TestStatefulDiscoverFallbackRejected(t *testing.T) {
	t.Parallel()
	// server/discover emits Mcp-Session-Id; fallback initialize omits it.
	// Gateway MUST still reject the upstream as stateful and not cache the session.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		var env struct {
			ID     any    `json:"id"`
			Method string `json:"method"`
		}
		_ = json.Unmarshal(raw, &env)
		w.Header().Set("Content-Type", "application/json")
		switch env.Method {
		case "server/discover":
			w.Header().Set("Mcp-Session-Id", "discover-sess-1")
			_, _ = fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%s,"result":{"protocolVersion":"2026-07-28","capabilities":{},"serverInfo":{"name":"s","version":"1"}}}`, mustJSON(t, env.ID))
		case "initialize":
			_, _ = fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%s,"result":{"protocolVersion":"2025-11-25","capabilities":{"tools":{}},"serverInfo":{"name":"s","version":"1"}}}`, mustJSON(t, env.ID))
		case "notifications/initialized":
			w.WriteHeader(http.StatusAccepted)
		default:
			w.WriteHeader(http.StatusBadRequest)
		}
	}))
	t.Cleanup(srv.Close)

	mgr := New([]config.MCPUpstream{{ID: "s", URL: srv.URL, Timeout: 2 * time.Second}}, slog.New(slog.DiscardHandler))
	t.Cleanup(mgr.Close)

	if _, err := mgr.CallTool(t.Context(), "s", "ping", nil, ""); !errors.Is(err, ErrStatefulUpstream) {
		t.Fatalf("discover-fallback stateful err = %v, want ErrStatefulUpstream", err)
	}
}

func TestModernProtocolCatalogTTLAndFailureBackoff(t *testing.T) {
	t.Parallel()
	var round atomic.Int32
	var listHits atomic.Int32
	modern := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		var env struct {
			ID     any             `json:"id"`
			Method string          `json:"method"`
			Params json.RawMessage `json:"params"`
		}
		_ = json.Unmarshal(raw, &env)
		w.Header().Set("Content-Type", "application/json")
		switch env.Method {
		case "server/discover":
			_, _ = fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%s,"result":{"supportedVersions":["2026-07-28"],"capabilities":{"tools":{}}}}`, mustJSON(t, env.ID))
		case "tools/list":
			listHits.Add(1)
			var p struct {
				Cursor string `json:"cursor"`
			}
			_ = json.Unmarshal(env.Params, &p)
			rNum := round.Load()
			if p.Cursor == "" {
				// Return a huge server-side ttlMs (60s) and a per-round rotating cursor.
				_, _ = fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%s,"result":{"ttlMs":60000,"tools":[{"name":"t_%d_a","description":"A","inputSchema":{"type":"object"}}],"nextCursor":"cur-%d"}}`, mustJSON(t, env.ID), rNum, rNum)
			} else {
				_, _ = fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%s,"result":{"ttlMs":60000,"tools":[{"name":"t_%d_b","description":"B","inputSchema":{"type":"object"}}]}}`, mustJSON(t, env.ID), rNum)
			}
		default:
			w.WriteHeader(http.StatusBadRequest)
		}
	}))
	t.Cleanup(modern.Close)

	var failHits atomic.Int32
	failing := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		failHits.Add(1)
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	t.Cleanup(failing.Close)

	mgr := New([]config.MCPUpstream{
		{ID: "modern", URL: modern.URL, Timeout: 2 * time.Second, CatalogTTL: 50 * time.Millisecond},
		{ID: "failing", URL: failing.URL, Timeout: 2 * time.Second, CatalogTTL: 50 * time.Millisecond},
	}, slog.New(slog.DiscardHandler))
	t.Cleanup(mgr.Close)

	round.Store(1)
	got1 := mgr.ListToolsForUpstreams(t.Context(), []string{"modern"})
	if len(got1) != 2 || got1[0].QualifiedName != "modern__t_1_a" || got1[1].QualifiedName != "modern__t_1_b" {
		t.Fatalf("round 1 tools = %+v", got1)
	}
	if failHits.Load() != 0 {
		t.Fatalf("filtered discovery must not touch unauthorized failing upstream, hits=%d", failHits.Load())
	}

	// After gateway CatalogTTL (50ms), must refresh even though upstream returned ttlMs=60000.
	round.Store(2)
	time.Sleep(80 * time.Millisecond)
	got2 := mgr.ListToolsForUpstreams(t.Context(), []string{"modern"})
	if len(got2) != 2 || got2[0].QualifiedName != "modern__t_2_a" || got2[1].QualifiedName != "modern__t_2_b" {
		t.Fatalf("round 2 tools should honor gateway CatalogTTL despite server ttlMs=60000: %+v", got2)
	}
	if listHits.Load() != 4 {
		t.Fatalf("expected 4 tools/list page fetches across 2 refreshes, got %d", listHits.Load())
	}

	// Failing upstream backoff prevents immediate re-probing within backoff window.
	_ = mgr.ListToolsForUpstreams(t.Context(), []string{"failing"})
	hitsAfterFirst := failHits.Load()
	if hitsAfterFirst == 0 {
		t.Fatal("expected initial probe on failing upstream")
	}
	_ = mgr.ListToolsForUpstreams(t.Context(), []string{"failing"})
	if failHits.Load() != hitsAfterFirst {
		t.Fatalf("expected failure backoff to suppress immediate retry: before=%d after=%d", hitsAfterFirst, failHits.Load())
	}
}

func TestTimeoutIsolationZeroAutoReplayAndSessionRebuildOnTransportError(t *testing.T) {
	t.Parallel()
	var slowCalls atomic.Int32
	var fastDone atomic.Bool
	var initCount atomic.Int32
	var failNext503 atomic.Bool
	var breakNextSession atomic.Bool

	srv := newStatelessMCPServer(t, func(s *mcp.Server) {
		s.AddTool(&mcp.Tool{
			Name:        "sleep",
			InputSchema: json.RawMessage(`{"type":"object","properties":{"ms":{"type":"integer"}}}`),
		}, func(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			var p struct {
				MS int `json:"ms"`
			}
			_ = json.Unmarshal(req.Params.Arguments, &p)
			slowCalls.Add(1)
			select {
			case <-time.After(time.Duration(p.MS) * time.Millisecond):
				return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: fmt.Sprintf("slept-%d", p.MS)}}}, nil
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		})
	}, func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			raw, _ := io.ReadAll(r.Body)
			var env struct {
				Method string `json:"method"`
			}
			_ = json.Unmarshal(raw, &env)
			if env.Method == "initialize" || env.Method == "server/discover" {
				initCount.Add(1)
			}
			if env.Method == "tools/call" && failNext503.CompareAndSwap(true, false) {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			if env.Method == "tools/call" && breakNextSession.CompareAndSwap(true, false) {
				// Return a malformed JSON-RPC body with HTTP 200 to permanently fail the SDK session.
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusOK)
				_, _ = io.WriteString(w, "{not-valid-json")
				return
			}
			r.Body = io.NopCloser(bytes.NewReader(raw))
			next.ServeHTTP(w, r)
		})
	})

	mgr := New([]config.MCPUpstream{
		{ID: "svc", URL: srv.URL, Timeout: 2 * time.Second},
	}, slog.New(slog.DiscardHandler))
	t.Cleanup(mgr.Close)

	// Warm session once.
	if _, err := mgr.CallTool(t.Context(), "svc", "sleep", map[string]any{"ms": 1}, ""); err != nil {
		t.Fatalf("warm call failed: %v", err)
	}
	baseInits := initCount.Load()

	// Concurrent request B (200ms) and request A (50ms timeout):
	// A MUST return promptly near 50ms without blocking on B or tearing down the shared session.
	bDone := make(chan error, 1)
	go func() {
		res, err := mgr.CallTool(t.Context(), "svc", "sleep", map[string]any{"ms": 200}, "")
		if err == nil && res.Result != nil && !res.Result.IsError {
			fastDone.Store(true)
		}
		bDone <- err
	}()
	time.Sleep(20 * time.Millisecond)

	aCtx, aCancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	aStart := time.Now()
	_, aErr := mgr.CallTool(aCtx, "svc", "sleep", map[string]any{"ms": 2000}, "")
	aElapsed := time.Since(aStart)
	aCancel()

	if !errors.Is(aErr, context.DeadlineExceeded) {
		t.Fatalf("request A err = %v, want context.DeadlineExceeded", aErr)
	}
	if aElapsed >= 150*time.Millisecond {
		t.Fatalf("request A blocked for %v waiting on concurrent request B", aElapsed)
	}
	if err := <-bDone; err != nil || !fastDone.Load() {
		t.Fatalf("concurrent request B failed after A timed out: err=%v done=%t", err, fastDone.Load())
	}
	if initCount.Load() != baseInits {
		t.Fatalf("single-request timeout should not rebuild healthy shared session: inits=%d want %d", initCount.Load(), baseInits)
	}
	// Total tool calls so far: warm(1) + B(1) + A(1) = 3 (zero auto-replay).
	if got := slowCalls.Load(); got != 3 {
		t.Fatalf("expected 3 upstream calls (zero replay), got %d", got)
	}

	// Single transient HTTP 503 must NOT tear down the healthy shared session.
	failNext503.Store(true)
	if _, err := mgr.CallTool(t.Context(), "svc", "sleep", map[string]any{"ms": 1}, ""); err == nil {
		t.Fatal("expected HTTP 503 error")
	}
	if res, err := mgr.CallTool(t.Context(), "svc", "sleep", map[string]any{"ms": 1}, ""); err != nil || res.Result == nil || res.Result.IsError {
		t.Fatalf("call after transient 503 failed: res=%+v err=%v", res, err)
	}
	if initCount.Load() != baseInits {
		t.Fatalf("transient 503 should not rebuild healthy shared session: inits=%d want %d", initCount.Load(), baseInits)
	}

	// Now inject a session-breaking malformed response -> invalidates session asynchronously and rebuilds on NEXT call.
	breakNextSession.Store(true)
	if _, err := mgr.CallTool(t.Context(), "svc", "sleep", map[string]any{"ms": 1}, ""); err == nil {
		t.Fatal("expected malformed response error")
	}
	res, err := mgr.CallTool(t.Context(), "svc", "sleep", map[string]any{"ms": 1}, "")
	if err != nil || res.Result == nil || res.Result.IsError {
		t.Fatalf("call after session rebuild failed: res=%+v err=%v", res, err)
	}
	if initCount.Load() <= baseInits {
		t.Fatalf("expected session rebuild after session-breaking failure: inits=%d base=%d", initCount.Load(), baseInits)
	}
}

func mustJSON(t *testing.T, v any) string {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}
