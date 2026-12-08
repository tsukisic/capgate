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
		Stateless:    true,
		JSONResponse: true,
		Logger:       slog.New(slog.DiscardHandler),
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
		{ID: "broken", URL: broken.URL, Timeout: 2 * time.Second, CatalogTTL: 200 * time.Millisecond},
		{ID: "paged", URL: paginated.URL, Timeout: 2 * time.Second, CatalogTTL: 200 * time.Millisecond},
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
	time.Sleep(250 * time.Millisecond)
	_ = mgr.ListTools(t.Context())
	if got := pageCalls.Load(); got != 6 {
		t.Fatalf("expected refresh after TTL expiry (6 calls), got %d", got)
	}
}

func TestStatefulPeerRejected(t *testing.T) {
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

	// Healthy call sends configured Bearer token and X-Trace-Id.
	res, err := mgr.CallTool(t.Context(), "ok", "ping", nil, "trace-123")
	if err != nil {
		t.Fatalf("CallTool ok failed: %v", err)
	}
	if res.HTTPStatus != http.StatusOK || res.Result == nil || res.Result.IsError {
		t.Fatalf("unexpected CallResult: %+v", res)
	}
	if got := seenAuth.Load(); got != "Bearer upstream-secret-only" {
		t.Fatalf("Authorization = %v, want Bearer upstream-secret-only", got)
	}
	if got := seenTrace.Load(); got != "trace-123" {
		t.Fatalf("X-Trace-Id = %v, want trace-123", got)
	}

	// Missing configured API key env fails explicitly.
	if _, err := mgr.CallTool(t.Context(), "nokey", "ping", nil, "trace-nokey"); !errors.Is(err, ErrUpstreamKeyMissing) {
		t.Fatalf("missing key err = %v, want ErrUpstreamKeyMissing", err)
	}
}

func TestBoundedReadCloserExactAndOverflow(t *testing.T) {
	// Exact max bytes succeeds with io.EOF.
	var overflowed atomic.Bool
	exact := &boundedReadCloser{
		rc:         io.NopCloser(bytes.NewReader([]byte("0123456789"))),
		remaining:  10,
		onOverflow: func() { overflowed.Store(true) },
	}
	data, err := io.ReadAll(exact)
	if err != nil || string(data) != "0123456789" || overflowed.Load() {
		t.Fatalf("exact read: data=%q err=%v overflow=%t", data, err, overflowed.Load())
	}

	// max+1 bytes returns explicit ErrResponseTooLarge across small and large read buffers.
	for _, bufSize := range []int{1, 3, 10, 11, 64} {
		var over atomic.Bool
		rc := &boundedReadCloser{
			rc:         io.NopCloser(bytes.NewReader([]byte("0123456789X"))),
			remaining:  10,
			onOverflow: func() { over.Store(true) },
		}
		buf := make([]byte, bufSize)
		var readErr error
		for {
			_, readErr = rc.Read(buf)
			if readErr != nil {
				break
			}
		}
		if !errors.Is(readErr, ErrResponseTooLarge) || !over.Load() {
			t.Fatalf("bufSize=%d: err=%v overflow=%t, want ErrResponseTooLarge", bufSize, readErr, over.Load())
		}
	}
}

func TestOversizeResponseChunkedAndContentLength(t *testing.T) {
	const limit = 256
	srv := newStatelessMCPServer(t, func(s *mcp.Server) {
		s.AddTool(&mcp.Tool{
			Name:        "big",
			Description: "Returns large text",
			InputSchema: json.RawMessage(`{"type":"object"}`),
		}, func(_ context.Context, _ *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			return &mcp.CallToolResult{
				Content: []mcp.Content{&mcp.TextContent{Text: strings.Repeat("a", limit+64)}},
			}, nil
		})
	}, func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			// Force chunked transfer encoding by flushing after writing response so Content-Length is omitted.
			next.ServeHTTP(w, r)
		})
	})

	mgr := New([]config.MCPUpstream{
		{ID: "big", URL: srv.URL, Timeout: 2 * time.Second, MaxResponseBytes: limit},
	}, slog.New(slog.DiscardHandler))
	t.Cleanup(mgr.Close)

	_, err := mgr.CallTool(t.Context(), "big", "big", nil, "")
	if !errors.Is(err, ErrResponseTooLarge) {
		t.Fatalf("oversize CallTool err = %v, want ErrResponseTooLarge", err)
	}
}

func TestTimeoutZeroAutoReplayAndSessionRebuild(t *testing.T) {
	var callCount atomic.Int32
	var initCount atomic.Int32

	srv := newStatelessMCPServer(t, func(s *mcp.Server) {
		s.AddTool(&mcp.Tool{
			Name:        "flaky",
			Description: "First call sleeps past timeout; second call succeeds.",
			InputSchema: json.RawMessage(`{"type":"object"}`),
		}, func(ctx context.Context, _ *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			n := callCount.Add(1)
			if n == 1 {
				select {
				case <-time.After(2 * time.Second):
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			}
			return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: fmt.Sprintf("ok-%d", n)}}}, nil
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
			r.Body = io.NopCloser(bytes.NewReader(raw))
			next.ServeHTTP(w, r)
		})
	})

	mgr := New([]config.MCPUpstream{
		{ID: "flaky", URL: srv.URL, Timeout: 150 * time.Millisecond},
	}, slog.New(slog.DiscardHandler))
	t.Cleanup(mgr.Close)

	// 1st call times out and MUST NOT auto-replay.
	_, err := mgr.CallTool(t.Context(), "flaky", "flaky", nil, "")
	if err == nil {
		t.Fatal("expected first call to time out")
	}
	if got := callCount.Load(); got != 1 {
		t.Fatalf("expected exactly 1 upstream invocation without replay, got %d", got)
	}

	// 2nd call rebuilds session (initCount == 2) and succeeds.
	res, err := mgr.CallTool(t.Context(), "flaky", "flaky", nil, "")
	if err != nil {
		t.Fatalf("second call after session rebuild failed: %v", err)
	}
	if res.Result == nil || res.Result.IsError {
		t.Fatalf("unexpected second call result: %+v", res)
	}
	if got := callCount.Load(); got != 2 {
		t.Fatalf("expected 2 total upstream calls, got %d", got)
	}
	if got := initCount.Load(); got != 2 {
		t.Fatalf("expected session rebuild (2 initialize calls), got %d", got)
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
