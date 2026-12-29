package server

import (
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/tsukisic/capgate/internal/config"
	"github.com/tsukisic/capgate/internal/ledger"
	"github.com/tsukisic/capgate/internal/mcproxy"
)

func TestRegisterRoutesCleanupClosesOwnedMCPManager(t *testing.T) {
	gin.SetMode(gin.TestMode)
	log := slog.New(slog.DiscardHandler)
	cfg := config.Config{
		MCPUpstreams: []config.MCPUpstream{
			{ID: "owned", URL: "http://127.0.0.1:1", Timeout: time.Second},
		},
	}

	mgr, cleanup := registerRoutesWithOptions(gin.New(), cfg, nil, nil, ledger.New(nil), log, Options{})
	if mgr == nil {
		t.Fatal("expected internally created MCP manager")
	}
	if _, err := mgr.CallTool(t.Context(), "missing", "tool", nil, ""); !errors.Is(err, mcproxy.ErrUnknownUpstream) {
		t.Fatalf("pre-cleanup CallTool err = %v, want ErrUnknownUpstream", err)
	}

	cleanup()
	cleanup() // idempotent
	if _, err := mgr.CallTool(t.Context(), "owned", "tool", nil, ""); !errors.Is(err, mcproxy.ErrManagerClosed) {
		t.Fatalf("post-cleanup CallTool err = %v, want ErrManagerClosed", err)
	}
}

func TestRegisterRoutesCleanupDoesNotCloseExternalMCPManager(t *testing.T) {
	gin.SetMode(gin.TestMode)
	log := slog.New(slog.DiscardHandler)

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadGateway)
	}))
	t.Cleanup(upstream.Close)

	cfg := config.Config{
		MCPUpstreams: []config.MCPUpstream{
			{ID: "external", URL: upstream.URL, Timeout: 500 * time.Millisecond},
		},
	}
	external := mcproxy.New(cfg.MCPUpstreams, log)
	t.Cleanup(external.Close)

	cleanup := RegisterRoutesWithOptions(gin.New(), cfg, nil, nil, ledger.New(nil), log, Options{
		MCPManager: external,
	})
	if cleanup == nil {
		t.Fatal("RegisterRoutesWithOptions returned nil cleanup")
	}
	cleanup()
	cleanup()

	if _, err := external.CallTool(t.Context(), "external", "tool", nil, ""); errors.Is(err, mcproxy.ErrManagerClosed) {
		t.Fatalf("cleanup closed external MCP manager: %v", err)
	}
}
