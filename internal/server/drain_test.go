package server

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/tsukisic/gateway/internal/config"
	"github.com/tsukisic/gateway/internal/ledger"
	"github.com/tsukisic/gateway/internal/pg/pgtest"
	"github.com/tsukisic/gateway/internal/proxy"
	"github.com/tsukisic/gateway/internal/route"
	"github.com/tsukisic/gateway/internal/upstreamslots"
)

func TestShutdownDrainsStream(t *testing.T) {
	t.Setenv("DRAIN_KEY", "fake")
	release := make(chan struct{})
	started := make(chan struct{})
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, "data: {\"choices\":[]}\n\n")
		w.(http.Flusher).Flush()
		close(started)
		<-release
		_, _ = io.WriteString(w, "data: [DONE]\n\n")
	}))
	defer up.Close()
	cfg := config.Config{Upstreams: []config.Upstream{{MaxConcurrency: 1, ID: "test", BaseURL: up.URL, Protocol: "chat", APIKeyEnv: "DRAIN_KEY"}}, Capabilities: []config.Capability{{Name: "chat", Kind: "chat", Candidates: []config.Candidate{{Upstream: "test", Model: "test"}}}}}
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	r := New(log, func(context.Context) error { return nil })
	mountTestV1(r, NewV1(log, route.New(cfg), proxy.New(upstreamslots.New(cfg.Upstreams)), ledger.New(pgtest.Open(t))))
	srv := httptest.NewServer(r)
	defer srv.Close()
	response := make(chan string, 1)
	go func() {
		resp, err := http.Post(srv.URL+"/v1/chat/completions", "application/json", strings.NewReader(`{"model":"chat","messages":[{"role":"user","content":"hello"}],"stream":true}`))
		if err != nil {
			response <- err.Error()
			return
		}
		defer func() { _ = resp.Body.Close() }()
		b, _ := io.ReadAll(resp.Body)
		response <- string(b)
	}()
	<-started
	drained := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
		defer cancel()
		drained <- srv.Config.Shutdown(ctx)
	}()
	select {
	case err := <-drained:
		t.Fatalf("returned before stream completed: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	close(release)
	if body := <-response; !strings.Contains(body, "[DONE]") {
		t.Fatal(body)
	}
	if err := <-drained; err != nil {
		t.Fatal(err)
	}
}
