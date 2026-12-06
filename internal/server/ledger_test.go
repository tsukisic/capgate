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

	"github.com/tsukisic/capgate/internal/config"
	"github.com/tsukisic/capgate/internal/ledger"
	"github.com/tsukisic/capgate/internal/pg/pgtest"
	"github.com/tsukisic/capgate/internal/proxy"
	"github.com/tsukisic/capgate/internal/route"
	"github.com/tsukisic/capgate/internal/upstreamslots"
)

func TestClientCancellationPersists(t *testing.T) {
	db := pgtest.Open(t)
	t.Setenv("CANCEL_KEY", "fake")
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"hello\"}}]}\n\n")
		w.(http.Flusher).Flush()
		<-r.Context().Done()
	}))
	defer up.Close()
	cfg := config.Config{Upstreams: []config.Upstream{{MaxConcurrency: 1, ID: "test", BaseURL: up.URL, Protocol: "chat", APIKeyEnv: "CANCEL_KEY"}}, Capabilities: []config.Capability{{Name: "chat", Kind: "chat", Candidates: []config.Candidate{{Upstream: "test", Model: "test"}}}}}
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	r := New(log, func(context.Context) error { return nil })

	mountTestV1(r, NewV1(log, route.New(cfg), proxy.New(upstreamslots.New(cfg.Upstreams)), ledger.New(db)))
	srv := httptest.NewServer(r)
	defer srv.Close()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, "POST", srv.URL+"/v1/chat/completions", strings.NewReader(`{"model":"chat","messages":[{"role":"user","content":"hello"}],"stream":true}`))
	req.Header.Set("X-Client", "cancel-test")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	id := resp.Header.Get("X-Request-Id")
	cancel()
	_ = resp.Body.Close()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		var row struct{ Status, Client string }
		db.Raw("SELECT status,client FROM capgate.requests WHERE id=?", id).Scan(&row)
		if row.Status == "client_canceled" {
			if row.Client != "cancel-test" {
				t.Fatal(row)
			}
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("canceled request did not settle")
}
