package server

import (
	"context"
	"io"
	"log/slog"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/tsukisic/gateway/internal/config"
	"github.com/tsukisic/gateway/internal/identity"
	"github.com/tsukisic/gateway/internal/ledger"
	"github.com/tsukisic/gateway/internal/pg/pgtest"
	"github.com/tsukisic/gateway/internal/proxy"
	"github.com/tsukisic/gateway/internal/route"
)

func TestCapacityRejectionPersists(t *testing.T) {
	db := pgtest.Open(t)
	cfg := config.Config{Upstreams: []config.Upstream{{ID: "up", Protocol: "chat", MaxConcurrency: 1}}, Capabilities: []config.Capability{{Name: "cap", Candidates: []config.Candidate{{Upstream: "up", Model: "m"}}}}}
	leases := proxy.NewUpstreamLimits(cfg.Upstreams)
	release, ok := leases.TryAcquire("up")
	if !ok {
		t.Fatal("acquire")
	}
	defer release()
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	router := New(log, func(context.Context) error { return nil })
	router.Use(identity.Middleware(identity.DefaultResolver{}))
	RegisterChat(router.Group("/v1"), log, route.New(cfg), proxy.New().WithUpstreamLeases(leases), ledger.New(db))
	for _, entry := range []string{"chat/completions", "responses"} {
		body := `{"model":"cap","messages":[{"role":"user","content":"hello"}]}`
		if entry == "responses" {
			body = `{"model":"cap","input":"hello"}`
		}
		w := httptest.NewRecorder()
		router.ServeHTTP(w, httptest.NewRequest("POST", "/v1/"+entry, strings.NewReader(body)))
		var row struct {
			Status   string
			Attempts int
		}
		err := db.Raw("SELECT r.status,(SELECT count(*) FROM gw.attempts a WHERE a.request_id=r.id) AS attempts FROM gw.requests r WHERE r.id=?", w.Header().Get("X-Request-Id")).Scan(&row).Error
		if err != nil {
			t.Fatal(err)
		}
		if w.Code != 429 || row.Status != "rejected" || row.Attempts != 0 {
			t.Fatalf("%d %+v %s", w.Code, row, w.Body.String())
		}
	}
}
