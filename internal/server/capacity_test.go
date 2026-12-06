package server

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/tsukisic/capgate/internal/config"
	"github.com/tsukisic/capgate/internal/ledger"
	"github.com/tsukisic/capgate/internal/pg/pgtest"
	"github.com/tsukisic/capgate/internal/proxy"
	"github.com/tsukisic/capgate/internal/route"
	"github.com/tsukisic/capgate/internal/upstreamslots"
)

func TestCapacityRejectionPersists(t *testing.T) {
	db := pgtest.Open(t)
	cfg := config.Config{Upstreams: []config.Upstream{{ID: "up", Protocol: "chat", MaxConcurrency: 1}}, Capabilities: []config.Capability{{Name: "cap", Kind: "chat", Candidates: []config.Candidate{{Upstream: "up", Model: "m"}}}}}
	leases := upstreamslots.New(cfg.Upstreams)
	release, ok := leases.TryAcquire("up")
	if !ok {
		t.Fatal("acquire")
	}
	defer release()
	var logs bytes.Buffer
	log := slog.New(slog.NewJSONHandler(&logs, nil))
	router := New(log, func(context.Context) error { return nil })

	mountTestV1(router, NewV1(log, route.New(cfg), proxy.New(leases), ledger.New(db)))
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
		err := db.Raw("SELECT r.status,(SELECT count(*) FROM capgate.attempts a WHERE a.request_id=r.id) AS attempts FROM capgate.requests r WHERE r.id=?", w.Header().Get("X-Request-Id")).Scan(&row).Error
		if err != nil {
			t.Fatal(err)
		}
		if w.Code != 429 || row.Status != "rejected" || row.Attempts != 0 {
			t.Fatalf("%d %+v %s", w.Code, row, w.Body.String())
		}
		var terminalLogs int
		for line := range bytes.Lines(logs.Bytes()) {
			var entry struct {
				Msg, Capability string
				Status          json.RawMessage
				RequestID       string `json:"request_id"`
			}
			if err := json.Unmarshal(line, &entry); err != nil {
				t.Fatal(err)
			}
			if entry.Msg == "call" && entry.RequestID == w.Header().Get("X-Request-Id") && entry.Capability == "cap" && string(entry.Status) == `"rejected"` {
				terminalLogs++
			}
		}
		if terminalLogs != 1 {
			t.Fatalf("%s: want one terminal call log, got %s", entry, logs.String())
		}
		logs.Reset()
	}
}
