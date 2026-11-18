package server

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/tsukisic/gateway/internal/config"
	"github.com/tsukisic/gateway/internal/identity"
	"github.com/tsukisic/gateway/internal/ledger"
	"github.com/tsukisic/gateway/internal/pg/pgtest"
	"github.com/tsukisic/gateway/internal/protocol"
	"github.com/tsukisic/gateway/internal/proxy"
	"github.com/tsukisic/gateway/internal/route"
)

func TestStreamFailurePersists(t *testing.T) {
	db := pgtest.Open(t)
	t.Setenv("FAILURE_KEY", "fixture")
	for _, upstream := range []string{"chat", "responses"} {
		for _, entry := range []string{"chat", "responses"} {
			for _, usage := range []bool{false, true} {
				if upstream == "responses" && usage {
					continue
				}
				t.Run(upstream+"/"+entry+"/"+map[bool]string{false: "unknown", true: "reported"}[usage], func(t *testing.T) {
					data := "data: {\"choices\":[{\"delta\":{\"content\":\"hello\"}}]}\n\n"
					if upstream == "responses" {
						data = "data: {\"type\":\"response.output_text.delta\",\"delta\":\"hello\"}\n\n"
					}
					if usage && upstream == "chat" {
						data += "data: {\"choices\":[],\"usage\":{\"prompt_tokens\":2,\"completion_tokens\":3,\"total_tokens\":5}}\n\n"
					}
					// Responses reports usage only on its terminal event; a failed stream has unknown usage.
					up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, data) }))
					defer up.Close()
					cfg := config.Config{Upstreams: []config.Upstream{{ID: "up", BaseURL: up.URL, Protocol: protocol.Protocol(upstream), APIKeyEnv: "FAILURE_KEY"}}, Capabilities: []config.Capability{{Name: "cap", Candidates: []config.Candidate{{Upstream: "up", Model: "m"}}}}}
					log := slog.New(slog.NewTextHandler(io.Discard, nil))
					router := New(log, func(context.Context) error { return nil })
					router.Use(identity.Middleware(identity.DefaultResolver{}))
					RegisterChat(router.Group("/v1"), log, route.New(cfg), proxy.New(), ledger.New(db))
					path, body := "/v1/chat/completions", `{"model":"cap","messages":[{"role":"user","content":"hello"}],"stream":true}`
					if entry == "responses" {
						path = "/v1/responses"
						body = `{"model":"cap","input":"hello","stream":true}`
					}
					w := httptest.NewRecorder()
					router.ServeHTTP(w, httptest.NewRequest("POST", path, strings.NewReader(body)))
					var row struct{ Status, Outcome, UsageStatus string }
					if err := db.Raw("SELECT r.status,a.outcome,r.usage_status FROM gw.requests r JOIN gw.attempts a ON a.request_id=r.id WHERE r.id=?", w.Header().Get("X-Request-Id")).Scan(&row).Error; err != nil {
						t.Fatal(err)
					}
					want := "unknown"
					if usage && upstream == "chat" {
						want = "reported"
					}
					if row.Status != "broken_after_output" || row.Outcome != "broken_after_output" || row.UsageStatus != want {
						t.Fatalf("%+v", row)
					}
				})
			}
		}
	}
}
