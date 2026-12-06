package server

import (
	"context"
	"database/sql"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/tsukisic/capgate/internal/call"
	"github.com/tsukisic/capgate/internal/config"
	"github.com/tsukisic/capgate/internal/ledger"
	"github.com/tsukisic/capgate/internal/pg/pgtest"
	"github.com/tsukisic/capgate/internal/protocol"
	"github.com/tsukisic/capgate/internal/proxy"
	"github.com/tsukisic/capgate/internal/route"
	"github.com/tsukisic/capgate/internal/upstreamslots"
)

func TestModelPricingPersistence(t *testing.T) {
	const chatUsage = `{"prompt_tokens":12,"completion_tokens":4,"total_tokens":16,"prompt_tokens_details":{"cached_tokens":3},"completion_tokens_details":{"reasoning_tokens":2}}`
	const responseUsage = `{"input_tokens":12,"output_tokens":4,"total_tokens":16,"input_tokens_details":{"cached_tokens":3},"output_tokens_details":{"reasoning_tokens":2}}`
	const chatContent = `{"choices":[{"index":0,"delta":{"content":"hello"}}]}`
	cases := []struct {
		name, path, request, payload string
		protocol                     protocol.Protocol
		stream                       bool
		status                       call.RequestStatus
		cost                         sql.NullInt64
		usageStatus                  string
	}{
		{"chat", "chat/completions", `"messages":[{"role":"user","content":"hi"}]`, `{"choices":[{"message":{"content":"hello"}}],"usage":` + chatUsage + `}`, protocol.ProtocolChat, false, call.RequestOK, sql.NullInt64{Int64: 52, Valid: true}, "reported"},
		{"chat-stream", "chat/completions", `"messages":[{"role":"user","content":"hi"}]`, "data: " + chatContent + "\n\ndata: {\"usage\":" + chatUsage + "}\n\ndata: [DONE]\n\n", protocol.ProtocolChat, true, call.RequestOK, sql.NullInt64{Int64: 52, Valid: true}, "reported"},
		{"responses", "responses", `"input":"hi"`, `{"status":"completed","output":[{"type":"message","content":[{"type":"output_text","text":"hello"}]}],"usage":` + responseUsage + `}`, protocol.ProtocolResponses, false, call.RequestOK, sql.NullInt64{Int64: 52, Valid: true}, "reported"},
		{"responses-stream", "responses", `"input":"hi"`, "data: {\"type\":\"response.output_text.delta\",\"delta\":\"hello\"}\n\ndata: {\"type\":\"response.completed\",\"response\":{\"usage\":" + responseUsage + "}}\n\n", protocol.ProtocolResponses, true, call.RequestOK, sql.NullInt64{Int64: 52, Valid: true}, "reported"},
		{"missing-usage", "chat/completions", `"messages":[{"role":"user","content":"hi"}]`, `{"choices":[{"message":{"content":"hello"}}],"usage":{}}`, protocol.ProtocolChat, false, call.RequestOK, sql.NullInt64{}, "unknown"},
		{"broken-stream", "chat/completions", `"messages":[{"role":"user","content":"hi"}]`, "data: " + chatContent + "\n\ndata: {\"usage\":" + chatUsage + "}\n\n", protocol.ProtocolChat, true, call.RequestBrokenAfterOutput, sql.NullInt64{}, "reported"},
	}
	db := pgtest.Open(t)
	pool, err := db.DB()
	if err != nil {
		t.Fatal(err)
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/"+tc.path {
					t.Errorf("upstream path: %s", r.URL.Path)
				}
				if tc.stream {
					w.Header().Set("Content-Type", "text/event-stream")
				}
				_, _ = io.WriteString(w, tc.payload)
			}))
			defer up.Close()
			cfg := config.Config{
				Upstreams: []config.Upstream{{ID: "model", BaseURL: up.URL, Protocol: tc.protocol, MaxConcurrency: 1}},
				Capabilities: []config.Capability{{
					Name: tc.name, Kind: config.CapabilityChat,
					Candidates: []config.Candidate{{Upstream: "model", Model: "actual"}},
					Price: &config.PriceConfig{
						Currency: "CNY", InputPerMTok: new(int64(2_000_000)),
						CachedInputPerMTok: new(int64(500_000)), OutputPerMTok: new(int64(8_000_000)),
					},
				}},
			}
			log := slog.New(slog.NewTextHandler(io.Discard, nil))
			router := New(log, func(context.Context) error { return nil })
			mountTestV1(router, NewV1(log, route.New(cfg), proxy.New(upstreamslots.New(cfg.Upstreams)), ledger.New(db)))

			body := fmt.Sprintf(`{"model":%q,"stream":%t,%s}`, tc.name, tc.stream, tc.request)
			w := httptest.NewRecorder()
			router.ServeHTTP(w, httptest.NewRequest("POST", "/v1/"+tc.path, strings.NewReader(body)))
			if w.Code != 200 || !strings.Contains(w.Body.String(), "hello") {
				t.Fatalf("response: %d %s", w.Code, w.Body)
			}
			var cost, input, output, cached, reasoning sql.NullInt64
			var status call.RequestStatus
			var usageStatus string
			err := pool.QueryRowContext(t.Context(), `
				SELECT status, cost, input_tokens, output_tokens, cached_tokens, reasoning_tokens, usage_status
				FROM capgate.requests WHERE id = $1
			`, w.Header().Get("X-Request-Id")).Scan(&status, &cost, &input, &output, &cached, &reasoning, &usageStatus)
			if err != nil {
				t.Fatal(err)
			}
			if cost != tc.cost || status != tc.status || usageStatus != tc.usageStatus {
				t.Fatalf("ledger status=%s cost=%+v usage=%s", status, cost, usageStatus)
			}
			if usageStatus == "reported" && (input != (sql.NullInt64{Int64: 12, Valid: true}) || output != (sql.NullInt64{Int64: 4, Valid: true}) ||
				cached != (sql.NullInt64{Int64: 3, Valid: true}) || reasoning != (sql.NullInt64{Int64: 2, Valid: true})) {
				t.Fatalf("ledger tokens: input=%+v output=%+v cached=%+v reasoning=%+v", input, output, cached, reasoning)
			}
			if usageStatus == "unknown" && (cached.Valid || reasoning.Valid) {
				t.Fatalf("expected NULL detail tokens on unknown usage: cached=%+v reasoning=%+v", cached, reasoning)
			}
		})
	}
}
