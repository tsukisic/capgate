package server

import (
	"context"
	"database/sql"
	"encoding/json"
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

func TestParseRerank(t *testing.T) {
	const prefix = `{"model":"rank","query":"hello","documents":["a","b"]`
	for _, body := range []string{
		`{`, `null`,
		`{"query":"hello","documents":["a"]}`,
		`{"model":"rank","query":" ","documents":["a"]}`,
		`{"model":"rank","query":"hello","documents":[]}`,
		`{"model":"rank","query":"hello","documents":["a",null]}`,
		`{"model":"rank","query":"hello","documents":["a"," "]}`,
		`{"model":"rank","query":"hello","documents":[{"text":"a"}]}`,
		prefix + `,"top_n":0}`, prefix + `,"top_n":null}`, prefix + `,"top_n":1.5}`,
		prefix + `,"top_n":"1"}`, prefix + `,"stream":true}`,
	} {
		if _, code, err := parseRerank([]byte(body)); code != "invalid_request" || err == nil {
			t.Errorf("accepted %s: %q %v", body, code, err)
		}
	}
	for _, tc := range []struct {
		suffix string
		limit  int
	}{{`}`, 2}, {`,"top_n":1}`, 1}, {`,"top_n":10}`, 2}} {
		body := prefix + tc.suffix
		got, code, err := parseRerank([]byte(body))
		if err != nil || got.Protocol != protocol.ProtocolRerank || got.IR.Model != "rank" || got.IR.Stream || got.Rerank != (proxy.RerankLimits{Documents: 2, MaxResults: tc.limit}) {
			t.Errorf("parse %s: %+v %s %v", body, got, code, err)
		}
	}
}

func TestRerank(t *testing.T) {
	const ranked = `{"results":[{"index":2,"relevance_score":0.9},{"index":0,"relevance_score":0}],"usage":{"prompt_tokens":6,"total_tokens":6}}`
	invalid := map[string]string{
		"invalid-json":    `{"results":[`,
		"duplicate-field": `{"results":[{"index":999,"index":0,"relevance_score":1}]}`,
		"not-array":       `{"results":{}}`,
		"empty":           `{"results":[]}`,
		"top-n":           `{"results":[{"index":0,"relevance_score":1},{"index":1,"relevance_score":0.9},{"index":2,"relevance_score":0.8}]}`,
		"out-of-range":    `{"results":[{"index":3,"relevance_score":1}]}`,
		"negative":        `{"results":[{"index":-1,"relevance_score":1}]}`,
		"duplicate":       `{"results":[{"index":1,"relevance_score":1},{"index":1,"relevance_score":0.9}]}`,
		"missing-index":   `{"results":[{"relevance_score":0}]}`,
		"null-score":      `{"results":[{"index":0,"relevance_score":null}]}`,
		"nan":             `{"results":[{"index":0,"relevance_score":NaN}]}`,
		"inf":             `{"results":[{"index":0,"relevance_score":1e999}]}`,
	}
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var fields struct {
			Model, Query string
			Documents    []string
			TopN         int `json:"top_n"`
		}
		if err := json.NewDecoder(r.Body).Decode(&fields); err != nil {
			t.Error(err)
		}
		if r.Method != "POST" || r.URL.Path != "/v1/rerank" || r.Header.Get("Authorization") != "" ||
			fields.Query != "hello" || strings.Join(fields.Documents, ",") != "a,b,c" || fields.TopN != 2 {
			t.Errorf("upstream request %s %s: %+v", r.Method, r.URL.Path, fields)
		}
		w.Header().Set("Content-Type", "application/json")
		if fields.Model == "BAAI/bge-reranker-v2-m3" {
			_, _ = io.WriteString(w, ranked)
		} else if payload, ok := invalid[fields.Model]; ok {
			w.Header().Set("Content-Type", "application/upstream-only")
			_, _ = io.WriteString(w, payload)
		} else {
			t.Errorf("unexpected model: %q", fields.Model)
			w.WriteHeader(400)
		}
	}))
	defer up.Close()

	cfg := config.Config{
		Upstreams: []config.Upstream{{ID: "bge-rerank", BaseURL: up.URL + "/v1/", Protocol: protocol.ProtocolRerank, MaxConcurrency: 1}},
	}
	add := func(name string, models ...string) {
		capability := config.Capability{
			Name: name, Kind: config.CapabilityRerank,
			Price: &config.PriceConfig{Currency: "CNY", PerCall: new(int64(1000))},
		}
		for _, model := range models {
			capability.Candidates = append(capability.Candidates, config.Candidate{Upstream: "bge-rerank", Model: model})
		}
		cfg.Capabilities = append(cfg.Capabilities, capability)
	}
	add("rank", "BAAI/bge-reranker-v2-m3")
	add("only-invalid", "invalid-json")
	for model := range invalid {
		add(model, model, "BAAI/bge-reranker-v2-m3")
	}

	db := pgtest.Open(t)
	pool, err := db.DB()
	if err != nil {
		t.Fatal(err)
	}
	accounting := ledger.New(db)
	slots := upstreamslots.New(cfg.Upstreams)
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	router := New(log, func(context.Context) error { return nil })
	mountTestV1(router, NewV1(log, route.New(cfg), proxy.New(slots), accounting))

	send := func(t *testing.T, model string, status int, payload, contentType string, terminal call.RequestStatus, wantCost sql.NullInt64, wantAttempts ...call.AttemptOutcome) {
		t.Helper()
		body := fmt.Sprintf(`{"model":%q,"query":"hello","documents":["a","b","c"],"top_n":2}`, model)
		w := httptest.NewRecorder()
		router.ServeHTTP(w, httptest.NewRequest("POST", "/v1/rerank", strings.NewReader(body)))
		if w.Code != status || !strings.Contains(w.Body.String(), payload) || w.Header().Get("Content-Type") != contentType {
			t.Fatalf("response: %d %s %s", w.Code, w.Header().Get("Content-Type"), w.Body)
		}
		if status == 200 && w.Body.String() != payload {
			t.Fatalf("upstream response changed: %s", w.Body)
		}
		id := w.Header().Get("X-Request-Id")
		req, attempts, _, err := accounting.Request(t.Context(), id)
		if err != nil {
			t.Fatal(err)
		}
		if req.Kind != "rerank" || req.Status != terminal || req.Stream || req.ProtocolIn == nil || *req.ProtocolIn != protocol.ProtocolRerank {
			t.Fatalf("ledger request: %+v", req)
		}
		if status == 200 && (req.InputTokens == nil || *req.InputTokens != 6) {
			t.Fatalf("ledger usage: %+v", req)
		}
		if len(attempts) != len(wantAttempts) {
			t.Fatalf("attempts: %+v", attempts)
		}
		for i, attempt := range attempts {
			if attempt.Outcome != wantAttempts[i] {
				t.Fatalf("attempt %d: %+v", i, attempt)
			}
		}
		var cost sql.NullInt64
		if err := pool.QueryRowContext(t.Context(), "SELECT cost FROM capgate.requests WHERE id = $1", id).Scan(&cost); err != nil || cost != wantCost {
			t.Fatalf("ledger cost=%+v expected=%+v err=%v", cost, wantCost, err)
		}
	}
	charged := sql.NullInt64{Int64: 1000, Valid: true}
	t.Run("success", func(t *testing.T) {
		send(t, "rank", 200, ranked, "application/json", call.RequestOK, charged, call.AttemptOK)
	})
	for model := range invalid {
		t.Run(model, func(t *testing.T) {
			send(t, model, 200, ranked, "application/json", call.RequestOK, charged, call.AttemptRetryableError, call.AttemptOK)
		})
	}
	t.Run("exhausted", func(t *testing.T) {
		send(t, "only-invalid", 502, `"code":"upstream_error"`, "application/json", call.RequestUpstreamFailed, sql.NullInt64{}, call.AttemptRetryableError)
	})
	t.Run("capacity", func(t *testing.T) {
		release, ok := slots.TryAcquire("bge-rerank")
		if !ok {
			t.Fatal("expected free slot")
		}
		defer release()
		send(t, "rank", 429, `"code":"upstream_capacity"`, "application/json", call.RequestRejected, sql.NullInt64{Valid: true})
	})
}
