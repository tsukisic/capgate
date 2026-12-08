package server

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/tsukisic/capgate/internal/admission/redistest"
	"github.com/tsukisic/capgate/internal/config"
	"github.com/tsukisic/capgate/internal/ledger"
	"github.com/tsukisic/capgate/internal/metrics"
	"github.com/tsukisic/capgate/internal/observe"
	"github.com/tsukisic/capgate/internal/pg/pgtest"
	"github.com/tsukisic/capgate/internal/protocol"
	"github.com/tsukisic/capgate/internal/protocol/ir"
)

func TestSoftAffinityReordersCandidatesAndObservesMetrics(t *testing.T) {
	db := pgtest.Open(t)
	accounting := ledger.New(db)
	log := slog.New(slog.DiscardHandler)

	var u1Fail atomic.Bool
	var u2Fail atomic.Bool
	var u1Hits atomic.Int32
	var u2Hits atomic.Int32

	u1Body := encodeUpstream(t, protocol.ProtocolChat, ir.Result{
		Parts: []ir.Part{{Kind: ir.PartText, Text: "from-u1"}},
		Stop:  ir.StopReasonStop,
		Usage: &ir.Usage{InputTokens: 10, OutputTokens: 5, TotalTokens: 15},
	}, false)
	u2Body := encodeUpstream(t, protocol.ProtocolChat, ir.Result{
		Parts: []ir.Part{
			{Kind: ir.PartText, Text: "from-u2"},
			{Kind: ir.PartToolCall, CallID: "c1", Name: "search", Args: []byte(`{}`)},
		},
		Stop:  ir.StopReasonToolCalls,
		Usage: &ir.Usage{InputTokens: 10, OutputTokens: 5, TotalTokens: 15, CachedTokens: new(int64(8))},
	}, false)

	u1 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		u1Hits.Add(1)
		if u1Fail.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(`{"error":{"message":"u1 busy"}}`))
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(u1Body)
	}))
	defer u1.Close()

	u2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		u2Hits.Add(1)
		if u2Fail.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(`{"error":{"message":"u2 busy"}}`))
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(u2Body)
	}))
	defer u2.Close()

	cfg := config.Config{
		Upstreams: []config.Upstream{
			{ID: "u1", BaseURL: u1.URL, Protocol: protocol.ProtocolChat, MaxConcurrency: 4},
			{ID: "u2", BaseURL: u2.URL, Protocol: protocol.ProtocolChat, MaxConcurrency: 4},
		},
		Capabilities: []config.Capability{
			{
				Name: "chat-default",
				Kind: "chat",
				Candidates: []config.Candidate{
					{Upstream: "u1", Model: "m1"},
					{Upstream: "u2", Model: "m2"},
				},
			},
		},
	}
	cfg.Auth.AdminToken = "aff-admin"
	_, priv := mustTestEd25519(t)
	cfg.Auth.Delegation.KeyID = "k1"
	cfg.Auth.Delegation.PrivateKey = priv

	m := metrics.New()
	router := NewWithMetrics(log, nil, m)
	RegisterRoutesWithOptions(router, cfg, db, nil, accounting, log, Options{Metrics: m})

	manage := func(method, path, body string, want int) *httptest.ResponseRecorder {
		t.Helper()
		req := httptest.NewRequest(method, "/admin"+path, strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer aff-admin")
		req.Header.Set("Content-Type", "application/json")
		return serveKB(t, router, req, want)
	}
	manage("POST", "/projects", `{"id":"alpha","name":"Alpha"}`, 201)
	manage("POST", "/plans", `{"id":"p-aff","project_id":"alpha","name":"Aff","capabilities":{"chat-default":{}},"max_concurrency":4,"enforce_balance":false}`, 201)
	manage("POST", "/consumers", `{"id":"alice","name":"Alice","project_id":"alpha","plan_id":"p-aff","kind":"end_user"}`, 201)
	aliceKey := decodeTenantResponse[struct{ Key string }](t, manage("POST", "/consumers/alice/keys", "", 201)).Key

	postChat := func(traceID, body string) *httptest.ResponseRecorder {
		t.Helper()
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+aliceKey)
		if traceID != "" {
			req.Header.Set("X-Trace-Id", traceID)
		}
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("HTTP %d: %s", rec.Code, rec.Body.String())
		}
		return rec
	}

	// Turn 1 (no X-Trace-Id, uses IR AffinityFingerprint): u1 fails -> falls back to u2.
	turn1Body := `{"model":"chat-default","messages":[{"role":"system","content":"Be concise."},{"role":"user","content":"Check Redis"}]}`
	u1Fail.Store(true)
	rec1 := postChat("", turn1Body)
	if !strings.Contains(rec1.Body.String(), "from-u2") {
		t.Fatalf("turn 1 body = %s", rec1.Body.String())
	}
	if u1Hits.Load() != 1 || u2Hits.Load() != 1 {
		t.Fatalf("turn 1 hits = u1:%d u2:%d", u1Hits.Load(), u2Hits.Load())
	}

	// Turn 2 (still no X-Trace-Id, mid-tool-loop): u1 recovered, but IR fingerprint keeps u2 first.
	u1Fail.Store(false)
	turn2Body := `{"model":"chat-default","messages":[
		{"role":"system","content":"Be concise."},
		{"role":"user","content":"Check Redis"},
		{"role":"assistant","tool_calls":[{"id":"c1","type":"function","function":{"name":"search","arguments":"{}"}}]},
		{"role":"tool","tool_call_id":"c1","content":"ok"}
	]}`
	rec2 := postChat("", turn2Body)
	if !strings.Contains(rec2.Body.String(), "from-u2") {
		t.Fatalf("turn 2 expected sticky u2, got %s", rec2.Body.String())
	}
	if u1Hits.Load() != 1 || u2Hits.Load() != 2 {
		t.Fatalf("turn 2 should bypass u1 via affinity; hits u1:%d u2:%d", u1Hits.Load(), u2Hits.Load())
	}

	// Turn 3 with explicit trace ID: u1 fails -> u2 answers, then Turn 4 hits u2 with affinity_hit=true.
	u1Fail.Store(true)
	postChat("aff-trace", turn1Body)
	u1Fail.Store(false)
	postChat("aff-trace", turn2Body)

	// Turn 5 on same trace: preferred u2 fails -> falls back to u1 (affinity_hit=false), re-binding to u1.
	u2Fail.Store(true)
	rec5 := postChat("aff-trace", turn1Body)
	if !strings.Contains(rec5.Body.String(), "from-u1") {
		t.Fatalf("turn 5 expected fallback to u1, got %s", rec5.Body.String())
	}

	detail, err := observe.BuildTrace(t.Context(), db, "aff-trace", "alpha")
	if err != nil {
		t.Fatalf("BuildTrace: %v", err)
	}
	if len(detail.Requests) != 3 {
		t.Fatalf("expected 3 traced requests, got %d", len(detail.Requests))
	}
	if detail.Requests[0].Observation.Turn.AffinityHit {
		t.Fatal("turn 3 should not report affinity_hit")
	}
	if !detail.Requests[1].Observation.Turn.AffinityHit || !detail.Requests[1].Observation.Turn.InToolLoop {
		t.Fatalf("turn 4 expected affinity_hit=true and in_tool_loop=true, got %+v", detail.Requests[1].Observation.Turn)
	}
	if detail.Requests[2].Observation.Turn.AffinityHit {
		t.Fatalf("turn 5 fallback should report affinity_hit=false, got %+v", detail.Requests[2].Observation.Turn)
	}

	// Prometheus /metrics must expose upstream attempts and TTFT histograms.
	metricsRec := httptest.NewRecorder()
	router.ServeHTTP(metricsRec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	metricsBody := metricsRec.Body.String()
	for _, want := range []string{
		`capgate_upstream_attempts_total{outcome="ok",upstream="u2"}`,
		`capgate_upstream_attempts_total{outcome="retryable_error",upstream="u1"}`,
		`capgate_first_output_seconds_count{capability="chat-default"}`,
	} {
		if !strings.Contains(metricsBody, want) {
			t.Fatalf("missing metric %q in:\n%s", want, metricsBody)
		}
	}
}

func TestSoftAffinitySharedAcrossInstancesViaRedisAndImageTokenEstimate(t *testing.T) {
	db := pgtest.Open(t)
	rdb, _ := redistest.Start(t)
	log := slog.New(slog.DiscardHandler)

	var u1Fail atomic.Bool
	var u1Hits, u2Hits atomic.Int32
	okBody := encodeUpstream(t, protocol.ProtocolChat, ir.Result{
		Parts: []ir.Part{{Kind: ir.PartText, Text: "ok"}},
		Stop:  ir.StopReasonStop,
		Usage: &ir.Usage{InputTokens: 20, OutputTokens: 5, TotalTokens: 25},
	}, false)

	u1 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		u1Hits.Add(1)
		if u1Fail.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(`{"error":{"message":"u1 down"}}`))
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(okBody)
	}))
	defer u1.Close()

	u2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		u2Hits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(okBody)
	}))
	defer u2.Close()

	// Seed a multi-tenant consumer with TPM=10000 and enforce_balance=false so a
	// 120KiB base64 image request tests IR semantic input token estimation.
	if err := db.Exec(`
		INSERT INTO capgate.plans (id, project_id, name, capabilities, max_concurrency, tpm, enforce_balance)
		VALUES ('p-aff', 'default', 'aff-plan', '{"chat-default":{}}'::jsonb, 4, 10000, false)
	`).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Exec(`
		INSERT INTO capgate.consumers (id, project_id, name, kind, plan_id)
		VALUES ('c-aff', 'default', 'aff-user', 'end_user', 'p-aff')
	`).Error; err != nil {
		t.Fatal(err)
	}
	const rawKey = "gw_aff_test_secret_key"
	keyHash := sha256.Sum256([]byte(rawKey))
	if err := db.Exec(`
		INSERT INTO capgate.api_keys (id, consumer_id, key_hash, key_prefix)
		VALUES ('k-aff', 'c-aff', ?, 'gw_aff_')
	`, keyHash[:]).Error; err != nil {
		t.Fatal(err)
	}

	cfg := config.Config{
		Upstreams: []config.Upstream{
			{ID: "u1", BaseURL: u1.URL, Protocol: protocol.ProtocolChat, MaxConcurrency: 4},
			{ID: "u2", BaseURL: u2.URL, Protocol: protocol.ProtocolChat, MaxConcurrency: 4},
		},
		Capabilities: []config.Capability{
			{
				Name: "chat-default",
				Kind: "chat",
				Routing: config.RoutingConfig{
					Affinity: config.AffinitySession,
				},
				Candidates: []config.Candidate{
					{Upstream: "u1", Model: "m1"},
					{Upstream: "u2", Model: "m2"},
				},
			},
		},
	}
	cfg.Auth.AdminToken = "adm-token"

	gwA := New(log, nil)
	RegisterRoutesWithOptions(gwA, cfg, db, nil, ledger.New(db), log, Options{Redis: rdb})
	gwB := New(log, nil)
	RegisterRoutesWithOptions(gwB, cfg, db, nil, ledger.New(db), log, Options{Redis: rdb})

	send := func(router http.Handler, traceID string, payload map[string]any) *httptest.ResponseRecorder {
		t.Helper()
		raw, _ := json.Marshal(payload)
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", bytes.NewReader(raw))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+rawKey)
		req.Header.Set("X-Trace-Id", traceID)
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		return rec
	}

	// gwA Turn 1: u1 fails -> falls back to u2, stored in Redis.
	u1Fail.Store(true)
	if rec := send(gwA, "redis-trace", map[string]any{
		"model": "chat-default",
		"messages": []map[string]any{
			{"role": "user", "content": "hello"},
		},
	}); rec.Code != http.StatusOK {
		t.Fatalf("gwA turn 1 failed: %d %s", rec.Code, rec.Body.String())
	}

	// gwB Turn 2: u1 recovered, but Redis affinity routes directly to u2.
	u1Fail.Store(false)
	if rec := send(gwB, "redis-trace", map[string]any{
		"model": "chat-default",
		"messages": []map[string]any{
			{"role": "user", "content": "follow up"},
		},
	}); rec.Code != http.StatusOK {
		t.Fatalf("gwB turn 2 failed: %d %s", rec.Code, rec.Body.String())
	}
	if u1Hits.Load() != 1 || u2Hits.Load() != 2 {
		t.Fatalf("expected gwB to stick to u2 via Redis; hits u1:%d u2:%d", u1Hits.Load(), u2Hits.Load())
	}

	// A 120KiB base64 image has len(body)/3 ≈ 40000 > TPM(10000), but semantic
	// IR estimation bounds image tokens to 1000 so admission succeeds cleanly.
	recImg := send(gwA, "image-trace", map[string]any{
		"model":      "chat-default",
		"max_tokens": 256,
		"messages": []map[string]any{
			{
				"role": "user",
				"content": []map[string]any{
					{"type": "text", "text": "describe"},
					{"type": "image_url", "image_url": map[string]string{"url": "data:image/png;base64," + strings.Repeat("A", 120*1024)}},
				},
			},
		},
	})
	if recImg.Code != http.StatusOK {
		t.Fatalf("base64 image request unexpectedly rejected: %d %s", recImg.Code, recImg.Body.String())
	}

	// Oversized max_tokens exceeding safe integer bounds must return 400 invalid_request
	// before creating a ledger row, rather than failing later as 503 admission_unavailable.
	recHuge := send(gwA, "huge-max-tokens", map[string]any{
		"model":      "chat-default",
		"max_tokens": (1 << 53),
		"messages": []map[string]any{
			{"role": "user", "content": "hi"},
		},
	})
	if recHuge.Code != http.StatusBadRequest || !strings.Contains(recHuge.Body.String(), "invalid_request") {
		t.Fatalf("oversized max_tokens = %d %s, want 400 invalid_request", recHuge.Code, recHuge.Body.String())
	}
}
