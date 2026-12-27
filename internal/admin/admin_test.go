package admin

import (
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/tsukisic/capgate/internal/call"
	"github.com/tsukisic/capgate/internal/config"
	"github.com/tsukisic/capgate/internal/identity"
	"github.com/tsukisic/capgate/internal/ledger"
	"github.com/tsukisic/capgate/internal/outbox"
	"github.com/tsukisic/capgate/internal/pg/pgtest"
	"github.com/tsukisic/capgate/internal/pricing"
	"github.com/tsukisic/capgate/internal/protocol"
	"github.com/tsukisic/capgate/internal/rollup"
	"github.com/tsukisic/capgate/internal/settlement"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestWriteJSONUnencodableReturns500WithoutPanic(t *testing.T) {
	rec := httptest.NewRecorder()

	writeJSON(rec, http.StatusOK, make(chan int))

	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusInternalServerError)
	}
	if !strings.Contains(rec.Body.String(), "internal encoding error") {
		t.Fatalf("body = %q, want internal encoding error", rec.Body.String())
	}
}

func TestWriteJSONSuccess(t *testing.T) {
	rec := httptest.NewRecorder()

	writeJSON(rec, http.StatusCreated, map[string]string{"status": "ok"})

	if rec.Code != http.StatusCreated {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusCreated)
	}
	if got := rec.Header().Get("Content-Type"); got != "application/json; charset=utf-8" {
		t.Fatalf("Content-Type = %q, want application/json; charset=utf-8", got)
	}
	if got := rec.Body.String(); got != `{"status":"ok"}` {
		t.Fatalf("body = %q, want %q", got, `{"status":"ok"}`)
	}
}

func TestGetCapabilitiesStaticRoutingAndWeights(t *testing.T) {
	t.Setenv("CAP_KEY_A", "super-secret-value")
	cfg := config.Config{
		Upstreams: []config.Upstream{
			{ID: "u1", BaseURL: "https://u1.example/v1", Protocol: protocol.ProtocolChat, APIKeyEnv: "CAP_KEY_A", MaxConcurrency: 4},
			{ID: "u2", BaseURL: "https://u2.example/v1", Protocol: protocol.ProtocolResponses, APIKeyEnv: "CAP_KEY_B", MaxConcurrency: 2},
		},
		Capabilities: []config.Capability{
			{
				Name: "chat-default",
				Kind: config.CapabilityChat,
				Candidates: []config.Candidate{
					{Upstream: "u1", Model: "m1"},
				},
			},
			{
				Name: "chat-pool",
				Kind: config.CapabilityChat,
				Metadata: &config.CapabilityMetadata{
					DisplayName:     "Chat Pool",
					ContextWindow:   65536,
					MaxOutputTokens: 8192,
					ReasoningLevels: []string{"low", "high"},
				},
				Routing: config.RoutingConfig{
					Strategy: config.RouteWeighted,
					Affinity: config.AffinityWithinTurn,
					Cooldown: config.CooldownConfig{
						BaseDuration:     15 * time.Second,
						MaxDuration:      2 * time.Minute,
						FailureThreshold: 3,
					},
				},
				Candidates: []config.Candidate{
					{Upstream: "u1", Model: "m1", Weight: 3},
					{Upstream: "u2", Model: "m2", Weight: 0},
				},
			},
		},
	}

	h := New(nil, cfg, slog.New(slog.DiscardHandler))
	rec := httptest.NewRecorder()
	h.GetCapabilities(rec, httptest.NewRequest(http.MethodGet, "/admin/capabilities", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
	}
	raw := rec.Body.String()
	if strings.Contains(raw, "super-secret-value") {
		t.Fatalf("upstream secret leaked in /admin/capabilities: %s", raw)
	}
	if strings.Contains(raw, "cooldown") {
		t.Fatalf("dynamic/cooldown fields must not appear in /admin/capabilities: %s", raw)
	}

	var got Capabilities
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatalf("unmarshal capabilities: %v", err)
	}
	if len(got.Upstreams) != 2 || got.Upstreams[0].ID != "u1" || got.Upstreams[0].BaseURL != "https://u1.example/v1" ||
		got.Upstreams[0].Protocol != protocol.ProtocolChat || got.Upstreams[0].APIKeyEnv != "CAP_KEY_A" || got.Upstreams[0].MaxConcurrency != 4 {
		t.Fatalf("existing upstream fields changed: %+v", got.Upstreams)
	}
	if len(got.Capabilities) != 2 {
		t.Fatalf("capabilities len = %d, want 2", len(got.Capabilities))
	}

	// Default routing & default effective weight (=1); nil metadata omitted.
	c0 := got.Capabilities[0]
	if c0.Name != "chat-default" || c0.Kind != "chat" || c0.Metadata != nil ||
		c0.Routing.Strategy != config.RouteOrdered || c0.Routing.Affinity != config.AffinityAuto ||
		len(c0.Candidates) != 1 || c0.Candidates[0].Upstream != "u1" || c0.Candidates[0].Model != "m1" || c0.Candidates[0].Weight != 1 {
		t.Fatalf("default capability mismatch: %+v", c0)
	}

	// Verify metadata is omitted from JSON when nil and preserved when set.
	var rawCaps struct {
		Capabilities []map[string]any `json:"capabilities"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &rawCaps); err != nil {
		t.Fatalf("unmarshal raw capabilities: %v", err)
	}
	if _, exists := rawCaps.Capabilities[0]["metadata"]; exists {
		t.Fatalf("expected metadata omitted for chat-default, got %+v", rawCaps.Capabilities[0])
	}

	// Explicit routing, metadata & mixed explicit/default effective weights.
	c1 := got.Capabilities[1]
	if c1.Name != "chat-pool" || c1.Kind != "chat" ||
		c1.Metadata == nil || c1.Metadata.DisplayName != "Chat Pool" ||
		c1.Metadata.ContextWindow != 65536 || c1.Metadata.MaxOutputTokens != 8192 ||
		len(c1.Metadata.ReasoningLevels) != 2 || c1.Metadata.ReasoningLevels[0] != "low" || c1.Metadata.ReasoningLevels[1] != "high" ||
		c1.Routing.Strategy != config.RouteWeighted || c1.Routing.Affinity != config.AffinityWithinTurn ||
		len(c1.Candidates) != 2 ||
		c1.Candidates[0].Upstream != "u1" || c1.Candidates[0].Model != "m1" || c1.Candidates[0].Weight != 3 ||
		c1.Candidates[1].Upstream != "u2" || c1.Candidates[1].Model != "m2" || c1.Candidates[1].Weight != 1 {
		t.Fatalf("weighted capability mismatch: %+v", c1)
	}
}

func TestGetUsageReturnsAIMetrics(t *testing.T) {
	db := pgtest.Open(t)
	day := time.Date(2026, 12, 5, 9, 0, 0, 0, time.UTC)
	ttft := int64(140)
	zero := int64(0)
	if _, err := rollup.ApplyBatch(t.Context(), db, "capgate-rollup-admin-test", []outbox.UsageEvent{
		{
			EventID: "u-1", RequestID: "r-1", ConsumerID: "alice", Capability: "chat-default",
			InputTokens: 100, OutputTokens: 40, CachedTokens: 60, ReasoningTokens: 20,
			Cost: 500, Rerouted: true, FirstOutputMs: &ttft, FinishedAt: day,
		},
		{
			EventID: "u-2", RequestID: "r-2", ConsumerID: "alice", Capability: "chat-default",
			InputTokens: 50, OutputTokens: 10, Cost: 100, FirstOutputMs: &zero, FinishedAt: day,
		},
	}); err != nil {
		t.Fatalf("ApplyBatch: %v", err)
	}

	h := New(nil, config.Config{}, slog.New(slog.DiscardHandler)).WithDB(db)
	rec := httptest.NewRecorder()
	h.GetUsage(rec, httptest.NewRequest(http.MethodGet, "/admin/usage?consumer_id=alice&day=2026-12-05", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
	}

	// Verify exact snake_case JSON wire keys and numeric values.
	var rawResp struct {
		Items []map[string]any `json:"items"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &rawResp); err != nil {
		t.Fatalf("unmarshal raw usage: %v", err)
	}
	if len(rawResp.Items) != 1 {
		t.Fatalf("expected 1 usage item, got %+v", rawResp.Items)
	}
	item := rawResp.Items[0]
	for k, want := range map[string]float64{
		"calls":                2,
		"input_tokens":         150,
		"output_tokens":        50,
		"cost":                 600,
		"cached_tokens":        60,
		"reasoning_tokens":     20,
		"rerouted_calls":       1,
		"first_output_ms_sum":  140,
		"first_output_samples": 2,
	} {
		gotVal, ok := item[k].(float64)
		if !ok || gotVal != want {
			t.Fatalf("field %q = %v (ok=%t), want %v; full=%+v", k, item[k], ok, want, item)
		}
	}
}

func TestGetUsageNilDBReturns503(t *testing.T) {
	for _, tc := range []struct {
		name  string
		entry *ledger.Ledger
	}{
		{name: "nil ledger"},
		{name: "ledger without db", entry: ledger.New(nil)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := New(tc.entry, config.Config{}, slog.New(slog.DiscardHandler))
			rec := httptest.NewRecorder()
			h.GetUsage(rec, httptest.NewRequest(http.MethodGet, "/admin/usage?consumer_id=alice&day=2026-12-05", nil))
			if rec.Code != http.StatusServiceUnavailable {
				t.Fatalf("status = %d, want 503 (body=%s)", rec.Code, rec.Body.String())
			}
			var body map[string]string
			if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil || body["error"] != "usage is unavailable" {
				t.Fatalf("body = %q, err = %v", rec.Body.String(), err)
			}
		})
	}
}

func TestGetUsageIncludesPartialDeliveredStreamWithoutUsage(t *testing.T) {
	db := pgtest.Open(t)
	ctx := t.Context()

	l := ledger.New(db)
	settlement.ConfigureLedger(l, nil, config.Config{}, slog.New(slog.DiscardHandler))

	base := time.Date(2026, 12, 6, 9, 0, 0, 0, time.UTC)
	firstOut := base.Add(42 * time.Millisecond)
	p := identity.Principal{ProjectID: "p1", ConsumerID: "carol"}
	c := call.Call{ID: "req-partial-usage", Protocol: protocol.ProtocolChat, Capability: "chat-default", ReservedAmount: 500, StartedAt: base}
	if err := l.Start(ctx, c, p, "client", "trace"); err != nil {
		t.Fatal(err)
	}
	if _, err := l.FinishWithResult(c, call.Outcome{
		Status:        call.StatusBrokenStream,
		Rerouted:      true,
		FirstOutputAt: &firstOut,
		EndedAt:       base.Add(90 * time.Millisecond),
		Attempts: []call.Attempt{
			{Upstream: "u1", Model: "m1", Status: call.StatusUpstreamError, HTTPStatus: 503, StartedAt: base, EndedAt: base.Add(10 * time.Millisecond)},
			{Upstream: "u2", Model: "m2", Status: call.StatusBrokenStream, HTTPStatus: 200, FirstOutputAt: &firstOut, StartedAt: base.Add(10 * time.Millisecond), EndedAt: base.Add(90 * time.Millisecond)},
		},
	}, pricing.Snapshot{}); err != nil {
		t.Fatal(err)
	}

	var outboxRows []struct {
		Payload []byte
	}
	if err := db.Raw(`SELECT payload FROM capgate.outbox ORDER BY id ASC`).Scan(&outboxRows).Error; err != nil {
		t.Fatal(err)
	}
	if len(outboxRows) != 1 {
		t.Fatalf("outbox payloads = %d, want 1", len(outboxRows))
	}
	rec := &kgo.Record{Topic: "usage.v1", Partition: 0, Offset: 1, Key: []byte("carol"), Value: outboxRows[0].Payload}
	proc := rollup.NewProcessor(db, rollup.Config{Group: "capgate-rollup-partial"}, slog.New(slog.DiscardHandler))
	if prefix, pending, err := proc.ProcessPartition(ctx, []*kgo.Record{rec}); err != nil || prefix != rec || len(pending) != 0 {
		t.Fatalf("ProcessPartition: prefix=%v pending=%d err=%v", prefix, len(pending), err)
	}

	h := New(nil, config.Config{}, slog.New(slog.DiscardHandler)).WithDB(db)
	httpRec := httptest.NewRecorder()
	h.GetUsage(httpRec, httptest.NewRequest(http.MethodGet, "/admin/usage?consumer_id=carol&day=2026-12-06", nil))
	if httpRec.Code != http.StatusOK {
		t.Fatalf("status = %d body = %s", httpRec.Code, httpRec.Body.String())
	}
	var resp struct {
		Items []rollup.DailyUsage `json:"items"`
	}
	if err := json.Unmarshal(httpRec.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	if len(resp.Items) != 1 {
		t.Fatalf("items = %+v, want 1", resp.Items)
	}
	if got := resp.Items[0]; got.Calls != 1 || got.Cost != 0 || got.ReroutedCalls != 1 ||
		got.FirstOutputMsSum != 42 || got.FirstOutputSamples != 1 {
		t.Fatalf("partial stream /admin/usage mismatch: %+v", got)
	}
}
