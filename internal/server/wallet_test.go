package server

import (
	"database/sql"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/tsukisic/capgate/internal/admission"
	"github.com/tsukisic/capgate/internal/call"
	"github.com/tsukisic/capgate/internal/config"
	"github.com/tsukisic/capgate/internal/delegation"
	"github.com/tsukisic/capgate/internal/identity"
	"github.com/tsukisic/capgate/internal/ledger"
	"github.com/tsukisic/capgate/internal/pg/pgtest"
	"github.com/tsukisic/capgate/internal/pricing"
	"github.com/tsukisic/capgate/internal/protocol"
	"github.com/tsukisic/capgate/internal/settle"
	"github.com/tsukisic/capgate/internal/wallet"
	"github.com/twmb/franz-go/pkg/kgo"
	"gorm.io/gorm"
)

func drainUsageOutboxToSettler(t *testing.T, db *gorm.DB, admitter *admission.Admission) {
	t.Helper()
	type row struct {
		ID      int64
		Topic   string
		Key     string
		Payload []byte
	}
	var rows []row
	if err := db.Raw(`SELECT id, topic, key, payload FROM capgate.outbox WHERE published_at IS NULL AND topic = 'usage.v1' ORDER BY id`).Scan(&rows).Error; err != nil {
		t.Fatal(err)
	}
	if len(rows) == 0 {
		return
	}
	records := make([]*kgo.Record, len(rows))
	for i, r := range rows {
		records[i] = &kgo.Record{
			Topic:     r.Topic,
			Partition: 0,
			Offset:    int64(i),
			Key:       []byte(r.Key),
			Value:     r.Payload,
		}
	}
	proc := settle.NewProcessor(db, admitter, settle.Config{}, slog.New(slog.DiscardHandler))
	prefix, pending, err := proc.ProcessPartition(t.Context(), records)
	if err != nil || prefix != records[len(records)-1] || len(pending) != 0 {
		t.Fatalf("drainUsageOutboxToSettler: prefix=%v pending=%d err=%v", prefix, len(pending), err)
	}
	if err := db.Exec(`UPDATE capgate.outbox SET published_at = now() WHERE published_at IS NULL AND topic = 'usage.v1'`).Error; err != nil {
		t.Fatal(err)
	}
}

func TestAdminTopUpAndMultiTenantCharging(t *testing.T) {
	const adminToken = "wallet-admin-secret"
	const serviceToken = "wallet-kb-service-secret"

	_, priv := mustTestEd25519(t)
	signer, err := delegation.NewSigner("k1", priv)
	if err != nil {
		t.Fatal(err)
	}

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/v1/chat/completions":
			// 9 regular input + 3 cached input + 4 output -> ceil((9*2M + 3*0.5M + 4*8M)/1M) = 52 micro-units.
			_, _ = io.WriteString(w, `{"choices":[{"message":{"role":"assistant","content":"hi"},"finish_reason":"stop"}],"usage":{"prompt_tokens":12,"completion_tokens":4,"total_tokens":16,"prompt_tokens_details":{"cached_tokens":3},"completion_tokens_details":{"reasoning_tokens":2}}}`)
		case "/v1/rerank":
			_, _ = io.WriteString(w, `{"results":[{"index":0,"relevance_score":0.95}],"usage":{"prompt_tokens":6,"total_tokens":6}}`)
		case "/v1/fail/chat/completions":
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = io.WriteString(w, `{"error":{"message":"upstream down"}}`)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(upstream.Close)

	db := pgtest.Open(t)
	accounting := ledger.New(db)
	cfg := config.Config{
		Upstreams: []config.Upstream{
			{ID: "up-chat", Protocol: protocol.ProtocolChat, BaseURL: upstream.URL + "/v1", MaxConcurrency: 4},
			{ID: "up-fail", Protocol: protocol.ProtocolChat, BaseURL: upstream.URL + "/v1/fail", MaxConcurrency: 4},
			{ID: "up-rerank", Protocol: protocol.ProtocolRerank, BaseURL: upstream.URL + "/v1", MaxConcurrency: 4},
		},
		Capabilities: []config.Capability{
			{
				Name: "priced-chat", Kind: config.CapabilityChat,
				Candidates: []config.Candidate{{Upstream: "up-chat", Model: "m"}},
				Price: &config.PriceConfig{
					Currency:           "CNY",
					InputPerMTok:       new(int64(2_000_000)),
					CachedInputPerMTok: new(int64(500_000)),
					OutputPerMTok:      new(int64(8_000_000)),
				},
			},
			{
				Name: "free-chat", Kind: config.CapabilityChat,
				Candidates: []config.Candidate{{Upstream: "up-chat", Model: "m"}},
			},
			{
				Name: "failing-chat", Kind: config.CapabilityChat,
				Candidates: []config.Candidate{{Upstream: "up-fail", Model: "m"}},
				Price:      &config.PriceConfig{Currency: "CNY", PerCall: new(int64(500))},
			},
			{
				Name: "rerank-default", Kind: config.CapabilityRerank,
				Candidates: []config.Candidate{{Upstream: "up-rerank", Model: "bge-rerank"}},
				Price:      &config.PriceConfig{Currency: "CNY", PerCall: new(int64(1000))},
			},
		},
	}
	cfg.Auth.AdminToken = adminToken
	cfg.Auth.KBServiceToken = serviceToken
	cfg.Auth.Delegation.KeyID = "k1"
	cfg.Auth.Delegation.PrivateKey = priv

	log := slog.New(slog.DiscardHandler)
	router := New(log, nil)
	RegisterRoutes(router, cfg, db, nil, accounting, log)

	doReq := func(method, path, token string, headers map[string]string, body string, want int) *httptest.ResponseRecorder {
		t.Helper()
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		for k, v := range headers {
			req.Header.Set(k, v)
		}
		return serveKB(t, router, req, want)
	}
	manage := func(method, path, body string, want int) *httptest.ResponseRecorder {
		t.Helper()
		return doReq(method, "/admin"+path, adminToken, nil, body, want)
	}

	manage("POST", "/projects", `{"id":"alpha","name":"Alpha"}`, 201)
	manage("POST", "/plans", `{"id":"plan-a","project_id":"alpha","name":"Priced","capabilities":{"priced-chat":{},"free-chat":{},"failing-chat":{},"rerank-default":{}},"max_concurrency":4,"enforce_balance":true}`, 201)
	manage("POST", "/consumers", `{"id":"alice","name":"Alice","project_id":"alpha","plan_id":"plan-a","kind":"end_user"}`, 201)
	aliceKey := decodeTenantResponse[struct{ Key string }](t, manage("POST", "/consumers/alice/keys", "", 201)).Key

	// New consumer must have a zero-balance wallet provisioned in the same transaction.
	snap, err := wallet.Balance(t.Context(), db, "alice")
	if err != nil || snap.Balance != 0 || snap.Version != 0 {
		t.Fatalf("new consumer wallet: %+v, %v", snap, err)
	}

	// Non-admin tokens are rejected on topup.
	for _, tok := range []string{"", aliceKey, serviceToken} {
		doReq("POST", "/admin/consumers/alice/topup", tok, map[string]string{"Idempotency-Key": "unauth"}, `{"amount":100}`, 401)
	}

	// Validation errors -> 400.
	for _, tc := range []struct {
		name    string
		headers []string
		body    string
	}{
		{"missing idempotency key", nil, `{"amount":100}`},
		{"blank idempotency key", []string{"   "}, `{"amount":100}`},
		{"control char key", []string{"bad\x00key"}, `{"amount":100}`},
		{"duplicate idempotency header", []string{"k1", "k2"}, `{"amount":100}`},
		{"missing amount", []string{"k-missing"}, `{}`},
		{"null amount", []string{"k-null"}, `{"amount":null}`},
		{"zero amount", []string{"k-zero"}, `{"amount":0}`},
		{"negative amount", []string{"k-neg"}, `{"amount":-5}`},
		{"fractional amount", []string{"k-frac"}, `{"amount":1.5}`},
		{"over 53-bit amount", []string{"k-big"}, fmt.Sprintf(`{"amount":%d}`, pricing.MaxSafeAmount+1)},
		{"unknown field", []string{"k-extra"}, `{"amount":100,"extra":1}`},
	} {
		t.Run("bad_request/"+tc.name, func(t *testing.T) {
			req := httptest.NewRequest("POST", "/admin/consumers/alice/topup", strings.NewReader(tc.body))
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Authorization", "Bearer "+adminToken)
			for _, h := range tc.headers {
				req.Header.Add("Idempotency-Key", h)
			}
			serveKB(t, router, req, 400)
		})
	}

	// Missing consumer and service account -> 404.
	doReq("POST", "/admin/consumers/unknown/topup", adminToken, map[string]string{"Idempotency-Key": "k-404"}, `{"amount":100}`, 404)
	doReq("POST", "/admin/consumers/svc:kb/topup", adminToken, map[string]string{"Idempotency-Key": "k-svc"}, `{"amount":100}`, 404)

	// First top-up -> 201 Created.
	firstResp := doReq("POST", "/admin/consumers/alice/topup", adminToken, map[string]string{"Idempotency-Key": "topup-1"}, `{"amount":50000}`, 201)
	first := decodeTenantResponse[wallet.TopUpResult](t, firstResp)
	if first.EntryID <= 0 || first.ConsumerID != "alice" || first.Amount != 50000 ||
		first.Balance != 50000 || first.Version != 1 || first.IdempotencyKey != "topup-1" || first.Replayed {
		t.Fatalf("first topup: %+v", first)
	}

	// Serial replay with identical key and amount -> 200 OK, Replayed=true.
	replayResp := doReq("POST", "/admin/consumers/alice/topup", adminToken, map[string]string{"Idempotency-Key": "topup-1"}, `{"amount":50000}`, 200)
	replay := decodeTenantResponse[wallet.TopUpResult](t, replayResp)
	if !replay.Replayed || replay.EntryID != first.EntryID || replay.Balance != 50000 || replay.Version != 1 {
		t.Fatalf("serial replay: %+v", replay)
	}

	// Same key with different amount -> 409 Conflict.
	doReq("POST", "/admin/consumers/alice/topup", adminToken, map[string]string{"Idempotency-Key": "topup-1"}, `{"amount":60000}`, 409)

	// Concurrent replay with same key -> exactly one 201 and the rest 200.
	const parallel = 8
	start := make(chan struct{})
	codes := make([]int, parallel)
	results := make([]wallet.TopUpResult, parallel)
	var wg sync.WaitGroup
	for i := range parallel {
		wg.Go(func() {
			<-start
			req := httptest.NewRequest("POST", "/admin/consumers/alice/topup", strings.NewReader(`{"amount":50000}`))
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Authorization", "Bearer "+adminToken)
			req.Header.Set("Idempotency-Key", "topup-parallel")
			w := httptest.NewRecorder()
			router.ServeHTTP(w, req)
			codes[i] = w.Code
			results[i] = decodeTenantResponse[wallet.TopUpResult](t, w)
		})
	}
	close(start)
	wg.Wait()

	created := 0
	for i := range parallel {
		if codes[i] == 201 && !results[i].Replayed {
			created++
		} else if codes[i] != 200 || !results[i].Replayed {
			t.Fatalf("worker %d unexpected status=%d result=%+v", i, codes[i], results[i])
		}
		if results[i].Balance != 100000 || results[i].Version != 2 {
			t.Fatalf("worker %d balance/version: %+v", i, results[i])
		}
	}
	if created != 1 {
		t.Fatalf("expected 1 created response, got %d", created)
	}

	// Balance overflow on existing positive balance -> 400.
	doReq("POST", "/admin/consumers/alice/topup", adminToken, map[string]string{"Idempotency-Key": "topup-overflow"},
		fmt.Sprintf(`{"amount":%d}`, pricing.MaxSafeAmount), 400)

	// 1. Direct priced /v1/chat/completions -> deducts 52 micro-units from alice.
	chatResp := doReq("POST", "/v1/chat/completions", aliceKey, nil, `{"model":"priced-chat","messages":[{"role":"user","content":"hi"}]}`, 200)
	chatReqID := chatResp.Header().Get("X-Request-Id")

	// 2. Direct priced /v1/rerank -> deducts 1000 micro-units from alice.
	rerankResp := doReq("POST", "/v1/rerank", aliceKey, nil, `{"model":"rerank-default","query":"q","documents":["doc1"]}`, 200)
	rerankReqID := rerankResp.Header().Get("X-Request-Id")

	// 3. Delegated /v1/rerank callback from svc:kb on behalf of alice -> deducts 1000 from alice (not svc:kb).
	const parentID = "parent-tool-req"
	if err := accounting.StartTool(t.Context(), call.Call{
		ID: parentID, ToolCallID: "tc-wallet", Capability: "search_knowledge", StartedAt: time.Now(),
	}, identity.Principal{ProjectID: "alpha", ConsumerID: "alice", CallerID: "alice"}, "mcp", "trace-wallet"); err != nil {
		t.Fatal(err)
	}
	var cv, pv int64
	if err := db.Raw(`SELECT c.version, p.version FROM capgate.consumers c JOIN capgate.plans p ON p.id = c.plan_id WHERE c.id = 'alice'`).Row().Scan(&cv, &pv); err != nil {
		t.Fatal(err)
	}
	delToken, err := signer.Sign(delegation.IssueParams{
		ConsumerID:  "alice",
		ProjectID:   "alpha",
		RequestID:   parentID,
		TraceID:     "trace-wallet",
		ACL:         delegation.ACL{Read: delegation.ReadACL{Mode: delegation.ACLDenyAll}, Write: delegation.WriteACL{Mode: delegation.ACLDenyAll}},
		Caps:        []string{"rerank-default"},
		PermVersion: delegation.PermVersion{Consumer: cv, Plan: pv},
		ExpiresAt:   time.Now().Add(time.Minute),
	})
	if err != nil {
		t.Fatal(err)
	}
	delResp := doReq("POST", "/v1/rerank", serviceToken, map[string]string{
		delegation.HeaderOnBehalfOf: delToken,
		"X-Parent-Request-Id":       parentID,
	}, `{"model":"rerank-default","query":"q","documents":["doc1"]}`, 200)
	delReqID := delResp.Header().Get("X-Request-Id")

	// Drain async usage.v1 outbox events through Settler batch CTE.
	drainUsageOutboxToSettler(t, db, nil)

	// 4. Unpriced and failed calls must leave cost NULL and must not charge the wallet.
	freeResp := doReq("POST", "/v1/chat/completions", aliceKey, nil, `{"model":"free-chat","messages":[{"role":"user","content":"hi"}]}`, 200)
	failResp := doReq("POST", "/v1/chat/completions", aliceKey, nil, `{"model":"failing-chat","messages":[{"role":"user","content":"hi"}]}`, 500)
	drainUsageOutboxToSettler(t, db, nil)
	for _, unbilledID := range []string{freeResp.Header().Get("X-Request-Id"), failResp.Header().Get("X-Request-Id")} {
		var cost sql.NullInt64
		if err := db.Raw(`SELECT cost FROM capgate.requests WHERE id = ?`, unbilledID).Row().Scan(&cost); err != nil || cost.Valid {
			t.Fatalf("unbilled request %s: cost=%+v err=%v", unbilledID, cost, err)
		}
		var entries int64
		if err := db.Raw(`SELECT count(*) FROM capgate.wallet_entries WHERE request_id = ?`, unbilledID).Scan(&entries).Error; err != nil || entries != 0 {
			t.Fatalf("unbilled request %s wrote %d wallet entries", unbilledID, entries)
		}
	}

	// Verify per-request wallet entries.
	for id, wantAmount := range map[string]int64{
		chatReqID:   -52,
		rerankReqID: -1000,
		delReqID:    -1000,
	} {
		var consumerID, kind string
		var amount int64
		if err := db.Raw(`SELECT consumer_id, kind, amount FROM capgate.wallet_entries WHERE request_id = ?`, id).
			Row().Scan(&consumerID, &kind, &amount); err != nil {
			t.Fatalf("wallet entry for %s: %v", id, err)
		}
		if consumerID != "alice" || kind != "charge" || amount != wantAmount {
			t.Fatalf("entry %s: consumer=%s kind=%s amount=%d, want alice/charge/%d", id, consumerID, kind, amount, wantAmount)
		}
	}

	// Alice: 100000 - 52 - 1000 - 1000 = 97948; version = 2 (topups) + 1 (aggregated batch CTE) = 3.
	aliceSnap, err := wallet.Balance(t.Context(), db, "alice")
	if err != nil || aliceSnap.Balance != 97948 || aliceSnap.Version != 3 {
		t.Fatalf("alice final wallet: %+v, %v", aliceSnap, err)
	}
	bal, sum, ok, err := wallet.VerifyInvariant(t.Context(), db, "alice")
	if err != nil || !ok || bal != 97948 || sum != 97948 {
		t.Fatalf("alice invariant: bal=%d sum=%d ok=%t err=%v", bal, sum, ok, err)
	}

	// svc:kb wallet stays untouched at 0.
	svcSnap, err := wallet.Balance(t.Context(), db, "svc:kb")
	if err != nil || svcSnap.Balance != 0 || svcSnap.Version != 0 {
		t.Fatalf("svc:kb wallet should remain zero: %+v, %v", svcSnap, err)
	}
}
