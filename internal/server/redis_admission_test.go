package server

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/tsukisic/capgate/internal/admission"
	"github.com/tsukisic/capgate/internal/admission/redistest"
	"github.com/tsukisic/capgate/internal/call"
	"github.com/tsukisic/capgate/internal/config"
	"github.com/tsukisic/capgate/internal/delegation"
	"github.com/tsukisic/capgate/internal/identity"
	"github.com/tsukisic/capgate/internal/ledger"
	"github.com/tsukisic/capgate/internal/metrics"
	"github.com/tsukisic/capgate/internal/pg/pgtest"
	"github.com/tsukisic/capgate/internal/protocol"
	"github.com/tsukisic/capgate/internal/tools/kb"
	"github.com/tsukisic/capgate/internal/wallet"
)

func TestDualInstanceRedisAdmissionTPMReserveTopUpAndSweep(t *testing.T) {
	const adminToken = "redis-admin-secret"
	const serviceToken = "redis-kb-service-secret"

	_, priv := mustTestEd25519(t)
	rdb, redisURL := redistest.Start(t)
	db := pgtest.Open(t)
	ctx := t.Context()

	var (
		inFlight      atomic.Int64
		maxInFlight   atomic.Int64
		blockUpstream atomic.Bool
		releaseChMu   sync.Mutex
		releaseCh     = make(chan struct{})
		enteredCh     = make(chan struct{}, 16)
		lastChatBody  atomic.Value
	)

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		bodyBytes, _ := io.ReadAll(r.Body)
		if r.URL.Path == "/v1/chat/completions" {
			lastChatBody.Store(string(bodyBytes))
		}
		cur := inFlight.Add(1)
		for {
			prev := maxInFlight.Load()
			if cur <= prev || maxInFlight.CompareAndSwap(prev, cur) {
				break
			}
		}
		defer inFlight.Add(-1)

		if blockUpstream.Load() {
			enteredCh <- struct{}{}
			releaseChMu.Lock()
			ch := releaseCh
			releaseChMu.Unlock()
			select {
			case <-ch:
			case <-r.Context().Done():
				return
			}
		}

		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/v1/chat/completions":
			// 10 prompt + 5 completion at 1M/MTok each => cost = 15 micro-units.
			_, _ = io.WriteString(w, `{"choices":[{"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":10,"completion_tokens":5,"total_tokens":15}}`)
		case "/v1/embeddings":
			_, _ = io.WriteString(w, `{"object":"list","data":[{"embedding":[0.1]}],"usage":{"prompt_tokens":8,"total_tokens":8}}`)
		case "/v1/rerank":
			_, _ = io.WriteString(w, `{"results":[{"index":0,"relevance_score":0.9}],"usage":{"prompt_tokens":4,"total_tokens":4}}`)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(upstream.Close)

	cfg := config.Config{
		Upstreams: []config.Upstream{
			{ID: "up-chat", Protocol: protocol.ProtocolChat, BaseURL: upstream.URL + "/v1", MaxConcurrency: 10},
			{ID: "up-embed", Protocol: protocol.ProtocolEmbedding, BaseURL: upstream.URL + "/v1", MaxConcurrency: 10},
			{ID: "up-rerank", Protocol: protocol.ProtocolRerank, BaseURL: upstream.URL + "/v1", MaxConcurrency: 10},
		},
		Capabilities: []config.Capability{
			{
				Name: "priced-chat", Kind: config.CapabilityChat,
				Candidates: []config.Candidate{{Upstream: "up-chat", Model: "m"}},
				Price: &config.PriceConfig{
					Currency:      "CNY",
					InputPerMTok:  new(int64(1_000_000)),
					OutputPerMTok: new(int64(1_000_000)),
				},
			},
			{
				Name: "embed-default", Kind: config.CapabilityEmbedding,
				Candidates: []config.Candidate{{Upstream: "up-embed", Model: "bge-m3"}},
				Price: &config.PriceConfig{
					Currency:     "CNY",
					InputPerMTok: new(int64(1_000_000)),
				},
			},
			{
				Name: "rerank-default", Kind: config.CapabilityRerank,
				Candidates: []config.Candidate{{Upstream: "up-rerank", Model: "bge-rerank"}},
				Price:      &config.PriceConfig{Currency: "CNY", PerCall: new(int64(1000))},
			},
		},
		Redis: config.RedisConfig{
			URL:                   redisURL,
			LeaseTTL:              5 * time.Second,
			RenewInterval:         1 * time.Second,
			EntitlementL1TTL:      30 * time.Second,
			EntitlementL1Size:     128,
			EntitlementL2TTL:      5 * time.Minute,
			NegativeKeyTTL:        60 * time.Second,
			NegativeKeyMaxEntries: 128,
			PGFallbackTimeout:     2 * time.Second,
		},
	}
	cfg.Auth.AdminToken = adminToken
	cfg.Auth.KBServiceToken = serviceToken
	cfg.Auth.Delegation.KeyID = "k1"
	cfg.Auth.Delegation.PrivateKey = priv

	log := slog.New(slog.DiscardHandler)
	pool, err := db.DB()
	if err != nil {
		t.Fatal(err)
	}
	readyPing := CompositePing(pool.PingContext, func(ctx context.Context) error { return rdb.Ping(ctx).Err() })

	// Construct TWO independent gateway instances (gwA and gwB) sharing PG + Redis.
	metricsA := metrics.New()
	accountingA := ledger.New(db)
	gwA := NewWithMetrics(log, readyPing, metricsA)
	RegisterRoutesWithOptions(gwA, cfg, db, nil, accountingA, log, Options{Redis: rdb, Metrics: metricsA})

	metricsB := metrics.New()
	accountingB := ledger.New(db)
	gwB := NewWithMetrics(log, readyPing, metricsB)
	RegisterRoutesWithOptions(gwB, cfg, db, nil, accountingB, log, Options{Redis: rdb, Metrics: metricsB})

	doReq := func(gw *gin.Engine, method, path, token string, headers map[string]string, body string, want int) *httptest.ResponseRecorder {
		t.Helper()
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		for k, v := range headers {
			req.Header.Set(k, v)
		}
		return serveKB(t, gw, req, want)
	}
	manage := func(method, path, body string, want int) *httptest.ResponseRecorder {
		t.Helper()
		return doReq(gwA, method, "/admin"+path, adminToken, nil, body, want)
	}

	manage("POST", "/projects", `{"id":"alpha","name":"Alpha"}`, 201)
	manage("POST", "/plans", `{"id":"plan-conc","project_id":"alpha","name":"Conc","capabilities":{"priced-chat":{},"embed-default":{},"rerank-default":{}},"max_concurrency":2,"enforce_balance":true}`, 201)
	manage("POST", "/consumers", `{"id":"alice","name":"Alice","project_id":"alpha","plan_id":"plan-conc","kind":"end_user"}`, 201)
	aliceKey := decodeTenantResponse[struct{ Key string }](t, manage("POST", "/consumers/alice/keys", "", 201)).Key

	// 1. Balance reservation + default 4096 output cap + 402 insufficient_balance + TopUp unblock.
	// Top up alice with 2000 micro-units: insufficient for default 4096 output reserve on priced-chat.
	doReq(gwA, "POST", "/admin/consumers/alice/topup", adminToken, map[string]string{"Idempotency-Key": "tu-small"}, `{"amount":2000}`, 201)

	chatNoMax := `{"model":"priced-chat","messages":[{"role":"user","content":"hello"}]}`
	w402 := doReq(gwA, "POST", "/v1/chat/completions", aliceKey, nil, chatNoMax, http.StatusPaymentRequired)
	if !strings.Contains(w402.Body.String(), `"code":"insufficient_balance"`) {
		t.Fatalf("expected insufficient_balance, got %s", w402.Body)
	}
	// Rejected admitting row must be marked rejected with cost 0.
	rejID := w402.Header().Get("X-Request-Id")
	var rejStatus string
	var rejCost int64
	if err := db.Raw(`SELECT status, cost FROM capgate.requests WHERE id = ?`, rejID).Row().Scan(&rejStatus, &rejCost); err != nil || rejStatus != "rejected" || rejCost != 0 {
		t.Fatalf("rejected row: status=%q cost=%d err=%v", rejStatus, rejCost, err)
	}

	// Top up alice with 50000 via gwA; Redis balance is refreshed immediately so gwB immediately unblocks!
	doReq(gwA, "POST", "/admin/consumers/alice/topup", adminToken, map[string]string{"Idempotency-Key": "tu-unblock"}, `{"amount":50000}`, 201)

	doReq(gwB, "POST", "/v1/chat/completions", aliceKey, nil, chatNoMax, http.StatusOK)

	// Verify forwarded upstream body enforced max_tokens=4096 to match the reserve assumption!
	var forwarded map[string]any
	if err := json.Unmarshal([]byte(lastChatBody.Load().(string)), &forwarded); err != nil {
		t.Fatal(err)
	}
	if forwarded["max_tokens"] != float64(4096) {
		t.Fatalf("expected enforced max_tokens=4096 in forwarded body, got %v (raw=%s)", forwarded["max_tokens"], lastChatBody.Load())
	}

	// Verify finalized pending before settler runs, then settle async outbox and verify pending == 0 and PG balance == 51985.
	if pending, _ := rdb.HGet(ctx, admission.WalletKey("alice"), "pending").Result(); pending != "15" {
		t.Fatalf("pending before settle = %q, want 15", pending)
	}
	admitter := admission.New(rdb, db, cfg.Redis, metrics.New(), log)
	drainUsageOutboxToSettler(t, db, admitter)
	if pending, _ := rdb.HGet(ctx, admission.WalletKey("alice"), "pending").Result(); pending != "0" {
		t.Fatalf("pending after settle = %q, want 0", pending)
	}
	bal, sum, ok, err := wallet.VerifyInvariant(ctx, db, "alice")
	if err != nil || !ok || bal != 51985 || sum != 51985 {
		t.Fatalf("alice invariant: bal=%d sum=%d ok=%t err=%v", bal, sum, ok, err)
	}

	// 2. Dual-instance concurrency test (max_concurrency=2): fire 6 concurrent requests across gwA & gwB.
	blockUpstream.Store(true)
	const totalReqs = 6
	codes := make([]int, totalReqs)
	bodies := make([]string, totalReqs)
	var wg sync.WaitGroup
	for i := range totalReqs {
		gw := gwA
		if i%2 == 1 {
			gw = gwB
		}
		wg.Go(func() {
			req := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"model":"priced-chat","max_tokens":10,"messages":[{"role":"user","content":"conc"}]}`))
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Authorization", "Bearer "+aliceKey)
			w := httptest.NewRecorder()
			gw.ServeHTTP(w, req)
			codes[i] = w.Code
			bodies[i] = w.Body.String()
		})
	}
	// Wait for 2 requests to reach upstream.
	for range 2 {
		select {
		case <-enteredCh:
		case <-time.After(3 * time.Second):
			t.Fatal("expected 2 requests to reach upstream")
		}
	}
	// Give remaining requests time to hit Redis and get rejected before unblocking.
	time.Sleep(150 * time.Millisecond)
	close(releaseCh)
	wg.Wait()
	blockUpstream.Store(false)

	if maxSeen := maxInFlight.Load(); maxSeen > 2 {
		t.Fatalf("dual-instance concurrency over-admitted: maxInFlight=%d, want <= 2", maxSeen)
	}
	okCount, conc429Count := 0, 0
	for i := range totalReqs {
		switch codes[i] {
		case http.StatusOK:
			okCount++
		case http.StatusTooManyRequests:
			if strings.Contains(bodies[i], `"code":"consumer_concurrency"`) {
				conc429Count++
			}
		}
	}
	if okCount != 2 || conc429Count != 4 {
		t.Fatalf("dual-instance concurrency split: ok=%d conc429=%d codes=%v", okCount, conc429Count, codes)
	}

	// 3. TPM limiting + Retry-After header across gwA and gwB.
	manage("POST", "/plans", `{"id":"plan-tpm","project_id":"alpha","name":"TPM","capabilities":{"priced-chat":{}},"max_concurrency":5,"tpm":100,"enforce_balance":false}`, 201)
	manage("POST", "/consumers", `{"id":"bob","name":"Bob","project_id":"alpha","plan_id":"plan-tpm","kind":"end_user"}`, 201)
	bobKey := decodeTenantResponse[struct{ Key string }](t, manage("POST", "/consumers/bob/keys", "", 201)).Key

	// Request 1 estimates ~30 + 60 = 90 tokens (<= 100 TPM) -> 200 OK.
	// Wait: after finish, actual tokens = 15 so TPM refunds back toward 100; so to test TPM burst
	// while in-flight, block request 1 at upstream and send request 2 to gwB!
	releaseChMu.Lock()
	releaseCh = make(chan struct{})
	releaseChMu.Unlock()
	blockUpstream.Store(true)
	tpmFirstDone := make(chan int, 1)
	go func() {
		req := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"model":"priced-chat","max_tokens":60,"messages":[{"role":"user","content":"tpm1"}]}`))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+bobKey)
		w := httptest.NewRecorder()
		gwA.ServeHTTP(w, req)
		tpmFirstDone <- w.Code
	}()
	select {
	case <-enteredCh:
	case <-time.After(3 * time.Second):
		t.Fatal("first TPM request did not reach upstream")
	}
	wTPM := doReq(gwB, "POST", "/v1/chat/completions", bobKey, nil, `{"model":"priced-chat","max_tokens":60,"messages":[{"role":"user","content":"tpm2"}]}`, http.StatusTooManyRequests)
	if !strings.Contains(wTPM.Body.String(), `"code":"tpm_exceeded"`) {
		t.Fatalf("expected tpm_exceeded, got %s", wTPM.Body)
	}
	retryAfter, err := strconv.Atoi(wTPM.Header().Get("Retry-After"))
	if err != nil || retryAfter < 1 {
		t.Fatalf("expected integer Retry-After >= 1, got %q (err=%v)", wTPM.Header().Get("Retry-After"), err)
	}
	close(releaseCh)
	blockUpstream.Store(false)
	if code := <-tpmFirstDone; code != http.StatusOK {
		t.Fatalf("first TPM request code = %d", code)
	}

	// 4. Sweep post-commit writes outbox, finalizes p:<rid>, and settler clears Redis p:<rid> + updates balance/version.
	// First settle any pending charges from section 2's concurrent requests so pending baseline is clean.
	drainUsageOutboxToSettler(t, db, admitter)
	staleTime := time.Now().Add(-10 * time.Minute)
	if err := accountingA.StartAdmitting(ctx, call.Call{
		ID: "req-swept", Protocol: protocol.ProtocolChat, Capability: "priced-chat", ReservedAmount: 500, StartedAt: staleTime,
	}, identity.Principal{ProjectID: "alpha", ConsumerID: "alice", CallerID: "alice", Kind: identity.KindEndUser}, "c", "t"); err != nil {
		t.Fatal(err)
	}
	if won, err := accountingA.PromoteToRunning(ctx, "req-swept"); err != nil || !won {
		t.Fatalf("promote req-swept: won=%t err=%v", won, err)
	}
	if err := rdb.HSet(ctx, admission.WalletKey("alice"), "p:req-swept", "reserved:500", "pending", "500").Err(); err != nil {
		t.Fatal(err)
	}
	sweepRes, err := accountingA.SweepWithCutoffs(ctx, time.Time{}, time.Now().Add(-time.Minute))
	if err != nil || sweepRes.RunningAbandoned != 1 {
		t.Fatalf("sweep: res=%+v err=%v", sweepRes, err)
	}
	if val, _ := rdb.HGet(ctx, admission.WalletKey("alice"), "p:req-swept").Result(); val != "finalized:500" {
		t.Fatalf("p:req-swept after sweep = %q, want finalized:500", val)
	}
	drainUsageOutboxToSettler(t, db, admitter)
	if exists, _ := rdb.HExists(ctx, admission.WalletKey("alice"), "p:req-swept").Result(); exists {
		t.Fatal("p:req-swept should be cleared from Redis after sweep settlement")
	}
	if pending, _ := rdb.HGet(ctx, admission.WalletKey("alice"), "pending").Result(); pending != "0" {
		t.Fatalf("pending after sweep settlement = %q, want 0", pending)
	}

	// 5. Verify /readyz (200) and /metrics exposition with bounded labels.
	serveKB(t, gwA, httptest.NewRequest("GET", "/readyz", nil), http.StatusOK)
	wMetrics := serveKB(t, gwA, httptest.NewRequest("GET", "/metrics", nil), http.StatusOK)
	metricsBody := wMetrics.Body.String()
	for _, wantMetric := range []string{
		"capgate_requests_total",
		"capgate_request_duration_seconds",
		"capgate_admission_total",
		"capgate_entitlement_cache_total",
		"capgate_apikey_cache_total",
		"capgate_wallet_cold_load_total",
	} {
		if !strings.Contains(metricsBody, wantMetric) {
			t.Fatalf("/metrics missing %s\n%s", wantMetric, metricsBody)
		}
	}
	for _, forbiddenLabel := range []string{"request_id=", "api_key="} {
		if strings.Contains(metricsBody, forbiddenLabel) {
			t.Fatalf("/metrics contains high-cardinality label %s", forbiddenLabel)
		}
	}
}

func TestLeaseRenewalSlowNonStreamingLongStreamAndLeaseLossCancel(t *testing.T) {
	const adminToken = "renew-admin-secret"
	const serviceToken = "renew-kb-service-secret"

	_, priv := mustTestEd25519(t)
	rdb, redisURL := redistest.Start(t)
	db := pgtest.Open(t)
	ctx := t.Context()

	upstreamStarted := make(chan string, 8)
	upstreamCanceled := make(chan string, 8)

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/embeddings":
			// Slow non-streaming embedding exceeding lease_ttl (600ms).
			select {
			case <-time.After(850 * time.Millisecond):
				w.Header().Set("Content-Type", "application/json")
				_, _ = io.WriteString(w, `{"object":"list","data":[{"embedding":[0.2]}],"usage":{"prompt_tokens":5,"total_tokens":5}}`)
			case <-r.Context().Done():
				upstreamCanceled <- "embed"
			}
		case "/v1/rerank":
			// Slow non-streaming rerank exceeding lease_ttl (600ms).
			select {
			case <-time.After(850 * time.Millisecond):
				w.Header().Set("Content-Type", "application/json")
				_, _ = io.WriteString(w, `{"results":[{"index":0,"relevance_score":0.88}],"usage":{"prompt_tokens":3,"total_tokens":3}}`)
			case <-r.Context().Done():
				upstreamCanceled <- "rerank"
			}
		case "/v1/chat/completions":
			bodyBytes, _ := io.ReadAll(r.Body)
			bodyStr := string(bodyBytes)
			switch {
			case strings.Contains(bodyStr, "long-stream"):
				w.Header().Set("Content-Type", "text/event-stream")
				flusher := w.(http.Flusher)
				chunks := []string{
					`data: {"id":"1","choices":[{"index":0,"delta":{"role":"assistant","content":"part1"}}]}`,
					`data: {"id":"1","choices":[{"index":0,"delta":{"content":"part2"}}]}`,
					`data: {"id":"1","choices":[{"index":0,"delta":{},"finish_reason":"stop"}],"usage":{"prompt_tokens":5,"completion_tokens":4,"total_tokens":9}}`,
					`data: [DONE]`,
				}
				for i, chunk := range chunks {
					_, _ = io.WriteString(w, chunk+"\n\n")
					flusher.Flush()
					if i == len(chunks)-1 {
						break
					}
					select {
					case <-time.After(300 * time.Millisecond):
					case <-r.Context().Done():
						upstreamCanceled <- "long-stream"
						return
					}
				}
			case strings.Contains(bodyStr, "lose-before-output"):
				upstreamStarted <- "lose-before-output"
				<-r.Context().Done()
				upstreamCanceled <- "lose-before-output"
			case strings.Contains(bodyStr, "lose-after-output"):
				w.Header().Set("Content-Type", "text/event-stream")
				flusher := w.(http.Flusher)
				_, _ = io.WriteString(w, "data: {\"id\":\"2\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"hello\"}}]}\n\n")
				flusher.Flush()
				upstreamStarted <- "lose-after-output"
				<-r.Context().Done()
				upstreamCanceled <- "lose-after-output"
			}
		}
	}))
	t.Cleanup(upstream.Close)

	cfg := config.Config{
		Upstreams: []config.Upstream{
			{ID: "up-chat", Protocol: protocol.ProtocolChat, BaseURL: upstream.URL + "/v1", MaxConcurrency: 4},
			{ID: "up-embed", Protocol: protocol.ProtocolEmbedding, BaseURL: upstream.URL + "/v1", MaxConcurrency: 4},
			{ID: "up-rerank", Protocol: protocol.ProtocolRerank, BaseURL: upstream.URL + "/v1", MaxConcurrency: 4},
		},
		Capabilities: []config.Capability{
			{Name: "chat-default", Kind: config.CapabilityChat, Candidates: []config.Candidate{{Upstream: "up-chat", Model: "m"}},
				Price: &config.PriceConfig{Currency: "CNY", InputPerMTok: new(int64(1_000_000)), OutputPerMTok: new(int64(1_000_000))}},
			{Name: "embed-default", Kind: config.CapabilityEmbedding, Candidates: []config.Candidate{{Upstream: "up-embed", Model: "bge-m3"}}},
			{Name: "rerank-default", Kind: config.CapabilityRerank, Candidates: []config.Candidate{{Upstream: "up-rerank", Model: "bge-rerank"}}},
		},
		Redis: config.RedisConfig{
			URL:               redisURL,
			LeaseTTL:          600 * time.Millisecond,
			RenewInterval:     150 * time.Millisecond,
			PGFallbackTimeout: 2 * time.Second,
		},
	}
	cfg.Auth.AdminToken = adminToken
	cfg.Auth.KBServiceToken = serviceToken
	cfg.Auth.Delegation.KeyID = "k1"
	cfg.Auth.Delegation.PrivateKey = priv

	log := slog.New(slog.DiscardHandler)
	m := metrics.New()
	accounting := ledger.New(db)
	router := NewWithMetrics(log, nil, m)
	RegisterRoutesWithOptions(router, cfg, db, nil, accounting, log, Options{Redis: rdb, Metrics: m})

	manage := func(method, path, body string, want int) *httptest.ResponseRecorder {
		t.Helper()
		req := httptest.NewRequest(method, "/admin"+path, strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+adminToken)
		req.Header.Set("Content-Type", "application/json")
		return serveKB(t, router, req, want)
	}
	manage("POST", "/projects", `{"id":"alpha","name":"Alpha"}`, 201)
	manage("POST", "/plans", `{"id":"plan-r","project_id":"alpha","name":"R","capabilities":{"chat-default":{},"embed-default":{},"rerank-default":{}},"max_concurrency":2,"enforce_balance":true}`, 201)
	manage("POST", "/consumers", `{"id":"alice","name":"Alice","project_id":"alpha","plan_id":"plan-r","kind":"end_user"}`, 201)
	aliceKey := decodeTenantResponse[struct{ Key string }](t, manage("POST", "/consumers/alice/keys", "", 201)).Key
	reqTopUp := httptest.NewRequest("POST", "/admin/consumers/alice/topup", strings.NewReader(`{"amount":100000}`))
	reqTopUp.Header.Set("Authorization", "Bearer "+adminToken)
	reqTopUp.Header.Set("Idempotency-Key", "renew-tu")
	serveKB(t, router, reqTopUp, 201)

	// 1. Slow non-streaming embedding & rerank (850ms > 600ms lease_ttl) both succeed via periodic renewal!
	for _, tc := range []struct{ path, body string }{
		{"/v1/embeddings", `{"model":"embed-default","input":"slow"}`},
		{"/v1/rerank", `{"model":"rerank-default","query":"q","documents":["a"]}`},
	} {
		req := httptest.NewRequest("POST", tc.path, strings.NewReader(tc.body))
		req.Header.Set("Authorization", "Bearer "+aliceKey)
		req.Header.Set("Content-Type", "application/json")
		serveKB(t, router, req, http.StatusOK)
	}

	// 2. Long streaming chat (~1000ms > 600ms lease_ttl) succeeds via periodic renewal!
	streamReq := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"model":"chat-default","stream":true,"max_tokens":20,"messages":[{"role":"user","content":"long-stream"}]}`))
	streamReq.Header.Set("Authorization", "Bearer "+aliceKey)
	streamReq.Header.Set("Content-Type", "application/json")
	wStream := serveKB(t, router, streamReq, http.StatusOK)
	if !strings.Contains(wStream.Body.String(), "part2") || !strings.Contains(wStream.Body.String(), "[DONE]") {
		t.Fatalf("long stream truncated: %s", wStream.Body)
	}
	// Settle long-stream's async usage event so pending starts at 0 before the lease-loss test.
	drainUsageOutboxToSettler(t, db, admission.New(rdb, db, cfg.Redis, m, log))

	// 3. Simulated consumer lease loss BEFORE first output -> cancels upstream, returns 502,
	// persists status='upstream_failed' (NEVER client_canceled), clears p:<rid>.
	loss1Done := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		req := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"model":"chat-default","max_tokens":20,"messages":[{"role":"user","content":"lose-before-output"}]}`))
		req.Header.Set("Authorization", "Bearer "+aliceKey)
		req.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		router.ServeHTTP(w, req)
		loss1Done <- w
	}()
	select {
	case <-upstreamStarted:
	case <-time.After(3 * time.Second):
		t.Fatal("lose-before-output did not reach upstream")
	}
	// Delete active consumer lease from Redis to simulate lease loss!
	if err := rdb.Del(ctx, admission.ConsumerLeaseKey("alice")).Err(); err != nil {
		t.Fatal(err)
	}
	select {
	case tag := <-upstreamCanceled:
		if tag != "lose-before-output" {
			t.Fatalf("unexpected canceled tag: %s", tag)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("upstream request was not canceled after consumer lease loss")
	}
	wLoss1 := <-loss1Done
	if wLoss1.Code != http.StatusBadGateway {
		t.Fatalf("lease loss before output HTTP status = %d, want 502 (body=%s)", wLoss1.Code, wLoss1.Body)
	}
	row1, _, _, err := accounting.Request(ctx, wLoss1.Header().Get("X-Request-Id"))
	if err != nil || row1.Status != call.RequestUpstreamFailed {
		t.Fatalf("lease loss before output ledger status = %q (want upstream_failed), err=%v", row1.Status, err)
	}
	if pending, _ := rdb.HGet(ctx, admission.WalletKey("alice"), "pending").Result(); pending != "0" {
		t.Fatalf("pending leaked after lease loss: %q", pending)
	}

	// 4. Simulated upstream lease loss AFTER first output in stream -> cancels upstream,
	// writes stream error frame, persists status='broken_after_output' (NEVER client_canceled).
	loss2Done := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		req := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"model":"chat-default","stream":true,"max_tokens":20,"messages":[{"role":"user","content":"lose-after-output"}]}`))
		req.Header.Set("Authorization", "Bearer "+aliceKey)
		req.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		router.ServeHTTP(w, req)
		loss2Done <- w
	}()
	select {
	case <-upstreamStarted:
	case <-time.After(3 * time.Second):
		t.Fatal("lose-after-output did not reach upstream")
	}
	if err := rdb.Del(ctx, admission.UpstreamLeaseKey("up-chat")).Err(); err != nil {
		t.Fatal(err)
	}
	select {
	case tag := <-upstreamCanceled:
		if tag != "lose-after-output" {
			t.Fatalf("unexpected canceled tag: %s", tag)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("upstream stream was not canceled after upstream lease loss")
	}
	wLoss2 := <-loss2Done
	if !strings.Contains(wLoss2.Body.String(), "hello") || !strings.Contains(wLoss2.Body.String(), `"upstream_stream_broken"`) {
		t.Fatalf("expected stream error frame after lease loss, got: %s", wLoss2.Body)
	}
	row2, _, _, err := accounting.Request(ctx, wLoss2.Header().Get("X-Request-Id"))
	if err != nil || row2.Status != call.RequestBrokenAfterOutput {
		t.Fatalf("lease loss after output ledger status = %q (want broken_after_output), err=%v", row2.Status, err)
	}

	// Verify renewal metrics recorded both ok and lost!
	wMetrics := serveKB(t, router, httptest.NewRequest("GET", "/metrics", nil), http.StatusOK)
	mb := wMetrics.Body.String()
	for _, want := range []string{
		`capgate_lease_renew_total{result="ok",scope="consumer"}`,
		`capgate_lease_renew_total{result="ok",scope="upstream"}`,
		`capgate_lease_renew_total{result="lost",scope="consumer"}`,
		`capgate_lease_renew_total{result="lost",scope="upstream"}`,
	} {
		if !strings.Contains(mb, want) {
			t.Fatalf("/metrics missing %s\n%s", want, mb)
		}
	}
}

func TestDelegatedTwoStepAdmissionNoDeadlockStep2ReleaseAndRedisFailClosed(t *testing.T) {
	const adminToken = "del-redis-admin"
	const serviceToken = "del-redis-service"

	_, priv := mustTestEd25519(t)
	signer, err := delegation.NewSigner("k1", priv)
	if err != nil {
		t.Fatal(err)
	}
	rdb, redisURL, stopRedis := redistest.StartControllable(t)
	db := pgtest.Open(t)
	ctx := t.Context()

	chatEntered := make(chan struct{}, 1)
	releaseChat := make(chan struct{})
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/v1/chat/completions":
			chatEntered <- struct{}{}
			<-releaseChat
			_, _ = io.WriteString(w, `{"choices":[{"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":2,"completion_tokens":1}}`)
		case "/v1/rerank":
			_, _ = io.WriteString(w, `{"results":[{"index":0,"relevance_score":0.9}],"usage":{"prompt_tokens":3,"total_tokens":3}}`)
		}
	}))
	t.Cleanup(upstream.Close)

	cfg := config.Config{
		Upstreams: []config.Upstream{
			{ID: "up-chat", Protocol: protocol.ProtocolChat, BaseURL: upstream.URL + "/v1", MaxConcurrency: 4},
			{ID: "up-rerank", Protocol: protocol.ProtocolRerank, BaseURL: upstream.URL + "/v1", MaxConcurrency: 4},
		},
		Capabilities: []config.Capability{
			{Name: "chat-default", Kind: config.CapabilityChat, Candidates: []config.Candidate{{Upstream: "up-chat", Model: "m"}}},
			{Name: "rerank-default", Kind: config.CapabilityRerank, Candidates: []config.Candidate{{Upstream: "up-rerank", Model: "bge-rerank"}},
				Price: &config.PriceConfig{Currency: "CNY", PerCall: new(int64(1000))}},
		},
		Redis: config.RedisConfig{
			URL:               redisURL,
			DialTimeout:       500 * time.Millisecond,
			ReadTimeout:       500 * time.Millisecond,
			WriteTimeout:      500 * time.Millisecond,
			LeaseTTL:          5 * time.Second,
			RenewInterval:     1 * time.Second,
			PGFallbackTimeout: 2 * time.Second,
		},
	}
	cfg.Auth.AdminToken = adminToken
	cfg.Auth.KBServiceToken = serviceToken
	cfg.Auth.Delegation.KeyID = "k1"
	cfg.Auth.Delegation.PrivateKey = priv

	log := slog.New(slog.DiscardHandler)
	pool, err := db.DB()
	if err != nil {
		t.Fatal(err)
	}
	readyPing := CompositePing(pool.PingContext, func(ctx context.Context) error { return rdb.Ping(ctx).Err() })

	kbClient, err := kb.New("127.0.0.1:1", serviceToken, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = kbClient.Close() })

	accountingA := ledger.New(db)
	gwA := NewWithMetrics(log, readyPing, metrics.New())
	RegisterRoutesWithOptions(gwA, cfg, db, kbClient, accountingA, log, Options{Redis: rdb})

	accountingB := ledger.New(db)
	gwB := NewWithMetrics(log, readyPing, metrics.New())
	RegisterRoutesWithOptions(gwB, cfg, db, nil, accountingB, log, Options{Redis: rdb})

	manage := func(method, path, body string, want int) *httptest.ResponseRecorder {
		t.Helper()
		req := httptest.NewRequest(method, "/admin"+path, strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+adminToken)
		req.Header.Set("Content-Type", "application/json")
		return serveKB(t, gwA, req, want)
	}
	manage("POST", "/projects", `{"id":"alpha","name":"Alpha"}`, 201)
	// alice has max_concurrency=1 and enforce_balance=true!
	manage("POST", "/plans", `{"id":"plan-one","project_id":"alpha","name":"One","capabilities":{"chat-default":{},"rerank-default":{},"search_knowledge":{}},"max_concurrency":1,"enforce_balance":true}`, 201)
	manage("POST", "/consumers", `{"id":"alice","name":"Alice","project_id":"alpha","plan_id":"plan-one","kind":"end_user"}`, 201)
	aliceKey := decodeTenantResponse[struct{ Key string }](t, manage("POST", "/consumers/alice/keys", "", 201)).Key

	// Top up alice with exactly 1000 (enough for ONE rerank call).
	tuReq := httptest.NewRequest("POST", "/admin/consumers/alice/topup", strings.NewReader(`{"amount":1000}`))
	tuReq.Header.Set("Authorization", "Bearer "+adminToken)
	tuReq.Header.Set("Idempotency-Key", "alice-1000")
	serveKB(t, gwA, tuReq, 201)

	const parentID = "parent-del-redis-1"
	if err := accountingA.StartTool(ctx, call.Call{
		ID: parentID, ToolCallID: "tc-1", Capability: "search_knowledge", StartedAt: time.Now(),
	}, identity.Principal{ProjectID: "alpha", ConsumerID: "alice", CallerID: "alice"}, "mcp", "trace-del"); err != nil {
		t.Fatal(err)
	}
	delTok, err := signer.Sign(delegation.IssueParams{
		ConsumerID: "alice", ProjectID: "alpha", RequestID: parentID, TraceID: "trace-del",
		ACL:         delegation.ACL{Read: delegation.ReadACL{Mode: delegation.ACLDenyAll}, Write: delegation.WriteACL{Mode: delegation.ACLDenyAll}},
		Caps:        []string{"rerank-default"},
		PermVersion: delegation.PermVersion{Consumer: 1, Plan: 1},
		ExpiresAt:   time.Now().Add(time.Minute),
	})
	if err != nil {
		t.Fatal(err)
	}

	// 1. Occupy alice's only concurrency slot (max_concurrency=1) on gwA.
	chatDone := make(chan int, 1)
	go func() {
		req := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"model":"chat-default","messages":[{"role":"user","content":"hold"}]}`))
		req.Header.Set("Authorization", "Bearer "+aliceKey)
		req.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		gwA.ServeHTTP(w, req)
		chatDone <- w.Code
	}()
	select {
	case <-chatEntered:
	case <-time.After(3 * time.Second):
		t.Fatal("chat did not enter upstream")
	}

	// 2. Delegated /v1/rerank callback on gwB MUST NOT deadlock (uses lease:c:{svc:kb}) and charges alice 1000!
	delReq1 := httptest.NewRequest("POST", "/v1/rerank", strings.NewReader(`{"model":"rerank-default","query":"q","documents":["d"]}`))
	delReq1.Header.Set("Authorization", "Bearer "+serviceToken)
	delReq1.Header.Set(delegation.HeaderOnBehalfOf, delTok)
	delReq1.Header.Set("Content-Type", "application/json")
	serveKB(t, gwB, delReq1, http.StatusOK)

	// 3. Second delegated /v1/rerank fails Step 2 (alice balance is now 0 < 1000 -> 402 insufficient_balance)
	// AND must immediately release Step 1's svc:kb slot!
	delReq2 := httptest.NewRequest("POST", "/v1/rerank", strings.NewReader(`{"model":"rerank-default","query":"q","documents":["d"]}`))
	delReq2.Header.Set("Authorization", "Bearer "+serviceToken)
	delReq2.Header.Set(delegation.HeaderOnBehalfOf, delTok)
	delReq2.Header.Set("Content-Type", "application/json")
	w402 := serveKB(t, gwB, delReq2, http.StatusPaymentRequired)
	if !strings.Contains(w402.Body.String(), `"code":"insufficient_balance"`) {
		t.Fatalf("expected insufficient_balance on step 2, got %s", w402.Body)
	}
	if card, err := rdb.ZCard(ctx, admission.ConsumerLeaseKey(identity.KBCallerID)).Result(); err != nil || card != 0 {
		t.Fatalf("svc:kb lease slot leaked after step-2 failure: card=%d err=%v", card, err)
	}

	close(releaseChat)
	if code := <-chatDone; code != http.StatusOK {
		t.Fatalf("held chat status = %d", code)
	}

	// 4. Verify /readyz is 200 while Redis is up, then STOP Redis and verify fail-closed 503!
	serveKB(t, gwA, httptest.NewRequest("GET", "/readyz", nil), http.StatusOK)
	stopRedis()

	serveKB(t, gwA, httptest.NewRequest("GET", "/readyz", nil), http.StatusServiceUnavailable)

	downReq := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"model":"chat-default","messages":[{"role":"user","content":"redis-down"}]}`))
	downReq.Header.Set("Authorization", "Bearer "+aliceKey)
	downReq.Header.Set("Content-Type", "application/json")
	w503 := serveKB(t, gwA, downReq, http.StatusServiceUnavailable)
	if !strings.Contains(w503.Body.String(), `"code":"admission_unavailable"`) {
		t.Fatalf("expected fail-closed admission_unavailable, got %s", w503.Body)
	}
	// Verify fail-closed request did not leave an active admitting row in PG.
	var status string
	if err := db.Raw(`SELECT status FROM capgate.requests WHERE id = ?`, w503.Header().Get("X-Request-Id")).Row().Scan(&status); err != nil || status != "rejected" {
		t.Fatalf("redis-down request ledger status = %q (want rejected), err=%v", status, err)
	}

	// Also verify /api/kb fails closed with 503 when Redis is down.
	kbDownReq := httptest.NewRequest("GET", "/api/kb/documents", nil)
	kbDownReq.Header.Set("Authorization", "Bearer "+aliceKey)
	wKB503 := serveKB(t, gwA, kbDownReq, http.StatusServiceUnavailable)
	if !strings.Contains(wKB503.Body.String(), "admission_unavailable") {
		t.Fatalf("expected kb admission_unavailable, got %s", wKB503.Body)
	}
	_ = fmt.Sprintf("verified %s", wKB503.Header().Get("X-Request-Id"))
}
