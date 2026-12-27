package server

import (
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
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
	"github.com/tsukisic/capgate/internal/config"
	"github.com/tsukisic/capgate/internal/entitlement"
	"github.com/tsukisic/capgate/internal/identity"
	"github.com/tsukisic/capgate/internal/ledger"
	"github.com/tsukisic/capgate/internal/metrics"
	"github.com/tsukisic/capgate/internal/protocol"
	"github.com/tsukisic/capgate/internal/proxy"
	"github.com/tsukisic/capgate/internal/route"
	"github.com/tsukisic/capgate/internal/testkit"
	"github.com/tsukisic/capgate/internal/upstreamslots"
)

func TestRPMLimiterBurstRefillAndRetryAfter(t *testing.T) {
	now := time.Unix(1000, 0)
	limiter := NewRPMLimiter(60, 2, WithRPMClock(func() time.Time { return now }))

	for i := range 2 {
		if allowed, retry := limiter.Allow("alice"); !allowed || retry != 0 {
			t.Fatalf("burst request %d: allowed=%v retry=%d, want true/0", i, allowed, retry)
		}
	}
	if allowed, retry := limiter.Allow("alice"); allowed || retry != 1 {
		t.Fatalf("over-limit request: allowed=%v retry=%d, want false/1", allowed, retry)
	}
	if allowed, retry := limiter.Allow("bob"); !allowed || retry != 0 {
		t.Fatalf("independent tenant: allowed=%v retry=%d, want true/0", allowed, retry)
	}

	now = now.Add(500 * time.Millisecond)
	if allowed, retry := limiter.Allow("alice"); allowed || retry != 1 {
		t.Fatalf("half refill: allowed=%v retry=%d, want false/1", allowed, retry)
	}
	now = now.Add(500 * time.Millisecond)
	if allowed, retry := limiter.Allow("alice"); !allowed || retry != 0 {
		t.Fatalf("refilled token: allowed=%v retry=%d, want true/0", allowed, retry)
	}

	// 30 rpm = one token every 2 seconds; a fresh bucket's second request must
	// wait the full 2 seconds, then 1 second after half a token refills.
	slowNow := time.Unix(2000, 0)
	slow := NewRPMLimiter(30, 1, WithRPMClock(func() time.Time { return slowNow }))
	if allowed, _ := slow.Allow("carol"); !allowed {
		t.Fatal("first request should be allowed")
	}
	if allowed, retry := slow.Allow("carol"); allowed || retry != 2 {
		t.Fatalf("30rpm over-limit: allowed=%v retry=%d, want false/2", allowed, retry)
	}
	slowNow = slowNow.Add(time.Second)
	if allowed, retry := slow.Allow("carol"); allowed || retry != 1 {
		t.Fatalf("30rpm half refill: allowed=%v retry=%d, want false/1", allowed, retry)
	}
	slowNow = slowNow.Add(time.Second)
	if allowed, retry := slow.Allow("carol"); !allowed || retry != 0 {
		t.Fatalf("30rpm full refill: allowed=%v retry=%d, want true/0", allowed, retry)
	}
}

func TestRPMLimiterDefaultBurst(t *testing.T) {
	for _, tc := range []struct {
		rpm, want int
	}{
		{1, 1},
		{6, 1},
		{7, 2},
		{60, 10},
		{600, 100},
	} {
		if got := DefaultRPMBurst(tc.rpm); got != tc.want {
			t.Fatalf("DefaultRPMBurst(%d) = %d, want %d", tc.rpm, got, tc.want)
		}
	}

	now := time.Unix(3000, 0)
	limiter := NewRPMLimiter(60, 0, WithRPMClock(func() time.Time { return now }))
	for i := range 10 {
		if allowed, _ := limiter.Allow("alice"); !allowed {
			t.Fatalf("request %d within default burst denied", i)
		}
	}
	if allowed, retry := limiter.Allow("alice"); allowed || retry < 1 {
		t.Fatalf("default burst overflow: allowed=%v retry=%d", allowed, retry)
	}

	disabled := NewRPMLimiter(0, 0)
	for range 100 {
		if allowed, retry := disabled.Allow("any"); !allowed || retry != 0 {
			t.Fatalf("disabled limiter rejected: allowed=%v retry=%d", allowed, retry)
		}
	}
}

func TestRPMLimiterBoundedEntriesAndIdleEviction(t *testing.T) {
	now := time.Unix(4000, 0)
	limiter := NewRPMLimiter(60, 1,
		WithRPMClock(func() time.Time { return now }),
		WithRPMMaxEntries(3),
		WithRPMIdleTTL(time.Minute),
	)

	for i := range 20 {
		limiter.Allow(fmt.Sprintf("tenant-%d", i))
	}
	if got := len(limiter.buckets); got != 3 {
		t.Fatalf("bucket count after high cardinality = %d, want 3", got)
	}
	if _, ok := limiter.buckets["tenant-0"]; ok {
		t.Fatal("least recently used tenant should have been evicted")
	}
	if _, ok := limiter.buckets["tenant-19"]; !ok {
		t.Fatal("most recent tenant should remain cached")
	}

	now = now.Add(2 * time.Minute)
	limiter.Allow("fresh-tenant")
	if got := len(limiter.buckets); got != 1 {
		t.Fatalf("idle sweep bucket count = %d, want 1", got)
	}
	if _, ok := limiter.buckets["fresh-tenant"]; !ok {
		t.Fatal("fresh tenant bucket missing after idle sweep")
	}

	// Touching a key refreshes LRU position.
	now = time.Unix(5000, 0)
	lru := NewRPMLimiter(60, 1,
		WithRPMClock(func() time.Time { return now }),
		WithRPMMaxEntries(2),
	)
	lru.Allow("a")
	lru.Allow("b")
	lru.Allow("a")
	lru.Allow("c")
	if _, ok := lru.buckets["b"]; ok {
		t.Fatal("LRU entry b should have been evicted")
	}
	if _, ok := lru.buckets["a"]; !ok {
		t.Fatal("recently used entry a should remain")
	}
	if _, ok := lru.buckets["c"]; !ok {
		t.Fatal("new entry c should remain")
	}
}

func TestRPMLimiterConcurrentAccess(t *testing.T) {
	const (
		tenants         = 64
		goroutines      = 32
		callsPerRoutine = 200
		burst           = 3
	)
	limiter := NewRPMLimiter(600, burst, WithRPMClock(func() time.Time { return time.Unix(6000, 0) }))

	var allowed atomic.Int64
	var wg sync.WaitGroup
	for g := range goroutines {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := range callsPerRoutine {
				tenant := fmt.Sprintf("tenant-%d", (g+i)%tenants)
				if ok, retry := limiter.Allow(tenant); ok {
					allowed.Add(1)
				} else if retry < 1 {
					t.Errorf("denied request returned retry=%d", retry)
				}
			}
		}(g)
	}
	wg.Wait()

	if maxAllowed := int64(tenants * burst); allowed.Load() > maxAllowed {
		t.Fatalf("allowed %d requests with frozen clock, max possible %d", allowed.Load(), maxAllowed)
	}
	if len(limiter.buckets) > tenants {
		t.Fatalf("bucket count = %d, want <= %d", len(limiter.buckets), tenants)
	}
}

func TestV1RPMExceededRejectsStormBeforeLedgerAndRedis(t *testing.T) {
	gin.SetMode(gin.TestMode)
	log := slog.New(slog.DiscardHandler)

	cfg := config.Config{
		Upstreams: []config.Upstream{
			{ID: "up-chat", BaseURL: "http://127.0.0.1:1", Protocol: protocol.ProtocolChat, MaxConcurrency: 8},
			{ID: "up-embed", BaseURL: "http://127.0.0.1:1", Protocol: protocol.ProtocolEmbedding, MaxConcurrency: 8},
			{ID: "up-rerank", BaseURL: "http://127.0.0.1:1", Protocol: protocol.ProtocolRerank, MaxConcurrency: 8},
		},
		Capabilities: []config.Capability{
			{Name: "chat-cap", Kind: config.CapabilityChat, Candidates: []config.Candidate{{Upstream: "up-chat", Model: "chat-m"}}},
			{Name: "embed-cap", Kind: config.CapabilityEmbedding, Candidates: []config.Candidate{{Upstream: "up-embed", Model: "embed-m"}}},
			{Name: "rerank-cap", Kind: config.CapabilityRerank, Candidates: []config.Candidate{{Upstream: "up-rerank", Model: "rerank-m"}}},
		},
	}

	fakePG := testkit.NewFakePG(t, func(query string, _ []driver.NamedValue) (testkit.PGResult, error) {
		return testkit.PGResult{}, errors.New("unexpected PG write: " + query)
	})
	fakeRedis := testkit.NewFakeRedis()
	m := metrics.New()
	accounting := ledger.New(fakePG.DB())
	admitter := admission.New(fakeRedis.Client(), fakePG.DB(), config.RedisConfig{}, m, log)
	now := time.Unix(7000, 0)
	limiter := NewRPMLimiter(60, 1, WithRPMClock(func() time.Time { return now }))
	if allowed, _ := limiter.Allow("tenant-a"); !allowed {
		t.Fatal("failed to pre-drain tenant bucket")
	}

	router := NewWithMetrics(log, nil, m)
	v1 := NewV1(log, route.New(cfg), proxy.New(upstreamslots.New(cfg.Upstreams)), accounting).
		WithAdmission(admitter).
		WithMetrics(m).
		WithRPMLimiter(limiter)
	group := router.Group("/v1", func(c *gin.Context) {
		ctx := identity.WithContext(c.Request.Context(), identity.Principal{
			ProjectID: "alpha", ConsumerID: "tenant-a", Kind: identity.KindEndUser,
		})
		ctx = entitlement.WithContext(ctx, &entitlement.Snapshot{
			Plan: entitlement.Plan{Capabilities: map[string]json.RawMessage{
				"chat-cap":   json.RawMessage(`{}`),
				"embed-cap":  json.RawMessage(`{}`),
				"rerank-cap": json.RawMessage(`{}`),
			}},
			SlotKey:   "tenant-a",
			SlotLimit: 8,
		})
		c.Request = c.Request.WithContext(ctx)
		c.Next()
	})
	v1.Register(group)

	requests := []struct {
		path string
		body string
	}{
		{"/v1/chat/completions", `{"model":"chat-cap","messages":[{"role":"user","content":"hi"}]}`},
		{"/v1/responses", `{"model":"chat-cap","input":"hi"}`},
		{"/v1/embeddings", `{"model":"embed-cap","input":"hi"}`},
		{"/v1/rerank", `{"model":"rerank-cap","query":"q","documents":["a"]}`},
	}
	const stormPerEndpoint = 3
	totalRejected := 0
	for _, tc := range requests {
		for i := range stormPerEndpoint {
			rec := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodPost, tc.path, strings.NewReader(tc.body))
			req.Header.Set("Content-Type", "application/json")
			router.ServeHTTP(rec, req)
			retry, err := strconv.Atoi(rec.Header().Get("Retry-After"))
			if err != nil || rec.Code != http.StatusTooManyRequests || retry < 1 ||
				!strings.Contains(rec.Body.String(), `"code":"rpm_exceeded"`) {
				t.Fatalf("%s request %d: code=%d Retry-After=%q body=%s",
					tc.path, i, rec.Code, rec.Header().Get("Retry-After"), rec.Body.String())
			}
			totalRejected++
		}
	}

	if fakePG.QueryCount() != 0 {
		t.Fatalf("RPM rejects issued %d PG queries, want 0", fakePG.QueryCount())
	}
	if fakeRedis.CommandCount() != 0 {
		t.Fatalf("RPM rejects issued %d Redis commands, want 0", fakeRedis.CommandCount())
	}
	scrape := httptest.NewRecorder()
	m.Handler().ServeHTTP(scrape, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	wantMetric := fmt.Sprintf(`capgate_admission_total{result="rpm_exceeded"} %d`, totalRejected)
	if !strings.Contains(scrape.Body.String(), wantMetric) {
		t.Fatalf("metrics missing %q:\n%s", wantMetric, scrape.Body.String())
	}
}

func TestRPMLimiterIdleEvictionWaitsForBucketRefill(t *testing.T) {
	now := time.Unix(8000, 0)
	limiter := NewRPMLimiter(1, 100,
		WithRPMClock(func() time.Time { return now }),
		WithRPMIdleTTL(10*time.Minute),
	)
	for range 100 {
		if allowed, _ := limiter.Allow("alice"); !allowed {
			t.Fatal("burst request denied")
		}
	}
	if allowed, _ := limiter.Allow("alice"); allowed {
		t.Fatal("over-burst request allowed")
	}
	original := limiter.buckets["alice"]

	// At 1 rpm, 10 idle minutes only refills ~10 tokens, not the full burst.
	now = now.Add(10 * time.Minute)
	allowedCount := 0
	for range 150 {
		if allowed, _ := limiter.Allow("alice"); allowed {
			allowedCount++
		} else {
			break
		}
	}
	if allowedCount < 9 || allowedCount > 11 {
		t.Fatalf("allowed after 10m idle = %d, want about 10 (not a rebuilt burst of 100)", allowedCount)
	}
	if limiter.buckets["alice"] != original {
		t.Fatal("partially refilled bucket was swept before reaching full burst")
	}

	// Another 100 idle minutes fully refills the bucket, making it sweepable.
	now = now.Add(100 * time.Minute)
	if allowed, _ := limiter.Allow("alice"); !allowed {
		t.Fatal("fully refilled bucket request denied")
	}
	if limiter.buckets["alice"] == original {
		t.Fatal("fully refilled idle bucket was not swept")
	}
	if tokens := limiter.buckets["alice"].tokens; tokens < 98 || tokens > 100 {
		t.Fatalf("swept bucket was not recreated near full burst: tokens=%v", tokens)
	}
}
