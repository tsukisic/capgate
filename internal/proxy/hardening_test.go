package proxy

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tsukisic/capgate/internal/call"
	"github.com/tsukisic/capgate/internal/config"
	"github.com/tsukisic/capgate/internal/metrics"
	"github.com/tsukisic/capgate/internal/protocol"
	"github.com/tsukisic/capgate/internal/route"
	"github.com/tsukisic/capgate/internal/upstreamslots"
)

func makeHardeningCandidate(id, url string, proto protocol.Protocol) route.Candidate {
	return route.Candidate{
		Model: "m-" + id,
		Upstream: config.Upstream{
			ID:             id,
			BaseURL:        url,
			Protocol:       proto,
			APIKeyEnv:      "TEST_HARDENING_KEY",
			MaxConcurrency: 4,
		},
	}
}

func newHardeningProxy(cands ...route.Candidate) *Proxy {
	ups := make([]config.Upstream, len(cands))
	for i, c := range cands {
		ups[i] = c.Upstream
	}
	return New(upstreamslots.New(ups))
}

func TestUpstreamAuthErrorsFailoverAndConvergeTo502(t *testing.T) {
	t.Setenv("TEST_HARDENING_KEY", "fixture")

	for _, authStatus := range []int{http.StatusUnauthorized, http.StatusForbidden} {
		t.Run(fmt.Sprintf("http_%d_failover_and_single_502", authStatus), func(t *testing.T) {
			const secretLeak = "sk-secret-provider-key-leaked"
			authBad := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(authStatus)
				_, _ = fmt.Fprintf(w, `{"error":{"message":"invalid key %s"}}`, secretLeak)
			}))
			defer authBad.Close()

			// 1. Multi-candidate failover across same-protocol Chat, Responses, Embedding, Rerank & cross-protocol.
			cases := []struct {
				name        string
				entry       protocol.Protocol
				target      protocol.Protocol
				stream      bool
				req         Request
				goodBody    string
				contentType string
				wantSubstr  string
			}{
				{
					name:        "chat_same",
					entry:       protocol.ProtocolChat,
					target:      protocol.ProtocolChat,
					req:         fallbackRequest(t, protocol.ProtocolChat, false),
					goodBody:    `{"choices":[{"message":{"content":"ok-chat"},"finish_reason":"stop"}]}`,
					contentType: "application/json",
					wantSubstr:  "ok-chat",
				},
				{
					name:        "responses_same",
					entry:       protocol.ProtocolResponses,
					target:      protocol.ProtocolResponses,
					req:         fallbackRequest(t, protocol.ProtocolResponses, false),
					goodBody:    `{"id":"r1","status":"completed","output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":"ok-resp"}]}]}`,
					contentType: "application/json",
					wantSubstr:  "ok-resp",
				},
				{
					name:        "chat_to_responses_cross",
					entry:       protocol.ProtocolChat,
					target:      protocol.ProtocolResponses,
					stream:      true,
					req:         fallbackRequest(t, protocol.ProtocolChat, true),
					goodBody:    sseCompleteStream(protocol.ProtocolResponses),
					contentType: "text/event-stream",
					wantSubstr:  "hello",
				},
				{
					name:        "embedding_same",
					entry:       protocol.ProtocolEmbedding,
					target:      protocol.ProtocolEmbedding,
					req:         Request{Protocol: protocol.ProtocolEmbedding, Raw: []byte(`{"model":"emb","input":"hi"}`)},
					goodBody:    `{"data":[{"embedding":[0.1,0.2],"index":0}],"usage":{"prompt_tokens":2}}`,
					contentType: "application/json",
					wantSubstr:  `"embedding"`,
				},
				{
					name:        "rerank_same",
					entry:       protocol.ProtocolRerank,
					target:      protocol.ProtocolRerank,
					req:         Request{Protocol: protocol.ProtocolRerank, Raw: []byte(`{"model":"rr","query":"q","documents":["d1"]}`), Rerank: RerankLimits{Documents: 1, MaxResults: 1}},
					goodBody:    `{"results":[{"index":0,"relevance_score":0.9}],"usage":{"prompt_tokens":3,"total_tokens":3}}`,
					contentType: "application/json",
					wantSubstr:  `"relevance_score"`,
				},
			}

			for _, tc := range cases {
				t.Run(tc.name, func(t *testing.T) {
					good := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
						w.Header().Set("Content-Type", tc.contentType)
						_, _ = io.WriteString(w, tc.goodBody)
					}))
					defer good.Close()

					// Multi-candidate: fails over cleanly from 401/403 to healthy candidate.
					c1 := makeHardeningCandidate("bad", authBad.URL, tc.target)
					c2 := makeHardeningCandidate("good", good.URL, tc.target)
					rec := httptest.NewRecorder()
					inv := call.Call{ID: "auth-ok", Protocol: tc.entry, Capability: "cap", Stream: tc.stream, StartedAt: time.Now()}
					out := newHardeningProxy(c1, c2).DispatchCandidates(rec, httptest.NewRequest(http.MethodPost, "/", nil), inv, []route.Candidate{c1, c2}, tc.req)
					if out.Status != call.StatusSucceeded || len(out.Attempts) != 2 || rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), tc.wantSubstr) {
						t.Fatalf("failover failed: code=%d out=%+v body=%s", rec.Code, out, rec.Body.String())
					}

					// Single-candidate / exhausted: converges to 502 upstream_error without leaking upstream body.
					recSingle := httptest.NewRecorder()
					outSingle := newHardeningProxy(c1).DispatchCandidates(recSingle, httptest.NewRequest(http.MethodPost, "/", nil), inv, []route.Candidate{c1}, tc.req)
					if len(outSingle.Attempts) != 1 || recSingle.Code != http.StatusBadGateway {
						t.Fatalf("single-candidate status=%d out=%+v body=%s", recSingle.Code, outSingle, recSingle.Body.String())
					}
					body := recSingle.Body.String()
					if !strings.Contains(body, `"code":"upstream_error"`) || strings.Contains(body, secretLeak) {
						t.Fatalf("unexpected 502 body (leaked credential or wrong code): %s", body)
					}
				})
			}
		})
	}
}

func TestUpstream408Failover(t *testing.T) {
	t.Setenv("TEST_HARDENING_KEY", "fixture")

	bad408 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusRequestTimeout)
		_, _ = io.WriteString(w, `{"error":{"message":"upstream request timeout"}}`)
	}))
	defer bad408.Close()

	for _, tc := range []struct {
		name   string
		entry  protocol.Protocol
		target protocol.Protocol
		stream bool
		body   string
	}{
		{"same_chat", protocol.ProtocolChat, protocol.ProtocolChat, true, sseCompleteStream(protocol.ProtocolChat)},
		{"cross_chat_to_responses", protocol.ProtocolChat, protocol.ProtocolResponses, true, sseCompleteStream(protocol.ProtocolResponses)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			good := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "text/event-stream")
				_, _ = io.WriteString(w, tc.body)
			}))
			defer good.Close()

			c1 := makeHardeningCandidate("u1", bad408.URL, tc.target)
			c2 := makeHardeningCandidate("u2", good.URL, tc.target)
			rec := httptest.NewRecorder()
			inv := call.Call{ID: "req-408", Protocol: tc.entry, Capability: "cap", Stream: tc.stream, StartedAt: time.Now()}
			out := newHardeningProxy(c1, c2).DispatchCandidates(rec, httptest.NewRequest(http.MethodPost, "/", nil), inv, []route.Candidate{c1, c2}, fallbackRequest(t, tc.entry, tc.stream))
			if out.Status != call.StatusSucceeded || len(out.Attempts) != 2 || rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "hello") {
				t.Fatalf("408 failover failed: code=%d out=%+v body=%s", rec.Code, out, rec.Body.String())
			}
		})
	}
}

func TestAllPath429RetryAfter(t *testing.T) {
	t.Setenv("TEST_HARDENING_KEY", "fixture")

	paths := []struct {
		name   string
		entry  protocol.Protocol
		target protocol.Protocol
		stream bool
		req    Request
	}{
		{"same_chat", protocol.ProtocolChat, protocol.ProtocolChat, false, fallbackRequest(t, protocol.ProtocolChat, false)},
		{"same_responses", protocol.ProtocolResponses, protocol.ProtocolResponses, false, fallbackRequest(t, protocol.ProtocolResponses, false)},
		{"same_embedding", protocol.ProtocolEmbedding, protocol.ProtocolEmbedding, false, Request{Protocol: protocol.ProtocolEmbedding, Raw: []byte(`{"model":"e","input":"hi"}`)}},
		{"same_rerank", protocol.ProtocolRerank, protocol.ProtocolRerank, false, Request{Protocol: protocol.ProtocolRerank, Raw: []byte(`{"model":"r","query":"q","documents":["a"]}`), Rerank: RerankLimits{Documents: 1, MaxResults: 1}}},
		{"cross_chat_to_responses", protocol.ProtocolChat, protocol.ProtocolResponses, true, fallbackRequest(t, protocol.ProtocolChat, true)},
		{"cross_responses_to_chat", protocol.ProtocolResponses, protocol.ProtocolChat, false, fallbackRequest(t, protocol.ProtocolResponses, false)},
	}

	headers := []struct {
		name string
		raw  string
		want string
	}{
		{"valid_positive", "17", "17"},
		{"omitted", "", "1"},
		{"zero", "0", "1"},
		{"negative", "-5", "1"},
		{"invalid", "not-a-number", "1"},
	}

	for _, p := range paths {
		for _, h := range headers {
			t.Run(p.name+"/"+h.name, func(t *testing.T) {
				up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
					if h.raw != "" {
						w.Header().Set("Retry-After", h.raw)
					}
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(http.StatusTooManyRequests)
					_, _ = io.WriteString(w, `{"error":{"message":"slow down"}}`)
				}))
				defer up.Close()

				c1 := makeHardeningCandidate("u1", up.URL, p.target)
				rec := httptest.NewRecorder()
				inv := call.Call{ID: "ra-test", Protocol: p.entry, Capability: "cap", Stream: p.stream, StartedAt: time.Now()}
				_ = newHardeningProxy(c1).DispatchCandidates(rec, httptest.NewRequest(http.MethodPost, "/", nil), inv, []route.Candidate{c1}, p.req)
				if rec.Code != http.StatusTooManyRequests {
					t.Fatalf("status=%d, want 429; body=%s", rec.Code, rec.Body.String())
				}
				if got := rec.Header().Get("Retry-After"); got != h.want {
					t.Fatalf("Retry-After=%q, want %q", got, h.want)
				}
			})
		}
	}

	// Gateway-generated upstream_capacity 429: pure capacity defaults to "1",
	// whereas all-candidates-in-cooldown emits ceil(min remaining cooldown seconds).
	t.Run("upstream_capacity_vs_all_cooled_down", func(t *testing.T) {
		ups := []config.Upstream{
			{ID: "u1", Protocol: protocol.ProtocolChat, MaxConcurrency: 1},
			{ID: "u2", Protocol: protocol.ProtocolChat, MaxConcurrency: 1},
		}
		slots := upstreamslots.New(ups)
		rel1, _ := slots.TryAcquire("u1")
		defer rel1()
		rel2, _ := slots.TryAcquire("u2")
		defer rel2()
		p := New(slots)
		inv := call.Call{ID: "cap", Protocol: protocol.ProtocolChat, Capability: "cap", StartedAt: time.Now()}
		req := fallbackRequest(t, protocol.ProtocolChat, false)

		// Mixed (u1 healthy, u2 cooling) => pure capacity => Retry-After: "1".
		recCap := httptest.NewRecorder()
		p.DispatchCandidates(recCap, httptest.NewRequest(http.MethodPost, "/", nil), inv, []route.Candidate{
			{Upstream: ups[0], Model: "m1", CooldownRemaining: 0},
			{Upstream: ups[1], Model: "m2", CooldownRemaining: 25 * time.Second},
		}, req)
		if recCap.Code != http.StatusTooManyRequests || recCap.Header().Get("Retry-After") != "1" {
			t.Fatalf("pure capacity: code=%d Retry-After=%q", recCap.Code, recCap.Header().Get("Retry-After"))
		}

		// All candidates cooling (12.2s and 30s) => min remaining rounded up => Retry-After: "13".
		recCool := httptest.NewRecorder()
		p.DispatchCandidates(recCool, httptest.NewRequest(http.MethodPost, "/", nil), inv, []route.Candidate{
			{Upstream: ups[0], Model: "m1", CooldownRemaining: 12*time.Second + 200*time.Millisecond},
			{Upstream: ups[1], Model: "m2", CooldownRemaining: 30 * time.Second},
		}, req)
		if recCool.Code != http.StatusTooManyRequests || recCool.Header().Get("Retry-After") != "13" {
			t.Fatalf("all cooling: code=%d Retry-After=%q", recCool.Code, recCool.Header().Get("Retry-After"))
		}
	})
}

func TestFirstOutputTimeoutKeepAliveCooldownAnd504(t *testing.T) {
	t.Setenv("TEST_HARDENING_KEY", "fixture")

	// Server that sends ": keep-alive\n\n" comments every 10ms without ever emitting substantive output.
	fakeAlive := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		flusher, _ := w.(http.Flusher)
		ticker := time.NewTicker(10 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-r.Context().Done():
				return
			case <-ticker.C:
				_, _ = io.WriteString(w, ": keep-alive\n\n")
				if flusher != nil {
					flusher.Flush()
				}
			}
		}
	}))
	defer fakeAlive.Close()

	goodChat := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, sseCompleteStream(protocol.ProtocolChat))
	}))
	defer goodChat.Close()

	goodResp := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, sseCompleteStream(protocol.ProtocolResponses))
	}))
	defer goodResp.Close()

	// 1. 1x keep-alive timeout fails over without cooldown; interleaved 503 does not share streak; 2nd triggers cooldown.
	t.Run("keepalive_1x_no_cooldown_5xx_independent_2x_cooldown", func(t *testing.T) {
		cfg := config.Config{
			Upstreams: []config.Upstream{
				{ID: "u1", BaseURL: fakeAlive.URL, Protocol: protocol.ProtocolChat, APIKeyEnv: "TEST_HARDENING_KEY", MaxConcurrency: 4},
				{ID: "u2", BaseURL: goodChat.URL, Protocol: protocol.ProtocolChat, APIKeyEnv: "TEST_HARDENING_KEY", MaxConcurrency: 4},
			},
			Capabilities: []config.Capability{
				{
					Name: "cap",
					Kind: config.CapabilityChat,
					Routing: config.RoutingConfig{
						Strategy: config.RouteOrdered,
						Cooldown: config.CooldownConfig{
							BaseDuration:     15 * time.Second,
							MaxDuration:      time.Minute,
							FailureThreshold: 2,
						},
					},
					Candidates: []config.Candidate{
						{Upstream: "u1", Model: "m1"},
						{Upstream: "u2", Model: "m2"},
					},
				},
			},
		}
		m := metrics.New()
		rtr := route.New(cfg).WithCooldown(nil, m, slog.New(slog.DiscardHandler))
		p := New(upstreamslots.New(cfg.Upstreams)).
			WithFirstOutputTimeout(60 * time.Millisecond).
			WithAttemptObserver(rtr.ObserveAttempt)
		p.idleTimeout = 2 * time.Second

		inv := call.Call{ID: "fot-1", Protocol: protocol.ProtocolChat, Capability: "cap", Stream: true, StartedAt: time.Now()}
		req := fallbackRequest(t, protocol.ProtocolChat, true)

		// 1st keep-alive timeout: u1 fails over to u2, u1 is NOT cooled down yet.
		cands, _ := rtr.Plan(t.Context(), "cap", route.Target{}, false)
		rec1 := httptest.NewRecorder()
		out1 := p.DispatchCandidates(rec1, httptest.NewRequest(http.MethodPost, "/", nil), inv, cands, req)
		if out1.Status != call.StatusSucceeded || len(out1.Attempts) != 2 || out1.Attempts[0].Status != call.StatusUpstreamFirstOutputTimeout {
			t.Fatalf("1st keep-alive attempt: %+v", out1)
		}
		if rem := rtr.UpstreamCooldownRemaining(t.Context(), "cap", "u1"); rem != 0 {
			t.Fatalf("1x first_output_timeout unexpectedly cooled down u1: %v", rem)
		}

		// Interleaved 1x 503 on u1 must NOT share streak with first_output_timeout.
		rtr.ObserveAttempt(t.Context(), "cap", call.Attempt{
			Upstream: "u1", HTTPStatus: http.StatusServiceUnavailable, Status: call.StatusUpstreamError,
		})
		if rem := rtr.UpstreamCooldownRemaining(t.Context(), "cap", "u1"); rem != 0 {
			t.Fatalf("1x first_output_timeout + 1x 503 unexpectedly cooled down u1: %v", rem)
		}

		// 2nd keep-alive timeout: u1 reaches FailureThreshold=2 and enters first_output_timeout cooldown.
		cands, _ = rtr.Plan(t.Context(), "cap", route.Target{}, false)
		rec2 := httptest.NewRecorder()
		out2 := p.DispatchCandidates(rec2, httptest.NewRequest(http.MethodPost, "/", nil), inv, cands, req)
		if out2.Status != call.StatusSucceeded || len(out2.Attempts) != 2 || out2.Attempts[0].Status != call.StatusUpstreamFirstOutputTimeout {
			t.Fatalf("2nd keep-alive attempt: %+v", out2)
		}
		if rem := rtr.UpstreamCooldownRemaining(t.Context(), "cap", "u1"); rem <= 0 {
			t.Fatalf("2x first_output_timeout did not cool down u1")
		}
		nextPlan, _ := rtr.Plan(t.Context(), "cap", route.Target{}, false)
		if nextPlan[0].Upstream.ID != "u2" {
			t.Fatalf("expected u2 first while u1 is in first_output_timeout cooldown, got %+v", nextPlan)
		}

		mRec := httptest.NewRecorder()
		m.Handler().ServeHTTP(mRec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
		if !strings.Contains(mRec.Body.String(), `capgate_upstream_cooldown_total{reason="first_output_timeout",upstream="u1"} 1`) {
			t.Fatalf("missing first_output_timeout metric in:\n%s", mRec.Body.String())
		}
	})

	// 2. Final exhaustion maps to 504 Gateway Timeout across same-protocol & cross-protocol (including non-stream).
	for _, tc := range []struct {
		name   string
		entry  protocol.Protocol
		target protocol.Protocol
		stream bool
	}{
		{"same_chat_stream", protocol.ProtocolChat, protocol.ProtocolChat, true},
		{"same_responses_stream", protocol.ProtocolResponses, protocol.ProtocolResponses, true},
		{"cross_chat_to_responses_stream", protocol.ProtocolChat, protocol.ProtocolResponses, true},
		{"cross_chat_to_responses_nonstream", protocol.ProtocolChat, protocol.ProtocolResponses, false},
	} {
		t.Run("exhausted_504/"+tc.name, func(t *testing.T) {
			c1 := makeHardeningCandidate("u1", fakeAlive.URL, tc.target)
			p := newHardeningProxy(c1).WithFirstOutputTimeout(50 * time.Millisecond)
			p.idleTimeout = 2 * time.Second
			rec := httptest.NewRecorder()
			inv := call.Call{ID: "fot-504", Protocol: tc.entry, Capability: "cap", Stream: tc.stream, StartedAt: time.Now()}
			out := p.DispatchCandidates(rec, httptest.NewRequest(http.MethodPost, "/", nil), inv, []route.Candidate{c1}, fallbackRequest(t, tc.entry, tc.stream))
			if out.Status != call.StatusUpstreamFirstOutputTimeout || rec.Code != http.StatusGatewayTimeout {
				t.Fatalf("got status=%s code=%d body=%s, want upstream_first_output_timeout / 504", out.Status, rec.Code, rec.Body.String())
			}
		})
	}

	// 3. Cross-protocol downstream non-streaming stops timer on first substantive IR event
	// while still failing over if the stream breaks before completion.
	t.Run("cross_nonstream_stops_timer_and_preserves_failover", func(t *testing.T) {
		slowThenDone := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			flusher, _ := w.(http.Flusher)
			_, _ = io.WriteString(w, "event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\"part1\"}\n\n")
			if flusher != nil {
				flusher.Flush()
			}
			// Wait longer than FirstOutputTimeout (50ms) after first output; must NOT time out.
			time.Sleep(90 * time.Millisecond)
			_, _ = io.WriteString(w, "event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\"}}\n\n")
		}))
		defer slowThenDone.Close()

		c1 := makeHardeningCandidate("slow", slowThenDone.URL, protocol.ProtocolResponses)
		p := newHardeningProxy(c1).WithFirstOutputTimeout(50 * time.Millisecond)
		p.idleTimeout = 2 * time.Second
		rec := httptest.NewRecorder()
		inv := call.Call{ID: "cross-ns-ok", Protocol: protocol.ProtocolChat, Capability: "cap", Stream: false, StartedAt: time.Now()}
		out := p.DispatchCandidates(rec, httptest.NewRequest(http.MethodPost, "/", nil), inv, []route.Candidate{c1}, fallbackRequest(t, protocol.ProtocolChat, false))
		if out.Status != call.StatusSucceeded || rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "part1") {
			t.Fatalf("cross non-stream should have stopped timer on first delta: code=%d out=%+v body=%s", rec.Code, out, rec.Body.String())
		}

		// If first candidate emits first delta (stopping timer) and then drops before completion, it still fails over.
		dropAfterDelta := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = io.WriteString(w, "event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\"partial\"}\n\n")
		}))
		defer dropAfterDelta.Close()
		cDrop := makeHardeningCandidate("drop", dropAfterDelta.URL, protocol.ProtocolResponses)
		cGood := makeHardeningCandidate("good", goodResp.URL, protocol.ProtocolResponses)
		p2 := newHardeningProxy(cDrop, cGood).WithFirstOutputTimeout(50 * time.Millisecond)
		rec2 := httptest.NewRecorder()
		out2 := p2.DispatchCandidates(rec2, httptest.NewRequest(http.MethodPost, "/", nil), inv, []route.Candidate{cDrop, cGood}, fallbackRequest(t, protocol.ProtocolChat, false))
		if out2.Status != call.StatusSucceeded || len(out2.Attempts) != 2 || !strings.Contains(rec2.Body.String(), "hello") || strings.Contains(rec2.Body.String(), "partial") {
			t.Fatalf("cross non-stream failover broken: out=%+v body=%s", out2, rec2.Body.String())
		}
	})

	// 4. Parent ctx cancellation / deadline is strictly separated from child FirstOutputTimeout.
	t.Run("parent_cancel_attribution_and_timer_race_free", func(t *testing.T) {
		c1 := makeHardeningCandidate("u1", fakeAlive.URL, protocol.ProtocolChat)
		p := newHardeningProxy(c1).WithFirstOutputTimeout(200 * time.Millisecond)
		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Millisecond)
		defer cancel()
		rec := httptest.NewRecorder()
		inv := call.Call{ID: "parent-dl", Protocol: protocol.ProtocolChat, Capability: "cap", Stream: true, StartedAt: time.Now()}
		out := p.DispatchCandidates(rec, httptest.NewRequest(http.MethodPost, "/", nil).WithContext(ctx), inv, []route.Candidate{c1, c1}, fallbackRequest(t, protocol.ProtocolChat, true))
		if out.Status != call.StatusRequestTimeout || len(out.Attempts) != 1 || rec.Code != http.StatusGatewayTimeout {
			t.Fatalf("parent deadline misclassified: out=%+v code=%d", out, rec.Code)
		}

		// Tight race between first output arrival and timer expiry under -race.
		racy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			time.Sleep(5 * time.Millisecond)
			_, _ = io.WriteString(w, sseCompleteStream(protocol.ProtocolChat))
		}))
		defer racy.Close()
		cRace := makeHardeningCandidate("race", racy.URL, protocol.ProtocolChat)
		pRace := newHardeningProxy(cRace).WithFirstOutputTimeout(5 * time.Millisecond)
		for range 15 {
			w := httptest.NewRecorder()
			res := pRace.DispatchCandidates(w, httptest.NewRequest(http.MethodPost, "/", nil), inv, []route.Candidate{cRace}, fallbackRequest(t, protocol.ProtocolChat, true))
			switch res.Status {
			case call.StatusSucceeded:
				if w.Code != http.StatusOK || res.FirstOutputAt == nil {
					t.Fatalf("succeeded inconsistency: code=%d res=%+v", w.Code, res)
				}
			case call.StatusUpstreamFirstOutputTimeout:
				if w.Code != http.StatusGatewayTimeout || res.FirstOutputAt != nil || strings.Contains(w.Body.String(), "hello") {
					t.Fatalf("timeout inconsistency: code=%d res=%+v body=%s", w.Code, res, w.Body.String())
				}
			default:
				t.Fatalf("unexpected race status: %+v", res)
			}
		}
	})
}

func TestInStreamRateLimitErrorPreAndPostCommit(t *testing.T) {
	t.Setenv("TEST_HARDENING_KEY", "fixture")

	type rlVariant struct {
		name      string
		entry     protocol.Protocol
		target    protocol.Protocol
		errorSSE  string
		errorHint string
	}
	variants := []rlVariant{
		{
			name:      "chat_same_wire_error",
			entry:     protocol.ProtocolChat,
			target:    protocol.ProtocolChat,
			errorSSE:  "data: {\"error\":{\"message\":\"rate limited in stream\",\"type\":\"rate_limit_error\",\"code\":\"rate_limit_exceeded\"}}\n\n",
			errorHint: `"type":"rate_limit_error"`,
		},
		{
			name:      "responses_same_top_level_error",
			entry:     protocol.ProtocolResponses,
			target:    protocol.ProtocolResponses,
			errorSSE:  "event: error\ndata: {\"type\":\"error\",\"code\":\"rate_limit_exceeded\",\"message\":\"rate limited in stream\"}\n\n",
			errorHint: `"code":"rate_limit_exceeded"`,
		},
		{
			name:      "responses_same_response_failed",
			entry:     protocol.ProtocolResponses,
			target:    protocol.ProtocolResponses,
			errorSSE:  "event: response.failed\ndata: {\"type\":\"response.failed\",\"response\":{\"status\":\"failed\",\"error\":{\"type\":\"rate_limit_error\",\"code\":\"rate_limit_exceeded\",\"message\":\"rate limited in stream\"}}}\n\n",
			errorHint: `"type":"response.failed"`,
		},
		{
			name:      "cross_chat_to_responses_failed",
			entry:     protocol.ProtocolChat,
			target:    protocol.ProtocolResponses,
			errorSSE:  "event: response.failed\ndata: {\"type\":\"response.failed\",\"response\":{\"status\":\"failed\",\"error\":{\"type\":\"rate_limit_error\",\"code\":\"rate_limit_exceeded\",\"message\":\"rate limited in stream\"}}}\n\n",
			errorHint: `"type":"gateway_error"`,
		},
		{
			name:      "cross_responses_to_chat_wire_error",
			entry:     protocol.ProtocolResponses,
			target:    protocol.ProtocolChat,
			errorSSE:  "data: {\"error\":{\"message\":\"rate limited in stream\",\"type\":\"rate_limit_error\"}}\n\n",
			errorHint: `"type":"response.failed"`,
		},
	}

	for _, v := range variants {
		t.Run(v.name+"/pre_commit_failover_and_exhausted_429", func(t *testing.T) {
			bad := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "text/event-stream")
				// Emit metadata-only frame first, then rate_limit_error before any substantive output.
				_, _ = io.WriteString(w, sseMetadataOnly(v.target)+v.errorSSE)
			}))
			defer bad.Close()

			good := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "text/event-stream")
				_, _ = io.WriteString(w, sseCompleteStream(v.target))
			}))
			defer good.Close()

			cfg := config.Config{
				Upstreams: []config.Upstream{
					{ID: "u1", BaseURL: bad.URL, Protocol: v.target, APIKeyEnv: "TEST_HARDENING_KEY", MaxConcurrency: 4},
					{ID: "u2", BaseURL: good.URL, Protocol: v.target, APIKeyEnv: "TEST_HARDENING_KEY", MaxConcurrency: 4},
				},
				Capabilities: []config.Capability{
					{
						Name: "cap",
						Kind: config.CapabilityChat,
						Candidates: []config.Candidate{
							{Upstream: "u1", Model: "m1"},
							{Upstream: "u2", Model: "m2"},
						},
					},
				},
			}
			rtr := route.New(cfg)
			p := New(upstreamslots.New(cfg.Upstreams)).WithAttemptObserver(rtr.ObserveAttempt)

			cands, _ := rtr.Plan(t.Context(), "cap", route.Target{}, false)
			rec := httptest.NewRecorder()
			inv := call.Call{ID: "rl-pre", Protocol: v.entry, Capability: "cap", Stream: true, StartedAt: time.Now()}
			out := p.DispatchCandidates(rec, httptest.NewRequest(http.MethodPost, "/", nil), inv, cands, fallbackRequest(t, v.entry, true))
			if out.Status != call.StatusSucceeded || len(out.Attempts) != 2 || !out.Attempts[0].RateLimited {
				t.Fatalf("pre-commit failover failed: out=%+v", out)
			}
			if strings.Contains(rec.Body.String(), "rate limited in stream") || !strings.Contains(rec.Body.String(), "hello") {
				t.Fatalf("private buffer leaked or missing second candidate output: %s", rec.Body.String())
			}
			if rem := rtr.UpstreamCooldownRemaining(t.Context(), "cap", "u1"); rem <= 0 {
				t.Fatal("pre-commit in-stream rate_limit_error did not immediately cool down u1")
			}

			// Single-candidate exhaustion: returns clean 429 + Retry-After: 1 (no 200 SSE leaked).
			recSingle := httptest.NewRecorder()
			outSingle := p.DispatchCandidates(recSingle, httptest.NewRequest(http.MethodPost, "/", nil), inv, cands[:1], fallbackRequest(t, v.entry, true))
			if len(outSingle.Attempts) != 1 || recSingle.Code != http.StatusTooManyRequests || recSingle.Header().Get("Retry-After") != "1" {
				t.Fatalf("exhausted pre-commit rate limit: code=%d ra=%q body=%s", recSingle.Code, recSingle.Header().Get("Retry-After"), recSingle.Body.String())
			}
			var errJSON struct {
				Error struct{ Code, Message string } `json:"error"`
			}
			if err := json.Unmarshal(recSingle.Body.Bytes(), &errJSON); err != nil || errJSON.Error.Code != "rate_limit_error" {
				t.Fatalf("expected JSON rate_limit_error 429 body, got: %s (err=%v)", recSingle.Body.String(), err)
			}
		})

		t.Run(v.name+"/post_commit_no_splice_no_duplicate_frame_still_cools_down", func(t *testing.T) {
			var secondCalls atomic.Int32
			bad := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "text/event-stream")
				_, _ = io.WriteString(w, sseFirstContentTruncated(v.target)+v.errorSSE)
			}))
			defer bad.Close()

			good := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				secondCalls.Add(1)
				w.Header().Set("Content-Type", "text/event-stream")
				_, _ = io.WriteString(w, sseCompleteStream(v.target))
			}))
			defer good.Close()

			cfg := config.Config{
				Upstreams: []config.Upstream{
					{ID: "u1", BaseURL: bad.URL, Protocol: v.target, APIKeyEnv: "TEST_HARDENING_KEY", MaxConcurrency: 4},
					{ID: "u2", BaseURL: good.URL, Protocol: v.target, APIKeyEnv: "TEST_HARDENING_KEY", MaxConcurrency: 4},
				},
				Capabilities: []config.Capability{
					{
						Name: "cap",
						Kind: config.CapabilityChat,
						Candidates: []config.Candidate{
							{Upstream: "u1", Model: "m1"},
							{Upstream: "u2", Model: "m2"},
						},
					},
				},
			}
			rtr := route.New(cfg)
			p := New(upstreamslots.New(cfg.Upstreams)).WithAttemptObserver(rtr.ObserveAttempt)
			cands, _ := rtr.Plan(t.Context(), "cap", route.Target{}, false)

			rec := httptest.NewRecorder()
			inv := call.Call{ID: "rl-post", Protocol: v.entry, Capability: "cap", Stream: true, StartedAt: time.Now()}
			out := p.DispatchCandidates(rec, httptest.NewRequest(http.MethodPost, "/", nil), inv, cands, fallbackRequest(t, v.entry, true))
			if len(out.Attempts) != 1 || secondCalls.Load() != 0 || out.RequestStatus() != call.RequestBrokenAfterOutput || !out.Attempts[0].RateLimited {
				t.Fatalf("post-commit spliced or misclassified: secondCalls=%d out=%+v", secondCalls.Load(), out)
			}
			if rem := rtr.UpstreamCooldownRemaining(t.Context(), "cap", "u1"); rem <= 0 {
				t.Fatal("post-commit in-stream rate_limit_error did not immediately cool down u1")
			}

			body := rec.Body.String()
			if !strings.Contains(body, "hello") || !strings.Contains(body, v.errorHint) {
				t.Fatalf("missing partial output or error frame: %s", body)
			}
			if v.entry == v.target {
				// Same-protocol: upstream error frame was already delivered; gateway must NOT append a second error frame.
				if strings.Contains(body, `"type":"gateway_error"`) {
					t.Fatalf("duplicate gateway_error appended on same-protocol post-commit error: %s", body)
				}
				if v.entry == protocol.ProtocolResponses && strings.Count(body, "event: response.failed")+strings.Count(body, "event: error") != 1 {
					t.Fatalf("expected exactly 1 terminal error frame, got: %s", body)
				}
			}
		})
	}
}

type failingLeaseSlots struct {
	fn func(ctx context.Context, upstream string) (context.Context, func(), bool, error)
}

func (f failingLeaseSlots) AcquireUpstream(ctx context.Context, upstream string) (context.Context, func(), bool, error) {
	return f.fn(ctx, upstream)
}

func TestDispatchRequestDeadlineAfterPriorAttemptReturns504(t *testing.T) {
	t.Setenv("TEST_HARDENING_KEY", "secret")

	first429 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Retry-After", "9")
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = io.WriteString(w, `{"error":{"message":"slow down"}}`)
	}))
	defer first429.Close()

	neverCalled := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		t.Error("second candidate must not be called after request deadline expired")
		w.WriteHeader(http.StatusOK)
	}))
	defer neverCalled.Close()

	cands := []route.Candidate{
		makeHardeningCandidate("u1", first429.URL, protocol.ProtocolChat),
		makeHardeningCandidate("u2", neverCalled.URL, protocol.ProtocolChat),
	}

	// Subcase A: overall request deadline expires during attemptObserver between attempts.
	t.Run("deadline_during_observer", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
		defer cancel()

		p := New(upstreamslots.New([]config.Upstream{cands[0].Upstream, cands[1].Upstream})).
			WithAttemptObserver(func(obsCtx context.Context, _ string, _ call.Attempt) {
				<-obsCtx.Done()
			})

		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/", nil).WithContext(ctx)
		inv := call.Call{ID: "dl-obs", Protocol: protocol.ProtocolChat, Capability: "cap", StartedAt: time.Now()}
		out := p.DispatchCandidates(rec, req, inv, cands, fallbackRequest(t, protocol.ProtocolChat, false))

		if rec.Code != http.StatusGatewayTimeout {
			t.Fatalf("status = %d, want 504; body=%s", rec.Code, rec.Body.String())
		}
		if out.Status != call.StatusRequestTimeout || len(out.Attempts) != 1 || out.Attempts[0].HTTPStatus != http.StatusTooManyRequests {
			t.Fatalf("outcome = %+v, want StatusRequestTimeout with 1 preserved 429 attempt", out)
		}
	})

	// Subcase B: overall request deadline expires INSIDE lease slot acquisition (must map to 504, not 503).
	t.Run("deadline_during_lease_acquire", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Millisecond)
		defer cancel()

		var entered atomic.Bool
		p := New(nil).WithLeaseSlots(failingLeaseSlots{
			fn: func(acqCtx context.Context, _ string) (context.Context, func(), bool, error) {
				entered.Store(true)
				<-acqCtx.Done()
				return acqCtx, func() {}, false, acqCtx.Err()
			},
		})
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/", nil).WithContext(ctx)
		inv := call.Call{ID: "dl-lease", Protocol: protocol.ProtocolChat, Capability: "cap", StartedAt: time.Now()}
		out := p.DispatchCandidates(rec, req, inv, cands, fallbackRequest(t, protocol.ProtocolChat, false))

		if !entered.Load() {
			t.Fatal("AcquireUpstream was never entered")
		}
		if rec.Code != http.StatusGatewayTimeout {
			t.Fatalf("status = %d, want 504; body=%s", rec.Code, rec.Body.String())
		}
		if out.Status != call.StatusRequestTimeout {
			t.Fatalf("outcome.Status = %q, want StatusRequestTimeout", out.Status)
		}
	})

	// Subcase C: request-level shutdown or lease loss after a prior candidate's FirstOutputTimeout
	// must return 503 (shutdown) or 502 (lease loss), NOT 504 from the historical attempt.
	for _, tc := range []struct {
		name     string
		cause    error
		wantCode int
	}{
		{name: "shutdown_after_first_output_timeout", cause: call.ErrShutdown, wantCode: http.StatusServiceUnavailable},
		{name: "lease_lost_after_first_output_timeout", cause: call.ErrLeaseLost, wantCode: http.StatusBadGateway},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stalled := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "text/event-stream")
				w.WriteHeader(http.StatusOK)
				_, _ = io.WriteString(w, ": keep-alive\n\n")
				if f, ok := w.(http.Flusher); ok {
					f.Flush()
				}
				<-r.Context().Done()
			}))
			defer stalled.Close()

			ctx, cancel := context.WithCancelCause(t.Context())
			defer cancel(nil)

			stalledCands := []route.Candidate{
				makeHardeningCandidate("u-stall", stalled.URL, protocol.ProtocolChat),
				makeHardeningCandidate("u-never", neverCalled.URL, protocol.ProtocolChat),
			}
			p := New(upstreamslots.New([]config.Upstream{stalledCands[0].Upstream, stalledCands[1].Upstream})).
				WithFirstOutputTimeout(40 * time.Millisecond).
				WithAttemptObserver(func(_ context.Context, _ string, _ call.Attempt) {
					cancel(tc.cause)
				})

			rec := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodPost, "/", nil).WithContext(ctx)
			inv := call.Call{ID: "cause-" + tc.name, Protocol: protocol.ProtocolChat, Capability: "cap", Stream: true, StartedAt: time.Now()}
			out := p.DispatchCandidates(rec, req, inv, stalledCands, fallbackRequest(t, protocol.ProtocolChat, true))

			if rec.Code != tc.wantCode {
				t.Fatalf("status = %d, want %d; body=%s out=%+v", rec.Code, tc.wantCode, rec.Body.String(), out)
			}
			if len(out.Attempts) != 1 || out.Attempts[0].Status != call.StatusUpstreamFirstOutputTimeout {
				t.Fatalf("expected 1 preserved FirstOutputTimeout attempt, got %+v", out.Attempts)
			}
		})
	}
}

func TestUncommittedPendingNonErrorFrameEOFFailsOverCleanly(t *testing.T) {
	t.Setenv("TEST_HARDENING_KEY", "secret")

	// Primary sends a tool-call chunk WITHOUT the trailing blank delimiter and closes TCP before commit.
	// It must NOT mark FirstOutputAt or HasToolCall and must seamlessly fail over to backup.
	brokenPrimary := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "data: {\"id\":\"c1\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"tool_calls\":[{\"index\":0,\"id\":\"tc1\",\"type\":\"function\",\"function\":{\"name\":\"get_weather\",\"arguments\":\"{}\"}}]}}]}\n")
	}))
	defer brokenPrimary.Close()

	healthyBackup := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, sseCompleteStream(protocol.ProtocolChat))
	}))
	defer healthyBackup.Close()

	cands := []route.Candidate{
		makeHardeningCandidate("u1", brokenPrimary.URL, protocol.ProtocolChat),
		makeHardeningCandidate("u2", healthyBackup.URL, protocol.ProtocolChat),
	}
	p := New(upstreamslots.New([]config.Upstream{cands[0].Upstream, cands[1].Upstream}))

	rec := httptest.NewRecorder()
	inv := call.Call{ID: "pending-eof-failover", Protocol: protocol.ProtocolChat, Capability: "cap", Stream: true, StartedAt: time.Now()}
	out := p.DispatchCandidates(rec, httptest.NewRequest(http.MethodPost, "/", nil), inv, cands, fallbackRequest(t, protocol.ProtocolChat, true))

	if rec.Code != http.StatusOK || out.Status != call.StatusSucceeded || len(out.Attempts) != 2 {
		t.Fatalf("expected failover to backup, got code=%d out=%+v", rec.Code, out)
	}
	if out.Attempts[0].FirstOutputAt != nil || out.Attempts[0].HasToolCall {
		t.Fatalf("uncommitted pending EOF frame corrupted attempt[0]: %+v", out.Attempts[0])
	}
}

func TestAuthError401ShortCircuitsHungBodyAndFailsOverImmediately(t *testing.T) {
	t.Setenv("TEST_HARDENING_KEY", "secret")

	hungRelease := make(chan struct{})
	defer close(hungRelease)

	hung401 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusUnauthorized)
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}
		select {
		case <-r.Context().Done():
		case <-hungRelease:
		}
	}))
	defer hung401.Close()

	good := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"id":"ok","choices":[{"message":{"role":"assistant","content":"hi"},"finish_reason":"stop"}],"usage":{"prompt_tokens":3,"completion_tokens":2,"total_tokens":5}}`)
	}))
	defer good.Close()

	cands := []route.Candidate{
		makeHardeningCandidate("u1", hung401.URL, protocol.ProtocolChat),
		makeHardeningCandidate("u2", good.URL, protocol.ProtocolChat),
	}
	p := New(upstreamslots.New([]config.Upstream{cands[0].Upstream, cands[1].Upstream}))

	start := time.Now()
	rec := httptest.NewRecorder()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	inv := call.Call{ID: "auth-hung", Protocol: protocol.ProtocolChat, Capability: "cap", StartedAt: start}
	out := p.DispatchCandidates(rec, httptest.NewRequest(http.MethodPost, "/", nil).WithContext(ctx), inv, cands, fallbackRequest(t, protocol.ProtocolChat, false))

	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("401 hung-body failover took too long: %v", elapsed)
	}
	if rec.Code != http.StatusOK || out.Status != call.StatusSucceeded || len(out.Attempts) != 2 || out.Attempts[0].HTTPStatus != http.StatusUnauthorized {
		t.Fatalf("unexpected failover outcome: code=%d out=%+v", rec.Code, out)
	}
}

func TestPostCommitInStreamRateLimitEOFWithoutTrailingBlankLine(t *testing.T) {
	t.Setenv("TEST_HARDENING_KEY", "secret")

	bad := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "data: {\"id\":\"c1\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"hello\"}}]}\n\n")
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}
		// Send complete in-stream rate_limit_error data line WITHOUT the trailing blank line and close TCP.
		_, _ = io.WriteString(w, "data: {\"error\":{\"type\":\"rate_limit_error\",\"message\":\"rate limit mid-stream\"}}\n")
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}
	}))
	defer bad.Close()

	cfg := config.Config{
		Upstreams: []config.Upstream{
			{ID: "u1", BaseURL: bad.URL, Protocol: protocol.ProtocolChat, APIKeyEnv: "TEST_HARDENING_KEY", MaxConcurrency: 4},
		},
		Capabilities: []config.Capability{
			{Name: "cap", Kind: config.CapabilityChat, Candidates: []config.Candidate{{Upstream: "u1", Model: "m1"}}},
		},
	}
	rtr := route.New(cfg)
	p := New(upstreamslots.New(cfg.Upstreams)).WithAttemptObserver(rtr.ObserveAttempt)
	cands, _ := rtr.Plan(t.Context(), "cap", route.Target{}, false)

	rec := httptest.NewRecorder()
	inv := call.Call{ID: "rl-eof", Protocol: protocol.ProtocolChat, Capability: "cap", Stream: true, StartedAt: time.Now()}
	out := p.DispatchCandidates(rec, httptest.NewRequest(http.MethodPost, "/", nil), inv, cands, fallbackRequest(t, protocol.ProtocolChat, true))

	if len(out.Attempts) != 1 || !out.Attempts[0].RateLimited || out.RequestStatus() != call.RequestBrokenAfterOutput {
		t.Fatalf("unexpected outcome: %+v", out)
	}
	if rem := rtr.UpstreamCooldownRemaining(t.Context(), "cap", "u1"); rem <= 0 {
		t.Fatal("unterminated post-commit in-stream rate_limit_error did not trigger cooldown")
	}
	body := rec.Body.String()
	if strings.Contains(body, `"type":"gateway_error"`) {
		t.Fatalf("gateway appended duplicate error frame after unterminated upstream rate_limit_error: %s", body)
	}
	if !strings.HasSuffix(body, "rate limit mid-stream\"}}\n\n") {
		t.Fatalf("expected pending upstream error frame to be cleanly terminated with blank line, got: %q", body)
	}
}

func TestRetryAfterStrictValidationAnd200SSEPropagation(t *testing.T) {
	now := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)
	futureDate := now.Add(25 * time.Second).Format(http.TimeFormat)
	pastDate := now.Add(-10 * time.Second).Format(http.TimeFormat)

	cases := []struct {
		raw      string
		wantDur  time.Duration
		wantHead string
	}{
		{raw: "", wantDur: 0, wantHead: "1"},
		{raw: "0", wantDur: 0, wantHead: "1"},
		{raw: "-5", wantDur: 0, wantHead: "1"},
		{raw: "+5", wantDur: 0, wantHead: "1"},
		{raw: "abc", wantDur: 0, wantHead: "1"},
		{raw: "99999999999999999999", wantDur: 0, wantHead: "1"},
		{raw: "007", wantDur: 7 * time.Second, wantHead: "7"},
		{raw: "17", wantDur: 17 * time.Second, wantHead: "17"},
		{raw: futureDate, wantDur: 25 * time.Second, wantHead: futureDate},
		{raw: pastDate, wantDur: 0, wantHead: "1"},
	}
	for _, tc := range cases {
		if got := parseRetryAfter(tc.raw, now); got != tc.wantDur {
			t.Errorf("parseRetryAfter(%q) = %v, want %v", tc.raw, got, tc.wantDur)
		}
		if got := normalizedRetryAfterHeader(tc.raw, now); got != tc.wantHead {
			t.Errorf("normalizedRetryAfterHeader(%q) = %q, want %q", tc.raw, got, tc.wantHead)
		}
	}
	// Boundary value maxRetryAfterSeconds must round cleanly without int64 duration overflow.
	maxDur := parseRetryAfter(fmt.Sprintf("%d", maxRetryAfterSeconds), now)
	if got := retryAfterSeconds(maxDur); got != fmt.Sprintf("%d", maxRetryAfterSeconds) {
		t.Fatalf("retryAfterSeconds(maxRetryAfterSeconds) = %q, want %d", got, maxRetryAfterSeconds)
	}

	// Verify HTTP 200 SSE with Retry-After: 17 propagates to attempt, cooldown, and exhausted 429 response.
	t.Setenv("TEST_HARDENING_KEY", "secret")
	sse200 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Retry-After", "17")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "data: {\"error\":{\"type\":\"rate_limit_error\",\"message\":\"slow down\"}}\n\n")
	}))
	defer sse200.Close()

	cfg := config.Config{
		Upstreams: []config.Upstream{
			{ID: "u1", BaseURL: sse200.URL, Protocol: protocol.ProtocolChat, APIKeyEnv: "TEST_HARDENING_KEY", MaxConcurrency: 4},
		},
		Capabilities: []config.Capability{
			{
				Name: "cap",
				Kind: config.CapabilityChat,
				Routing: config.RoutingConfig{
					Cooldown: config.CooldownConfig{BaseDuration: 5 * time.Second, MaxDuration: 60 * time.Second},
				},
				Candidates: []config.Candidate{{Upstream: "u1", Model: "m1"}},
			},
		},
	}
	rtr := route.New(cfg)
	p := New(upstreamslots.New(cfg.Upstreams)).WithAttemptObserver(rtr.ObserveAttempt)
	cands, _ := rtr.Plan(t.Context(), "cap", route.Target{}, false)

	rec := httptest.NewRecorder()
	inv := call.Call{ID: "sse-ra", Protocol: protocol.ProtocolChat, Capability: "cap", Stream: true, StartedAt: time.Now()}
	out := p.DispatchCandidates(rec, httptest.NewRequest(http.MethodPost, "/", nil), inv, cands, fallbackRequest(t, protocol.ProtocolChat, true))

	if rec.Code != http.StatusTooManyRequests || rec.Header().Get("Retry-After") != "17" {
		t.Fatalf("exhausted 200 SSE rate_limit_error: code=%d Retry-After=%q body=%s", rec.Code, rec.Header().Get("Retry-After"), rec.Body.String())
	}
	if len(out.Attempts) != 1 || out.Attempts[0].RetryAfter != 17*time.Second {
		t.Fatalf("attempt RetryAfter = %v, want 17s", out.Attempts[0].RetryAfter)
	}
	if rem := rtr.UpstreamCooldownRemaining(t.Context(), "cap", "u1"); rem < 15*time.Second || rem > 18*time.Second {
		t.Fatalf("cooldown remaining = %v, want ~17s", rem)
	}
}
