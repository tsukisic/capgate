package server

import (
	"context"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/tsukisic/capgate/internal/affinity"
	"github.com/tsukisic/capgate/internal/call"
	"github.com/tsukisic/capgate/internal/config"
	"github.com/tsukisic/capgate/internal/identity"
	"github.com/tsukisic/capgate/internal/protocol"
	"github.com/tsukisic/capgate/internal/protocol/ir"
	"github.com/tsukisic/capgate/internal/proxy"
	"github.com/tsukisic/capgate/internal/route"
	"github.com/tsukisic/capgate/internal/upstreamslots"
)

func TestWithinTurnAffinityPinsToolLoopAndRebalancesNewUserTurn(t *testing.T) {
	cfg := config.Config{
		Upstreams: []config.Upstream{
			{ID: "u1", BaseURL: "https://u1.test/v1", Protocol: protocol.ProtocolChat, MaxConcurrency: 4},
			{ID: "u2", BaseURL: "https://u2.test/v1", Protocol: protocol.ProtocolChat, MaxConcurrency: 4},
		},
		Capabilities: []config.Capability{
			{
				Name: "chat-pool",
				Kind: config.CapabilityChat,
				Routing: config.RoutingConfig{
					Strategy: config.RouteWeighted,
					Affinity: config.AffinityWithinTurn,
					Cooldown: config.CooldownConfig{
						BaseDuration:     15 * time.Second,
						MaxDuration:      time.Minute,
						FailureThreshold: 2,
					},
				},
				Candidates: []config.Candidate{
					{Upstream: "u1", Model: "m1", Weight: 1},
					{Upstream: "u2", Model: "m2", Weight: 1},
				},
			},
		},
	}

	routerEngine := route.New(cfg)
	affStore := affinity.New(nil, affinity.Config{}, slog.New(slog.DiscardHandler))
	v1 := NewV1(slog.New(slog.DiscardHandler), routerEngine, nil, nil).WithAffinity(affStore)
	capability, _ := routerEngine.Lookup("chat-pool")
	principal := identity.Principal{ProjectID: "alpha", ConsumerID: "alice", Kind: identity.KindEndUser}
	ctx := context.Background()

	userTurnReq := proxy.Request{
		Protocol: protocol.ProtocolChat,
		IR: ir.Request{
			Model: "chat-pool",
			Messages: []ir.Message{
				{Role: ir.RoleUser, Parts: []ir.Part{{Kind: ir.PartText, Text: "inspect redis"}}},
			},
		},
	}
	toolLoopReq := proxy.Request{
		Protocol: protocol.ProtocolChat,
		IR: ir.Request{
			Model: "chat-pool",
			Messages: []ir.Message{
				{Role: ir.RoleUser, Parts: []ir.Part{{Kind: ir.PartText, Text: "inspect redis"}}},
				{Role: ir.RoleTool, Parts: []ir.Part{{Kind: ir.PartToolResult, CallID: "c1", Text: "ok"}}},
			},
		},
	}

	// Turn 1 (user turn): SWRR picks u1; Remember stores u1 under trace-1.
	aff1 := v1.resolveAffinity(ctx, principal, userTurnReq, capability, "trace-1")
	if aff1.hasPreferred || aff1.candidates[0].Upstream.ID != "u1" {
		t.Fatalf("turn 1 = %+v, want unpinned u1", aff1)
	}
	v1.finishAffinity(ctx, principal, call.Call{Capability: "chat-pool"}, call.Outcome{
		Status:   call.StatusSucceeded,
		Attempts: []call.Attempt{{Upstream: "u1", Model: "m1", Status: call.StatusSucceeded}},
	}, aff1)

	// Turn 1b (tool result loop): within_turn pins back to u1 to preserve KV prefix cache!
	affTool := v1.resolveAffinity(ctx, principal, toolLoopReq, capability, "trace-1")
	if !affTool.hasPreferred || affTool.candidates[0].Upstream.ID != "u1" {
		t.Fatalf("tool loop turn = %+v, want affinity-pinned u1", affTool)
	}

	// Turn 2 (new user prompt on same trace): within_turn releases pin so SWRR routes to u2.
	aff2 := v1.resolveAffinity(ctx, principal, userTurnReq, capability, "trace-1")
	if aff2.hasPreferred || aff2.candidates[0].Upstream.ID != "u2" {
		t.Fatalf("new user turn = %+v, want unpinned rebalanced u2", aff2)
	}

	// Even mid-tool-loop, if pinned u1 gets 429 cooled down, cooldown overrides affinity.
	routerEngine.ObserveAttempt(ctx, "chat-pool", call.Attempt{
		Upstream:   "u1",
		HTTPStatus: http.StatusTooManyRequests,
		RetryAfter: 30 * time.Second,
		Status:     call.StatusUpstreamError,
	})
	affCooled := v1.resolveAffinity(ctx, principal, toolLoopReq, capability, "trace-1")
	if affCooled.hasPreferred || affCooled.candidates[0].Upstream.ID != "u2" {
		t.Fatalf("cooling u1 should yield to u2, got %+v", affCooled)
	}
}

func TestCooldownUpdatesImmediatelyWhenAttemptFinishesBeforeFallbackStreamEnds(t *testing.T) {
	t.Setenv("COOL_TEST_KEY", "k")

	u1 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Retry-After", "30")
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = w.Write([]byte(`{"error":{"message":"rate limited"}}`))
	}))
	t.Cleanup(u1.Close)

	streamStarted := make(chan struct{})
	releaseStream := make(chan struct{})
	u2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		flusher, _ := w.(http.Flusher)
		_, _ = w.Write([]byte("data: {\"id\":\"1\",\"object\":\"chat.completion.chunk\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"hi\"}}]}\n\n"))
		if flusher != nil {
			flusher.Flush()
		}
		close(streamStarted)
		<-releaseStream
		_, _ = w.Write([]byte("data: [DONE]\n\n"))
		if flusher != nil {
			flusher.Flush()
		}
	}))
	t.Cleanup(u2.Close)

	cfg := config.Config{
		Upstreams: []config.Upstream{
			{ID: "u1", BaseURL: u1.URL, Protocol: protocol.ProtocolChat, APIKeyEnv: "COOL_TEST_KEY", MaxConcurrency: 4},
			{ID: "u2", BaseURL: u2.URL, Protocol: protocol.ProtocolChat, APIKeyEnv: "COOL_TEST_KEY", MaxConcurrency: 4},
		},
		Capabilities: []config.Capability{
			{
				Name: "chat-pool",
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

	routerEngine := route.New(cfg)
	forwarder := proxy.New(upstreamslots.New(cfg.Upstreams))
	_ = NewV1(slog.New(slog.DiscardHandler), routerEngine, forwarder, nil)

	cands, _ := routerEngine.Plan(context.Background(), "chat-pool", route.Target{}, false)
	if len(cands) != 2 || cands[0].Upstream.ID != "u1" {
		t.Fatalf("initial plan = %+v, want [u1, u2]", cands)
	}

	raw := []byte(`{"model":"chat-pool","messages":[{"role":"user","content":"hi"}],"stream":true}`)
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(string(raw)))
	w := httptest.NewRecorder()
	done := make(chan call.Outcome, 1)
	go func() {
		done <- forwarder.DispatchCandidates(w, req, call.Call{
			ID:         "req-stream",
			Capability: "chat-pool",
			Protocol:   protocol.ProtocolChat,
			Stream:     true,
		}, cands, proxy.Request{
			Protocol: protocol.ProtocolChat,
			Raw:      raw,
		})
	}()

	select {
	case <-streamStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("fallback stream did not start")
	}

	// While u2 is still streaming, u1 must already be cooled down for concurrent requests.
	midStream, _ := routerEngine.Plan(context.Background(), "chat-pool", route.Target{}, false)
	if len(midStream) != 2 || midStream[0].Upstream.ID != "u2" {
		close(releaseStream)
		t.Fatalf("mid-stream plan = %+v, want u2 first while u1 is cooling down", midStream)
	}

	close(releaseStream)
	outcome := <-done
	if outcome.Status != call.StatusSucceeded || len(outcome.Attempts) != 2 {
		t.Fatalf("outcome = %+v, want succeeded after 2 attempts", outcome)
	}
}
