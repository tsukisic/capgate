package server

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/tsukisic/capgate/internal/affinity"
	"github.com/tsukisic/capgate/internal/call"
	"github.com/tsukisic/capgate/internal/config"
	"github.com/tsukisic/capgate/internal/consumerslots"
	"github.com/tsukisic/capgate/internal/entitlement"
	"github.com/tsukisic/capgate/internal/identity"
	"github.com/tsukisic/capgate/internal/protocol"
	"github.com/tsukisic/capgate/internal/protocol/ir"
	"github.com/tsukisic/capgate/internal/proxy"
	"github.com/tsukisic/capgate/internal/route"
	"github.com/tsukisic/capgate/internal/tools/kb"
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

func TestCacheAwareAutoAffinity(t *testing.T) {
	ctx := context.Background()
	principal := identity.Principal{ProjectID: "alpha", ConsumerID: "alice", Kind: identity.KindEndUser}
	userReq := func(capName string) proxy.Request {
		return proxy.Request{
			Protocol: protocol.ProtocolChat,
			IR: ir.Request{
				Model:    capName,
				Messages: []ir.Message{{Role: ir.RoleUser, Parts: []ir.Part{{Kind: ir.PartText, Text: "hello"}}}},
			},
		}
	}
	toolLoopReq := func(capName string) proxy.Request {
		return proxy.Request{
			Protocol: protocol.ProtocolChat,
			IR: ir.Request{
				Model: capName,
				Messages: []ir.Message{
					{Role: ir.RoleUser, Parts: []ir.Part{{Kind: ir.PartText, Text: "hello"}}},
					{Role: ir.RoleTool, Parts: []ir.Part{{Kind: ir.PartToolResult, CallID: "c1", Text: "ok"}}},
				},
			},
		}
	}

	t.Run("ordered_short_cleanup_long_stick_tool_lock_and_stoodin_switchback", func(t *testing.T) {
		cfg := config.Config{
			Upstreams: []config.Upstream{
				{ID: "u1", BaseURL: "https://u1.test/v1", Protocol: protocol.ProtocolChat, MaxConcurrency: 4},
				{ID: "u2", BaseURL: "https://u2.test/v1", Protocol: protocol.ProtocolChat, MaxConcurrency: 4},
			},
			Capabilities: []config.Capability{
				{
					Name: "chat-ord",
					Kind: config.CapabilityChat,
					Routing: config.RoutingConfig{
						Strategy: config.RouteOrdered,
						Affinity: config.AffinityAuto,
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
		rtr := route.New(cfg)
		affStore := affinity.New(nil, affinity.Config{}, slog.New(slog.DiscardHandler))
		v1 := NewV1(slog.New(slog.DiscardHandler), rtr, nil, nil).WithAffinity(affStore)
		capInfo, _ := rtr.Lookup("chat-ord")

		// 1. Seed a stale cross-turn binding, then finish a short ordinary Q&A (<1024 tokens, no tool call):
		// stale binding must be cleared.
		affStore.Remember(ctx, principal.ConsumerID, "chat-ord", "trace:t-short", affinity.Target{
			Upstream: "u2", Model: "m2", CrossTurnEligible: true,
		})
		affShort := v1.resolveAffinity(ctx, principal, userReq("chat-ord"), capInfo, "t-short")
		v1.finishAffinity(ctx, principal, call.Call{Capability: "chat-ord"}, call.Outcome{
			Status:   call.StatusSucceeded,
			Usage:    &call.Usage{PromptTokens: 200, CompletionTokens: 20, TotalTokens: 220},
			Attempts: []call.Attempt{{Upstream: "u1", Model: "m1", Status: call.StatusSucceeded}},
		}, affShort)
		if _, ok := affStore.Lookup(ctx, principal.ConsumerID, "chat-ord", "trace:t-short"); ok {
			t.Fatal("short ordinary turn must clear stale affinity binding")
		}

		// 2. Short turn emitting EventToolCallStart writes CrossTurnEligible=false, StoodIn=true (on u2):
		//    - InToolLoop() pins to u2 regardless of token size or StoodIn (even when u1 is healthy!).
		//    - Ordinary turn ignores CrossTurnEligible==false and routes to primary u1.
		affToolInit := v1.resolveAffinity(ctx, principal, userReq("chat-ord"), capInfo, "t-tool")
		v1.finishAffinity(ctx, principal, call.Call{Capability: "chat-ord"}, call.Outcome{
			Status:   call.StatusSucceeded,
			Usage:    &call.Usage{PromptTokens: 120, CompletionTokens: 10, TotalTokens: 130},
			Attempts: []call.Attempt{{Upstream: "u2", Model: "m2", HasToolCall: true, Status: call.StatusSucceeded}},
		}, affToolInit)
		stored, ok := affStore.Lookup(ctx, principal.ConsumerID, "chat-ord", "trace:t-tool")
		if !ok || stored.Upstream != "u2" || stored.CrossTurnEligible || !stored.StoodIn {
			t.Fatalf("unexpected tool-call binding: %+v ok=%v", stored, ok)
		}
		affInLoop := v1.resolveAffinity(ctx, principal, toolLoopReq("chat-ord"), capInfo, "t-tool")
		if !affInLoop.hasPreferred || affInLoop.candidates[0].Upstream.ID != "u2" {
			t.Fatalf("tool loop must stay pinned to stand-in u2: %+v", affInLoop)
		}
		affOrd := v1.resolveAffinity(ctx, principal, userReq("chat-ord"), capInfo, "t-tool")
		if affOrd.hasPreferred || affOrd.candidates[0].Upstream.ID != "u1" {
			t.Fatalf("ordinary turn must ignore CrossTurnEligible==false tool-loop binding: %+v", affOrd)
		}

		// 3. Long ordinary turn (>=1024 PromptTokens or >=1024 CachedTokens) on stand-in u2 while u1 is cooling:
		//    - Marks CrossTurnEligible=true, StoodIn=true.
		//    - While u1 is cooling, ordinary turn stays on u2 (affinity hit).
		//    - Once u1 recovers (success clears cooldown), ordinary turn drops stand-in and switches back to u1,
		//      while tool-loop turn still stays pinned on u2!
		rtr.ObserveAttempt(ctx, "chat-ord", call.Attempt{
			Upstream: "u1", HTTPStatus: http.StatusTooManyRequests, RetryAfter: 30 * time.Second, Status: call.StatusUpstreamError,
		})
		affStandIn := v1.resolveAffinity(ctx, principal, userReq("chat-ord"), capInfo, "t-stood")
		v1.finishAffinity(ctx, principal, call.Call{Capability: "chat-ord"}, call.Outcome{
			Status:   call.StatusSucceeded,
			Usage:    &call.Usage{PromptTokens: 500, CachedTokens: new(int64(1024)), CompletionTokens: 10, TotalTokens: 510},
			Attempts: []call.Attempt{{Upstream: "u2", Model: "m2", Status: call.StatusSucceeded}},
		}, affStandIn)
		storedStandIn, ok := affStore.Lookup(ctx, principal.ConsumerID, "chat-ord", "trace:t-stood")
		if !ok || !storedStandIn.CrossTurnEligible || !storedStandIn.StoodIn {
			t.Fatalf("expected CrossTurnEligible=true, StoodIn=true; got %+v ok=%v", storedStandIn, ok)
		}
		// Still cooling -> ordinary turn sticks to u2.
		affStillCooling := v1.resolveAffinity(ctx, principal, userReq("chat-ord"), capInfo, "t-stood")
		if !affStillCooling.hasPreferred || affStillCooling.candidates[0].Upstream.ID != "u2" {
			t.Fatalf("while u1 is cooling, ordinary turn should stick to u2: %+v", affStillCooling)
		}
		// Primary u1 recovers -> tool-loop stays on u2, ordinary turn switches back to u1.
		rtr.ObserveAttempt(ctx, "chat-ord", call.Attempt{Upstream: "u1", Status: call.StatusSucceeded})
		affLoopAfterRecover := v1.resolveAffinity(ctx, principal, toolLoopReq("chat-ord"), capInfo, "t-stood")
		if !affLoopAfterRecover.hasPreferred || affLoopAfterRecover.candidates[0].Upstream.ID != "u2" {
			t.Fatalf("tool loop must ignore StoodIn switchback and stay pinned on u2: %+v", affLoopAfterRecover)
		}
		affSwitchback := v1.resolveAffinity(ctx, principal, userReq("chat-ord"), capInfo, "t-stood")
		if affSwitchback.hasPreferred || affSwitchback.candidates[0].Upstream.ID != "u1" {
			t.Fatalf("ordinary turn must switch back to recovered primary u1: %+v", affSwitchback)
		}
	})

	t.Run("weighted_never_sets_stoodin_and_advances_swrr_once_per_request", func(t *testing.T) {
		cfg := config.Config{
			Upstreams: []config.Upstream{
				{ID: "u1", BaseURL: "https://u1.test/v1", Protocol: protocol.ProtocolChat, MaxConcurrency: 4},
				{ID: "u2", BaseURL: "https://u2.test/v1", Protocol: protocol.ProtocolChat, MaxConcurrency: 4},
			},
			Capabilities: []config.Capability{
				{
					Name: "chat-w",
					Kind: config.CapabilityChat,
					Routing: config.RoutingConfig{
						Strategy: config.RouteWeighted,
						Affinity: config.AffinityAuto,
					},
					Candidates: []config.Candidate{
						{Upstream: "u1", Model: "m1", Weight: 3},
						{Upstream: "u2", Model: "m2", Weight: 1},
					},
				},
			},
		}
		rtr := route.New(cfg)
		affStore := affinity.New(nil, affinity.Config{}, slog.New(slog.DiscardHandler))
		v1 := NewV1(slog.New(slog.DiscardHandler), rtr, nil, nil).WithAffinity(affStore)
		capInfo, _ := rtr.Lookup("chat-w")

		// Verify 4 unpinned requests follow exact 3:1 SWRR sequence [u1, u1, u2, u1] (proving Plan advances SWRR once per request).
		var picks []string
		for i := range 4 {
			res := v1.resolveAffinity(ctx, principal, userReq("chat-w"), capInfo, "t-unpinned-"+string(rune('a'+i)))
			picks = append(picks, res.candidates[0].Upstream.ID)
		}
		if got := strings.Join(picks, ","); got != "u1,u1,u2,u1" {
			t.Fatalf("weighted SWRR sequence = %s, want u1,u1,u2,u1 (single advance per request)", got)
		}

		// Long turn delivered by u2 under weighted must NOT set StoodIn=true and stays pinned on next ordinary turn.
		affW := v1.resolveAffinity(ctx, principal, userReq("chat-w"), capInfo, "t-w-long")
		v1.finishAffinity(ctx, principal, call.Call{Capability: "chat-w"}, call.Outcome{
			Status:   call.StatusSucceeded,
			Usage:    &call.Usage{PromptTokens: 2048, CompletionTokens: 50, TotalTokens: 2098},
			Attempts: []call.Attempt{{Upstream: "u2", Model: "m2", Status: call.StatusSucceeded}},
		}, affW)
		stored, ok := affStore.Lookup(ctx, principal.ConsumerID, "chat-w", "trace:t-w-long")
		if !ok || !stored.CrossTurnEligible || stored.StoodIn {
			t.Fatalf("weighted binding must have CrossTurnEligible=true, StoodIn=false; got %+v ok=%v", stored, ok)
		}
		affW2 := v1.resolveAffinity(ctx, principal, userReq("chat-w"), capInfo, "t-w-long")
		if !affW2.hasPreferred || affW2.candidates[0].Upstream.ID != "u2" {
			t.Fatalf("weighted long cross-turn must stay pinned to u2: %+v", affW2)
		}
	})

	t.Run("concurrent_short_request_preserves_newer_tool_binding", func(t *testing.T) {
		orderedCfg := config.Config{
			Upstreams: []config.Upstream{
				{ID: "u1", BaseURL: "https://u1.test/v1", Protocol: protocol.ProtocolChat, MaxConcurrency: 4},
				{ID: "u2", BaseURL: "https://u2.test/v1", Protocol: protocol.ProtocolChat, MaxConcurrency: 4},
			},
			Capabilities: []config.Capability{
				{
					Name: "chat-auto",
					Kind: config.CapabilityChat,
					Routing: config.RoutingConfig{
						Strategy: config.RouteOrdered,
						Affinity: config.AffinityAuto,
					},
					Candidates: []config.Candidate{
						{Upstream: "u1", Model: "m1"},
						{Upstream: "u2", Model: "m2"},
					},
				},
			},
		}
		rtr := route.New(orderedCfg)
		affStore := affinity.New(nil, affinity.Config{}, slog.New(slog.DiscardHandler))
		v1 := NewV1(slog.New(slog.DiscardHandler), rtr, nil, nil).WithAffinity(affStore)
		capInfo, _ := rtr.Lookup("chat-auto")

		// Seed an older binding, start a short ordinary request that observes it,
		// then a concurrent tool-call request overwrites it before the short request finishes.
		affStore.Remember(ctx, principal.ConsumerID, "chat-auto", "trace:race", affinity.Target{
			Upstream: "u1", Model: "m1", CrossTurnEligible: true,
		})
		affShort := v1.resolveAffinity(ctx, principal, userReq("chat-auto"), capInfo, "race")
		affTool := v1.resolveAffinity(ctx, principal, userReq("chat-auto"), capInfo, "race")

		v1.finishAffinity(ctx, principal, call.Call{Capability: "chat-auto"}, call.Outcome{
			Status:   call.StatusSucceeded,
			Usage:    &call.Usage{PromptTokens: 120, CompletionTokens: 20, TotalTokens: 140},
			Attempts: []call.Attempt{{Upstream: "u2", Model: "m2", Status: call.StatusSucceeded, HasToolCall: true}},
		}, affTool)

		// Now the short ordinary request completes: its CAS ForgetIfMatch must NOT delete u2's tool binding.
		v1.finishAffinity(ctx, principal, call.Call{Capability: "chat-auto"}, call.Outcome{
			Status:   call.StatusSucceeded,
			Usage:    &call.Usage{PromptTokens: 40, CompletionTokens: 10, TotalTokens: 50},
			Attempts: []call.Attempt{{Upstream: "u1", Model: "m1", Status: call.StatusSucceeded}},
		}, affShort)

		stored, ok := affStore.Lookup(ctx, principal.ConsumerID, "chat-auto", "trace:race")
		if !ok || stored.Upstream != "u2" || stored.Model != "m2" {
			t.Fatalf("concurrent short turn deleted newer tool binding: got %+v ok=%v", stored, ok)
		}
	})

	t.Run("broken_stream_after_tool_call_pins_within_turn_followup", func(t *testing.T) {
		orderedCfg := config.Config{
			Upstreams: []config.Upstream{
				{ID: "u1", BaseURL: "https://u1.test/v1", Protocol: protocol.ProtocolChat, MaxConcurrency: 4},
				{ID: "u2", BaseURL: "https://u2.test/v1", Protocol: protocol.ProtocolChat, MaxConcurrency: 4},
			},
			Capabilities: []config.Capability{
				{
					Name: "chat-auto",
					Kind: config.CapabilityChat,
					Routing: config.RoutingConfig{
						Strategy: config.RouteOrdered,
						Affinity: config.AffinityAuto,
					},
					Candidates: []config.Candidate{
						{Upstream: "u1", Model: "m1"},
						{Upstream: "u2", Model: "m2"},
					},
				},
			},
		}
		rtr := route.New(orderedCfg)
		affStore := affinity.New(nil, affinity.Config{}, slog.New(slog.DiscardHandler))
		v1 := NewV1(slog.New(slog.DiscardHandler), rtr, nil, nil).WithAffinity(affStore)
		capInfo, _ := rtr.Lookup("chat-auto")

		aff1 := v1.resolveAffinity(ctx, principal, userReq("chat-auto"), capInfo, "t-broken-tool")
		firstOut := time.Now()
		v1.finishAffinity(ctx, principal, call.Call{Capability: "chat-auto"}, call.Outcome{
			Status:        call.StatusBrokenStream,
			FirstOutputAt: &firstOut,
			Attempts: []call.Attempt{
				{Upstream: "u1", Model: "m1", HTTPStatus: http.StatusServiceUnavailable, Status: call.StatusUpstreamError},
				{Upstream: "u2", Model: "m2", Status: call.StatusBrokenStream, FirstOutputAt: &firstOut, HasToolCall: true},
			},
		}, aff1)

		// Next tool-loop turn MUST pin to u2 (the actual delivering candidate).
		affTool := v1.resolveAffinity(ctx, principal, toolLoopReq("chat-auto"), capInfo, "t-broken-tool")
		if !affTool.hasPreferred || affTool.candidates[0].Upstream.ID != "u2" {
			t.Fatalf("tool-loop follow-up after broken tool-call stream must pin to u2: %+v", affTool)
		}
		// Ordinary non-tool-loop turn must NOT treat the broken response as cross-turn eligible.
		affOrd := v1.resolveAffinity(ctx, principal, userReq("chat-auto"), capInfo, "t-broken-tool")
		if affOrd.hasPreferred || affOrd.candidates[0].Upstream.ID != "u1" {
			t.Fatalf("ordinary turn must ignore non-cross-turn broken tool-call binding: %+v", affOrd)
		}
	})
}

func TestGateway429RetryAfterHeaders(t *testing.T) {
	slots := consumerslots.New()
	release, ok := slots.TryAcquire(t.Context(), "c-busy", 1)
	if !ok {
		t.Fatal("failed to pre-occupy consumer slot")
	}
	defer release()

	attachBusyAccess := func(c *gin.Context) {
		access := &entitlement.Snapshot{
			SlotKey:   "c-busy",
			SlotLimit: 1,
			Plan:      entitlement.Plan{Capabilities: map[string]json.RawMessage{"chat-cap": json.RawMessage(`{}`)}},
		}
		ctx := identity.WithContext(c.Request.Context(), identity.Principal{
			ProjectID: "alpha", ConsumerID: "c-busy", Kind: identity.KindEndUser,
		})
		ctx = entitlement.WithContext(ctx, access)
		c.Request = c.Request.WithContext(ctx)
		c.Next()
	}

	// 1. /v1 consumer_concurrency 429 emits Retry-After: 1.
	cfg := config.Config{
		Upstreams:    []config.Upstream{{ID: "u1", BaseURL: "http://127.0.0.1:1", Protocol: protocol.ProtocolChat, MaxConcurrency: 1}},
		Capabilities: []config.Capability{{Name: "chat-cap", Kind: config.CapabilityChat, Candidates: []config.Candidate{{Upstream: "u1", Model: "m1"}}}},
	}
	v1Engine := gin.New()
	v1Group := v1Engine.Group("/v1", attachBusyAccess)
	NewV1(slog.New(slog.DiscardHandler), route.New(cfg), proxy.New(upstreamslots.New(cfg.Upstreams)), nil).
		WithConsumerSlots(slots).
		Register(v1Group)

	recV1 := httptest.NewRecorder()
	reqV1 := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"chat-cap","messages":[{"role":"user","content":"hi"}]}`))
	reqV1.Header.Set("Content-Type", "application/json")
	v1Engine.ServeHTTP(recV1, reqV1)
	if recV1.Code != http.StatusTooManyRequests || recV1.Header().Get("Retry-After") != "1" || !strings.Contains(recV1.Body.String(), `"code":"consumer_concurrency"`) {
		t.Fatalf("/v1 consumer_concurrency: code=%d ra=%q body=%s", recV1.Code, recV1.Header().Get("Retry-After"), recV1.Body.String())
	}

	// 2. /api/kb/* concurrency 429 emits Retry-After: 1.
	kbEngine := gin.New()
	kbGroup := kbEngine.Group("/api/kb", attachBusyAccess)
	registerKB(kbGroup, &kb.Client{}, nil, slog.New(slog.DiscardHandler), nil, slots)

	recKB := httptest.NewRecorder()
	kbEngine.ServeHTTP(recKB, httptest.NewRequest(http.MethodGet, "/api/kb/documents", nil))
	if recKB.Code != http.StatusTooManyRequests || recKB.Header().Get("Retry-After") != "1" {
		t.Fatalf("/api/kb concurrency: code=%d ra=%q body=%s", recKB.Code, recKB.Header().Get("Retry-After"), recKB.Body.String())
	}
}

func TestReroutedFollowsPlannedOrderAndDecouplesFromStoodIn(t *testing.T) {
	ctx := context.Background()
	principal := identity.Principal{ProjectID: "alpha", ConsumerID: "alice", Kind: identity.KindEndUser}

	var u1Fail atomic.Bool
	u1 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if u1Fail.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(`{"error":{"message":"u1 down"}}`))
			return
		}
		_, _ = w.Write([]byte(`{"choices":[{"message":{"role":"assistant","content":"from-u1"},"finish_reason":"stop"}],"usage":{"prompt_tokens":10,"completion_tokens":4,"total_tokens":14}}`))
	}))
	defer u1.Close()

	u2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"choices":[{"message":{"role":"assistant","content":"from-u2"},"finish_reason":"stop"}],"usage":{"prompt_tokens":10,"completion_tokens":4,"total_tokens":14}}`))
	}))
	defer u2.Close()

	cfg := config.Config{
		Upstreams: []config.Upstream{
			{ID: "u1", BaseURL: u1.URL, Protocol: protocol.ProtocolChat, MaxConcurrency: 1},
			{ID: "u2", BaseURL: u2.URL, Protocol: protocol.ProtocolChat, MaxConcurrency: 1},
		},
		Capabilities: []config.Capability{
			{
				Name: "chat-weighted",
				Kind: config.CapabilityChat,
				Routing: config.RoutingConfig{
					Strategy: config.RouteWeighted,
					Affinity: config.AffinityOff,
				},
				Candidates: []config.Candidate{
					{Upstream: "u1", Model: "m1", Weight: 1},
					{Upstream: "u2", Model: "m2", Weight: 3},
				},
			},
			{
				Name: "chat-ordered",
				Kind: config.CapabilityChat,
				Routing: config.RoutingConfig{
					Strategy: config.RouteOrdered,
					Affinity: config.AffinityAuto,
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

	slots := upstreamslots.New(cfg.Upstreams)
	routerEngine := route.New(cfg)
	forwarder := proxy.New(slots)
	affStore := affinity.New(nil, affinity.Config{}, slog.New(slog.DiscardHandler))
	v1 := NewV1(slog.New(slog.DiscardHandler), routerEngine, forwarder, nil).WithAffinity(affStore)

	makeReq := func(capName string) (proxy.Request, []byte) {
		raw := []byte(`{"model":"` + capName + `","messages":[{"role":"user","content":"hello"}]}`)
		return proxy.Request{
			Protocol: protocol.ProtocolChat,
			Raw:      raw,
			IR: ir.Request{
				Model:    capName,
				Messages: []ir.Message{{Role: ir.RoleUser, Parts: []ir.Part{{Kind: ir.PartText, Text: "hello"}}}},
			},
		}, raw
	}

	dispatch := func(capName string, traceID string) (affinityLookup, call.Outcome) {
		capInfo, _ := routerEngine.Lookup(capName)
		req, raw := makeReq(capName)
		aff := v1.resolveAffinity(ctx, principal, req, capInfo, traceID)
		httpReq := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(string(raw)))
		out := forwarder.DispatchCandidates(httptest.NewRecorder(), httpReq, call.Call{
			ID: "req-" + traceID, Capability: capName, Protocol: protocol.ProtocolChat, StartedAt: time.Now(),
		}, aff.candidates, req)
		return aff, out
	}

	// 1. SWRR chooses non-first configured node u2 (weight 3 > weight 1) as candidates[0] -> NOT rerouted.
	affW, outW := dispatch("chat-weighted", "t-swrr")
	if affW.candidates[0].Upstream.ID != "u2" || outW.Status != call.StatusSucceeded || outW.Rerouted {
		t.Fatalf("SWRR picking u2 first: plan0=%s status=%s rerouted=%t, want u2 + succeeded + false",
			affW.candidates[0].Upstream.ID, outW.Status, outW.Rerouted)
	}

	// 2. Affinity hit on non-primary u2 WITH StoodIn=true (while u1 is cooling) -> u2 is candidates[0] -> NOT rerouted (decoupled from StoodIn!).
	routerEngine.ObserveAttempt(ctx, "chat-ordered", call.Attempt{
		Upstream: "u1", HTTPStatus: http.StatusTooManyRequests, RetryAfter: 30 * time.Second, Status: call.StatusUpstreamError,
	})
	affStore.Remember(ctx, principal.ConsumerID, "chat-ordered", "trace:t-aff", affinity.Target{
		Upstream: "u2", Model: "m2", CrossTurnEligible: true, StoodIn: true,
	})
	affHit, outHit := dispatch("chat-ordered", "t-aff")
	if !affHit.hasPreferred || affHit.candidates[0].Upstream.ID != "u2" || outHit.Status != call.StatusSucceeded || outHit.Rerouted {
		t.Fatalf("affinity hit on StoodIn u2: hasPref=%t plan0=%s status=%s rerouted=%t, want true + u2 + succeeded + false",
			affHit.hasPreferred, affHit.candidates[0].Upstream.ID, outHit.Status, outHit.Rerouted)
	}

	// 3. Cooldown demotes u1 during Plan() (no affinity) so u2 is candidates[0] -> NOT rerouted.
	affCool, outCool := dispatch("chat-ordered", "t-cool-no-aff")
	if affCool.hasPreferred || affCool.candidates[0].Upstream.ID != "u2" || outCool.Status != call.StatusSucceeded || outCool.Rerouted {
		t.Fatalf("cooldown-demoted plan0 u2: hasPref=%t plan0=%s status=%s rerouted=%t, want false + u2 + succeeded + false",
			affCool.hasPreferred, affCool.candidates[0].Upstream.ID, outCool.Status, outCool.Rerouted)
	}

	// Recover u1 so ordered plan puts u1 at index 0 again.
	routerEngine.ObserveAttempt(ctx, "chat-ordered", call.Attempt{Upstream: "u1", Status: call.StatusSucceeded})

	// 4. Slot-full skip on candidates[0] (u1 busy) -> u2 delivers -> rerouted == true!
	releaseU1, ok := slots.TryAcquire("u1")
	if !ok {
		t.Fatal("failed to pre-occupy u1 slot")
	}
	affSlot, outSlot := dispatch("chat-ordered", "t-slot")
	releaseU1()
	if affSlot.candidates[0].Upstream.ID != "u1" || outSlot.Status != call.StatusSucceeded || len(outSlot.Attempts) != 1 || outSlot.Attempts[0].Upstream != "u2" || !outSlot.Rerouted {
		t.Fatalf("slot-full skip: plan0=%s attempts=%+v rerouted=%t, want u1 + [u2] + true",
			affSlot.candidates[0].Upstream.ID, outSlot.Attempts, outSlot.Rerouted)
	}

	// 5. Pre-commit failover on candidates[0] (u1 returns 503) -> u2 delivers -> rerouted == true!
	u1Fail.Store(true)
	affFail, outFail := dispatch("chat-ordered", "t-failover")
	if affFail.candidates[0].Upstream.ID != "u1" || outFail.Status != call.StatusSucceeded || len(outFail.Attempts) != 2 || !outFail.Rerouted {
		t.Fatalf("pre-commit failover: plan0=%s attempts=%+v rerouted=%t, want u1 + 2 attempts + true",
			affFail.candidates[0].Upstream.ID, outFail.Attempts, outFail.Rerouted)
	}
}
