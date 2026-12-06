package affinity

import (
	"context"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/tsukisic/capgate/internal/admission/redistest"
	"github.com/tsukisic/capgate/internal/config"
	"github.com/tsukisic/capgate/internal/route"
)

func TestKeyPriority(t *testing.T) {
	if got := Key("  cache-k ", "trace-1", "deadbeef"); got != "pck:cache-k" {
		t.Fatalf("got %q, want pck:cache-k", got)
	}
	if got := Key("", " trace-1 ", "deadbeef"); got != "trace:trace-1" {
		t.Fatalf("got %q, want trace:trace-1", got)
	}
	if got := Key("", "   ", "deadbeef"); got != "fp:deadbeef" {
		t.Fatalf("got %q, want fp:deadbeef", got)
	}
	if got := Key("", "", ""); got != "" {
		t.Fatalf("got %q, want empty", got)
	}

	called := false
	if got := KeyFunc("cache-k", "", func() string { called = true; return "fp" }); got != "pck:cache-k" || called {
		t.Fatalf("KeyFunc should not invoke fingerprint when prompt_cache_key is set: got=%q called=%v", got, called)
	}
	if got := KeyFunc("", "trace-1", func() string { called = true; return "fp" }); got != "trace:trace-1" || called {
		t.Fatalf("KeyFunc should not invoke fingerprint when trace_id is set: got=%q called=%v", got, called)
	}
	if got := KeyFunc("", "", func() string { called = true; return "fp" }); got != "fp:fp" || !called {
		t.Fatalf("KeyFunc should invoke fingerprint when explicit keys are empty: got=%q called=%v", got, called)
	}
}

func TestReorderPreservesFallbackOrder(t *testing.T) {
	candidates := []route.Candidate{
		{Upstream: config.Upstream{ID: "u1"}, Model: "m1"},
		{Upstream: config.Upstream{ID: "u2"}, Model: "m2"},
		{Upstream: config.Upstream{ID: "u3"}, Model: "m3"},
	}
	reordered, hit := Reorder(candidates, Target{Upstream: "u2", Model: "m2"})
	if !hit {
		t.Fatal("expected hit")
	}
	if reordered[0].Upstream.ID != "u2" || reordered[1].Upstream.ID != "u1" || reordered[2].Upstream.ID != "u3" {
		t.Fatalf("unexpected order: %+v", reordered)
	}
	// Original slice must not be mutated.
	if candidates[0].Upstream.ID != "u1" {
		t.Fatalf("original slice mutated: %+v", candidates)
	}

	if _, hit := Reorder(candidates, Target{Upstream: "u2", Model: "other"}); hit {
		t.Fatal("unexpected hit for mismatched model")
	}
}

func TestInMemoryLRUBoundedAndExpires(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	store := New(nil, Config{TTL: 5 * time.Minute, MaxEntries: 2}, nil)
	store.now = func() time.Time { return now }

	store.Remember(t.Context(), "c1", "chat", "trace:1", Target{Upstream: "u1", Model: "m1"})
	store.Remember(t.Context(), "c1", "chat", "trace:2", Target{Upstream: "u2", Model: "m2"})
	// Touch trace:1 so trace:2 becomes LRU.
	if got, ok := store.Lookup(t.Context(), "c1", "chat", "trace:1"); !ok || got.Upstream != "u1" {
		t.Fatalf("expected u1, got %+v %v", got, ok)
	}
	store.Remember(t.Context(), "c1", "chat", "trace:3", Target{Upstream: "u3", Model: "m3"})

	if _, ok := store.Lookup(t.Context(), "c1", "chat", "trace:2"); ok {
		t.Fatal("expected trace:2 to be evicted")
	}
	if got, ok := store.Lookup(t.Context(), "c1", "chat", "trace:1"); !ok || got.Upstream != "u1" {
		t.Fatalf("expected trace:1 retained, got %+v %v", got, ok)
	}

	now = now.Add(5 * time.Minute)
	if _, ok := store.Lookup(t.Context(), "c1", "chat", "trace:1"); ok {
		t.Fatal("expected trace:1 to expire at TTL")
	}
}

func TestRedisStoreCrossInstanceAndFailOpen(t *testing.T) {
	rdb, _ := redistest.Start(t)
	gwA := New(rdb, Config{TTL: 2 * time.Minute}, nil)
	gwB := New(rdb, Config{TTL: 2 * time.Minute}, nil)

	gwA.Remember(t.Context(), "c1", "chat-default", "trace:t1", Target{Upstream: "u2", Model: "m2"})
	got, ok := gwB.Lookup(t.Context(), "c1", "chat-default", "trace:t1")
	if !ok || got.Upstream != "u2" || got.Model != "m2" {
		t.Fatalf("cross-instance lookup got %+v %v", got, ok)
	}
	// Different consumer must be isolated.
	if _, ok := gwB.Lookup(t.Context(), "c2", "chat-default", "trace:t1"); ok {
		t.Fatal("expected consumer isolation")
	}

	// Global MaxEntries must evict the oldest entries atomically under noeviction.
	bounded := New(rdb, Config{TTL: 2 * time.Minute, MaxEntries: 2}, nil)
	bounded.Remember(t.Context(), "c1", "chat-default", "trace:k1", Target{Upstream: "u1", Model: "m1"})
	time.Sleep(5 * time.Millisecond)
	bounded.Remember(t.Context(), "c1", "chat-default", "trace:k2", Target{Upstream: "u2", Model: "m2"})
	time.Sleep(5 * time.Millisecond)
	bounded.Remember(t.Context(), "c1", "chat-default", "trace:k3", Target{Upstream: "u3", Model: "m3"})

	lruCount, err := rdb.ZCard(t.Context(), redisLRUKey).Result()
	if err != nil || lruCount != 2 {
		t.Fatalf("redis lru cardinality = %d (err=%v), want 2", lruCount, err)
	}
	valCount, err := rdb.HLen(t.Context(), redisValKey).Result()
	if err != nil || valCount != 2 {
		t.Fatalf("redis val hash len = %d (err=%v), want 2", valCount, err)
	}
	if _, ok := bounded.Lookup(t.Context(), "c1", "chat-default", "trace:t1"); ok {
		t.Fatal("expected oldest entry trace:t1 to be evicted")
	}
	if got, ok := bounded.Lookup(t.Context(), "c1", "chat-default", "trace:k3"); !ok || got.Upstream != "u3" {
		t.Fatalf("expected newest entry trace:k3 retained, got %+v %v", got, ok)
	}

	// Unreachable Redis must fail open without error/panic.
	broken := redis.NewClient(&redis.Options{Addr: "127.0.0.1:1"})
	defer func() { _ = broken.Close() }()
	failOpenStore := New(broken, Config{RedisTimeout: 50 * time.Millisecond}, nil)
	failOpenStore.Remember(context.Background(), "c1", "chat-default", "trace:t1", Target{Upstream: "u2", Model: "m2"})
	if _, ok := failOpenStore.Lookup(context.Background(), "c1", "chat-default", "trace:t1"); ok {
		t.Fatal("expected miss on broken Redis")
	}
}
