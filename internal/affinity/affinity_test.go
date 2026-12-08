package affinity

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/tsukisic/capgate/internal/admission/redistest"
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

func TestTargetEncodingMixedVersionCompatibility(t *testing.T) {
	// Structured JSON round-trip preserves all fields without raw NUL bytes.
	want := Target{Upstream: "u2", Model: "gpt-4o", CrossTurnEligible: true, StoodIn: true}
	encoded := encodeTarget(want)
	if strings.ContainsRune(encoded, 0) {
		t.Fatalf("encoded target must never contain NUL byte (would corrupt legacy strings.Cut): %q", encoded)
	}
	// Legacy parser calling strings.Cut(encoded, "\x00") must cleanly miss rather than corrupt Model.
	if _, _, legacyOK := strings.Cut(encoded, "\x00"); legacyOK {
		t.Fatalf("legacy NUL parser unexpectedly matched structured payload: %q", encoded)
	}
	got, ok := parseTarget(encoded)
	if !ok || got != want {
		t.Fatalf("parseTarget(%q) = %+v %v, want %+v true", encoded, got, ok, want)
	}

	// Legacy NUL-delimited entry written by an older gateway instance deserializes cleanly.
	legacyGot, ok := parseTarget("u1\x00deepseek-v4")
	if !ok || legacyGot.Upstream != "u1" || legacyGot.Model != "deepseek-v4" || !legacyGot.CrossTurnEligible || legacyGot.StoodIn {
		t.Fatalf("legacy parseTarget got %+v %v", legacyGot, ok)
	}

	// Corrupted legacy value with extra NUL fields must be rejected instead of corrupting Model.
	if bad, ok := parseTarget("u1\x00deepseek-v4\x00extra"); ok {
		t.Fatalf("expected extra-NUL payload to fail, got %+v", bad)
	}
}

func TestForgetInMemory(t *testing.T) {
	store := New(nil, Config{TTL: 5 * time.Minute, MaxEntries: 4}, nil)
	store.Remember(t.Context(), "c1", "chat", "trace:1", Target{Upstream: "u1", Model: "m1", CrossTurnEligible: true})
	store.Forget(t.Context(), "c1", "chat", "trace:1")
	if _, ok := store.Lookup(t.Context(), "c1", "chat", "trace:1"); ok {
		t.Fatal("expected forgotten in-memory entry to miss")
	}

	// ForgetIfMatch must not delete a newer concurrent write even for the same (upstream, model).
	store.Remember(t.Context(), "c1", "chat", "trace:cas", Target{Upstream: "u1", Model: "m1", CrossTurnEligible: true})
	_, v1, ok := store.LookupVersioned(t.Context(), "c1", "chat", "trace:cas")
	if !ok || v1 == "" {
		t.Fatalf("expected versioned lookup hit, got ok=%v v1=%q", ok, v1)
	}
	store.Remember(t.Context(), "c1", "chat", "trace:cas", Target{Upstream: "u1", Model: "m1", CrossTurnEligible: false})
	store.ForgetIfMatch(t.Context(), "c1", "chat", "trace:cas", v1)
	got, v2, ok := store.LookupVersioned(t.Context(), "c1", "chat", "trace:cas")
	if !ok || v2 == v1 || got.CrossTurnEligible {
		t.Fatalf("stale ForgetIfMatch deleted or corrupted newer binding: got=%+v v2=%q ok=%v", got, v2, ok)
	}
	store.ForgetIfMatch(t.Context(), "c1", "chat", "trace:cas", v2)
	if _, ok := store.Lookup(t.Context(), "c1", "chat", "trace:cas"); ok {
		t.Fatal("matching ForgetIfMatch should have deleted entry")
	}
}

func TestRedisStoreForgetAndMixedVersion(t *testing.T) {
	rdb, _ := redistest.Start(t)
	rStore := New(rdb, Config{TTL: 2 * time.Minute}, nil)
	rStore.Remember(t.Context(), "c1", "chat-default", "trace:f1", Target{Upstream: "u2", Model: "m2", CrossTurnEligible: true, StoodIn: true})
	got, v1, ok := rStore.LookupVersioned(t.Context(), "c1", "chat-default", "trace:f1")
	if !ok || !got.StoodIn || !got.CrossTurnEligible || v1 == "" {
		t.Fatalf("before forget got %+v v1=%q %v", got, v1, ok)
	}
	// Concurrent newer write must survive a stale ForgetIfMatch with v1.
	rStore.Remember(t.Context(), "c1", "chat-default", "trace:f1", Target{Upstream: "u2", Model: "m2", CrossTurnEligible: false})
	rStore.ForgetIfMatch(t.Context(), "c1", "chat-default", "trace:f1", v1)
	got2, v2, ok := rStore.LookupVersioned(t.Context(), "c1", "chat-default", "trace:f1")
	if !ok || v2 == v1 || got2.CrossTurnEligible {
		t.Fatalf("stale Redis ForgetIfMatch deleted newer binding: got=%+v v2=%q ok=%v", got2, v2, ok)
	}
	rStore.ForgetIfMatch(t.Context(), "c1", "chat-default", "trace:f1", v2)
	if _, ok := rStore.Lookup(t.Context(), "c1", "chat-default", "trace:f1"); ok {
		t.Fatal("expected matching ForgetIfMatch Redis entry to miss")
	}

	// Simulate rolling-upgrade alternating reads/writes on the same Redis member between new and legacy instances.
	member := buildMember("c1", "chat-default", "trace:rolling")
	// 1. New instance writes JSON -> legacy NUL parser cleanly misses (never corrupts Model).
	rStore.Remember(t.Context(), "c1", "chat-default", "trace:rolling", Target{Upstream: "u-new", Model: "m-new", CrossTurnEligible: true, StoodIn: true})
	rawNew, err := rdb.HGet(t.Context(), redisValKey, member).Result()
	if err != nil {
		t.Fatal(err)
	}
	if _, _, legacyOK := strings.Cut(rawNew, "\x00"); legacyOK {
		t.Fatalf("legacy parser unexpectedly matched new JSON payload: %q", rawNew)
	}
	// 2. Legacy instance overwrites the same member with "<upstream>\x00<model>" -> new instance reads it cleanly with CrossTurnEligible=true.
	if err := rdb.HSet(t.Context(), redisValKey, member, "u-legacy\x00m-legacy").Err(); err != nil {
		t.Fatal(err)
	}
	if got, rawLegacy, ok := rStore.LookupVersioned(t.Context(), "c1", "chat-default", "trace:rolling"); !ok || got.Upstream != "u-legacy" || got.Model != "m-legacy" || !got.CrossTurnEligible || rawLegacy != "u-legacy\x00m-legacy" {
		t.Fatalf("mixed-version Redis lookup got %+v raw=%q %v", got, rawLegacy, ok)
	}
	// 3. New instance overwrites again with JSON -> full metadata restored.
	rStore.Remember(t.Context(), "c1", "chat-default", "trace:rolling", Target{Upstream: "u-new2", Model: "m-new2", CrossTurnEligible: false, StoodIn: true})
	if got, ok := rStore.Lookup(t.Context(), "c1", "chat-default", "trace:rolling"); !ok || got.Upstream != "u-new2" || got.Model != "m-new2" || got.CrossTurnEligible || !got.StoodIn {
		t.Fatalf("post-upgrade Redis lookup got %+v %v", got, ok)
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
