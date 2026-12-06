package identity_test

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"testing"
	"time"

	"github.com/tsukisic/capgate/internal/admission/redistest"
	"github.com/tsukisic/capgate/internal/identity"
	"github.com/tsukisic/capgate/internal/metrics"
	"github.com/tsukisic/capgate/internal/pg/pgtest"
)

func TestAPIKeyCachePositiveNegativeAndBoundedEviction(t *testing.T) {
	rdb, _ := redistest.Start(t)
	db := pgtest.Open(t)
	ctx := t.Context()

	db.Exec(`INSERT INTO capgate.projects (id, name) VALUES ('alpha', 'Alpha')`)
	db.Exec(`INSERT INTO capgate.plans (id, project_id, name, capabilities, max_concurrency, enforce_balance)
		VALUES ('plan-a', 'alpha', 'A', '{"chat-default":{}}'::jsonb, 2, false)`)
	db.Exec(`INSERT INTO capgate.consumers (id, project_id, plan_id, kind, name)
		VALUES ('alice', 'alpha', 'plan-a', 'end_user', 'Alice')`)

	const validKey = "gw_valid_key_for_cache_test"
	digest := sha256.Sum256([]byte(validKey))
	db.Exec(`INSERT INTO capgate.api_keys (id, consumer_id, key_hash, key_prefix) VALUES ('k1', 'alice', ?, 'gw_valid_ke')`, digest[:])

	cfg := identity.KeyCacheConfig{
		L1TTL:                 30 * time.Second,
		NegativeKeyTTL:        60 * time.Second,
		NegativeKeyMaxEntries: 5,
		PGFallbackTimeout:     2 * time.Second,
	}
	cacheA := identity.NewAPIKeyCache(db, rdb, cfg, metrics.New())
	cacheB := identity.NewAPIKeyCache(db, rdb, cfg, metrics.New())

	// 1. Valid key caches positively in L2 + L1.
	p, ok := cacheA.ResolveKey(ctx, validKey)
	if !ok || p.ConsumerID != "alice" || p.ProjectID != "alpha" {
		t.Fatalf("valid key resolve: p=%+v ok=%t", p, ok)
	}
	// Second instance hits Redis L2 even if key row is removed from PG.
	p2, ok := cacheB.ResolveKey(ctx, validKey)
	if !ok || p2.ConsumerID != "alice" {
		t.Fatalf("cacheB L2 positive hit: p=%+v ok=%t", p2, ok)
	}

	// 2. Repeated invalid key writes key:{sha256}="none" in Redis and hits L1/L2 negative cache.
	const badKey = "gw_repeated_invalid_key"
	badDigest := sha256.Sum256([]byte(badKey))
	badHex := hex.EncodeToString(badDigest[:])

	if _, ok := cacheA.ResolveKey(ctx, badKey); ok {
		t.Fatal("invalid key unexpectedly succeeded")
	}
	if val, err := rdb.Get(ctx, identity.KeyCacheKey(badHex)).Result(); err != nil || val != "none" {
		t.Fatalf("expected negative marker 'none' in Redis, got %q err=%v", val, err)
	}
	// Repeated lookup on cacheA (L1 hit) and cacheB (L2 hit) both return false.
	if _, ok := cacheA.ResolveKey(ctx, badKey); ok {
		t.Fatal("L1 negative hit unexpectedly succeeded")
	}
	if _, ok := cacheB.ResolveKey(ctx, badKey); ok {
		t.Fatal("L2 negative hit unexpectedly succeeded")
	}

	// 3. Flood 20 distinct invalid keys with NegativeKeyMaxEntries=5:
	// both L1 LRU and Redis key:neg:lru MUST stay strictly <= 5 and evict oldest entries.
	for i := range 20 {
		time.Sleep(2 * time.Millisecond) // distinct millisecond scores for deterministic LRU ordering
		k := fmt.Sprintf("gw_flood_invalid_%02d", i)
		if _, ok := cacheA.ResolveKey(ctx, k); ok {
			t.Fatalf("flood key %s unexpectedly succeeded", k)
		}
	}

	if got := cacheA.L1Len(); got > cfg.NegativeKeyMaxEntries {
		t.Fatalf("L1 LRU exceeded max entries: got %d, want <= %d", got, cfg.NegativeKeyMaxEntries)
	}
	negCount, err := rdb.ZCard(ctx, "key:neg:lru").Result()
	if err != nil {
		t.Fatal(err)
	}
	if negCount > int64(cfg.NegativeKeyMaxEntries) {
		t.Fatalf("Redis key:neg:lru exceeded max entries: got %d, want <= %d", negCount, cfg.NegativeKeyMaxEntries)
	}

	// Earliest negative key (badKey) must have been evicted from Redis.
	if exists, _ := rdb.Exists(ctx, identity.KeyCacheKey(badHex)).Result(); exists != 0 {
		t.Fatalf("oldest negative key %s was not evicted from Redis", badHex)
	}
	// Most recent invalid key must still be present in Redis.
	lastDigest := sha256.Sum256([]byte("gw_flood_invalid_19"))
	lastHex := hex.EncodeToString(lastDigest[:])
	if val, err := rdb.Get(ctx, identity.KeyCacheKey(lastHex)).Result(); err != nil || val != "none" {
		t.Fatalf("newest negative key missing: val=%q err=%v", val, err)
	}
}
