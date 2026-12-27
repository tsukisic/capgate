package identity

import (
	"crypto/sha256"
	"encoding/hex"
	"testing"
	"time"

	"github.com/tsukisic/capgate/internal/metrics"
	"github.com/tsukisic/capgate/internal/testkit"
)

func TestKeyCacheConfigDefaultsAndNegativeL2PromotionTTL(t *testing.T) {
	cfg := KeyCacheConfig{
		L2TTL:          20 * time.Minute,
		NegativeKeyTTL: time.Second,
	}.withDefaults()
	if cfg.L2TTL != 20*time.Minute {
		t.Fatalf("L2TTL default = %v, want 20m", cfg.L2TTL)
	}
	wantWM := WatermarkTTL(20*time.Minute, time.Second, cfg.PGFallbackTimeout)
	if cfg.WatermarkTTL != wantWM {
		t.Fatalf("default WatermarkTTL = %v, want %v", cfg.WatermarkTTL, wantWM)
	}
	defaults := (KeyCacheConfig{}).withDefaults()
	if defaults.L2TTL != 10*time.Minute {
		t.Fatalf("default L2TTL = %v, want 10m", defaults.L2TTL)
	}

	fakeRedis := testkit.NewFakeRedis()
	rdb := fakeRedis.Client()
	defer func() { _ = rdb.Close() }()
	ctx := t.Context()
	const rawKey = "gw_l2_negative_promotion"
	digest := sha256.Sum256([]byte(rawKey))
	hexHash := hex.EncodeToString(digest[:])
	if err := rdb.Set(ctx, KeyCacheKey(hexHash), "none", 100*time.Second).Err(); err != nil {
		t.Fatal(err)
	}

	cache := NewAPIKeyCache(nil, rdb, KeyCacheConfig{
		L2TTL:          20 * time.Minute,
		NegativeKeyTTL: time.Second,
	}, metrics.New())
	now := time.Unix(1000, 0)
	cache.now = func() time.Time { return now }
	result, hit := cache.lookupL2(hexHash)
	if !hit || result.found {
		t.Fatalf("negative L2 lookup = (%+v, %t), want negative hit", result, hit)
	}
	_, exp, ok := cache.l1.Get(hexHash, now)
	if !ok {
		t.Fatal("negative L2 promotion missing from L1")
	}
	if got := exp.Sub(now); got != time.Second {
		t.Fatalf("negative L1 TTL = %v, want NegativeKeyTTL 1s", got)
	}
}

func TestWatermarkMapPrunesByDynamicThresholdAndExpiry(t *testing.T) {
	m := NewWatermarkMap()
	t0 := time.Unix(10_000, 0)
	const activeTTL = 2 * time.Hour

	if !m.Advance("consumer", "sentinel", 1, t0, time.Second) {
		t.Fatal("sentinel advance rejected")
	}
	for i := range 5000 {
		id := string(rune('a'+i%26)) + ":" + time.Duration(i).String()
		if !m.Advance("consumer", id, 1, t0, activeTTL) {
			t.Fatalf("active advance %d rejected", i)
		}
	}
	if len(m.entries) != 5001 {
		t.Fatalf("entries after fill = %d, want 5001", len(m.entries))
	}

	// sentinel is expired now, but below the dynamic prune threshold/time interval:
	// subsequent writes must not trigger a full-table scan on every Advance.
	t1 := t0.Add(2 * time.Second)
	for i := range 100 {
		id := "extra:" + time.Duration(i).String()
		if !m.Advance("consumer", id, 1, t1, activeTTL) {
			t.Fatalf("extra advance %d rejected", i)
		}
	}
	if _, ok := m.entries[watermarkMapKey("consumer", "sentinel")]; !ok {
		t.Fatal("sentinel was pruned by repeated writes below dynamic threshold")
	}
	if len(m.entries) != 5101 {
		t.Fatalf("entries after extras = %d, want 5101", len(m.entries))
	}

	// Once the minimum prune interval elapsed, expired entries are reclaimed.
	t2 := t0.Add(2 * time.Minute)
	if !m.Advance("consumer", "post-interval", 1, t2, activeTTL) {
		t.Fatal("post-interval advance rejected")
	}
	if _, ok := m.entries[watermarkMapKey("consumer", "sentinel")]; ok {
		t.Fatal("sentinel was not pruned after time-based sweep")
	}
	if len(m.entries) != 5101 {
		t.Fatalf("entries after time sweep = %d, want 5101", len(m.entries))
	}

	// When a large batch expires, growth past the next threshold reclaims it.
	t3 := t0.Add(3 * time.Hour)
	if !m.Advance("consumer", "after-expiry", 1, t3, time.Hour) {
		t.Fatal("after-expiry advance rejected")
	}
	if len(m.entries) != 1 {
		t.Fatalf("entries after expired batch cleanup = %d, want 1", len(m.entries))
	}
	if m.Get("consumer", "after-expiry", t3) != 1 {
		t.Fatal("live entry missing after cleanup")
	}
}
