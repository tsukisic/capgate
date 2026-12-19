package identity_test

import (
	"errors"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/tsukisic/capgate/internal/identity"
	"github.com/tsukisic/capgate/internal/metrics"
	"github.com/tsukisic/capgate/internal/pg/pgtest"
	"gorm.io/gorm"
)

func TestKeyCacheQueryErrorThenNegativeHit(t *testing.T) {
	db := pgtest.Open(t)
	var queries atomic.Int32
	if err := db.Callback().Row().Before("gorm:row").Register("test:fail_first", func(tx *gorm.DB) {
		if queries.Add(1) == 1 {
			_ = tx.AddError(errors.New("query unavailable"))
		}
	}); err != nil {
		t.Fatal(err)
	}
	m := metrics.New()
	cache := identity.NewAPIKeyCache(db, nil, identity.KeyCacheConfig{}, m)
	const key = "gw_missing"
	for i, wantQueries := range []int32{1, 2, 2} {
		if _, ok := cache.ResolveKey(t.Context(), key); ok || queries.Load() != wantQueries || cache.HasL1Entry(key) != (i > 0) {
			t.Fatalf("lookup %d: ok=%v queries=%d cached=%v", i, ok, queries.Load(), cache.HasL1Entry(key))
		}
	}
	w := httptest.NewRecorder()
	m.Handler().ServeHTTP(w, httptest.NewRequest("GET", "/", nil))
	for _, line := range []string{`capgate_apikey_cache_total{result="miss"} 2`, `capgate_apikey_cache_total{result="hit_negative"} 1`} {
		if !strings.Contains(w.Body.String(), line+"\n") {
			t.Fatalf("missing counter %s", line)
		}
	}
}
