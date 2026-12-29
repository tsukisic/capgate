package entitlement_test

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tsukisic/capgate/internal/admission/redistest"
	"github.com/tsukisic/capgate/internal/entitlement"
	"github.com/tsukisic/capgate/internal/identity"
	"github.com/tsukisic/capgate/internal/metrics"
	"github.com/tsukisic/capgate/internal/pg/pgtest"
	"gorm.io/gorm"
)

const cacheKey = "gw_cache_steps"

func cacheFixture(t *testing.T) (*gorm.DB, identity.Principal) {
	t.Helper()
	db := pgtest.Open(t)
	digest := sha256.Sum256([]byte(cacheKey))
	for _, query := range []string{
		`INSERT INTO capgate.projects (id,name) VALUES ('alpha','Alpha')`,
		`INSERT INTO capgate.plans (id,project_id,name,capabilities,max_concurrency,enforce_balance) VALUES ('plan-a','alpha','A','{}',2,false)`,
		`INSERT INTO capgate.consumers (id,project_id,plan_id,kind,name,version) VALUES ('alice','alpha','plan-a','end_user','Alice',2)`,
	} {
		if err := db.Exec(query).Error; err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Exec(`INSERT INTO capgate.api_keys (id,consumer_id,key_hash,key_prefix) VALUES ('k1','alice',?,'gw_cache')`, digest[:]).Error; err != nil {
		t.Fatal(err)
	}
	return db, identity.Principal{ProjectID: "alpha", ConsumerID: "alice", PlanID: "plan-a", ConsumerVersion: 2, PlanVersion: 1}
}

func checkCacheCounters(t *testing.T, m *metrics.Metrics, want ...string) {
	t.Helper()
	w := httptest.NewRecorder()
	m.Handler().ServeHTTP(w, httptest.NewRequest("GET", "/", nil))
	var got []string
	for line := range strings.SplitSeq(w.Body.String(), "\n") {
		if strings.HasPrefix(line, "capgate_entitlement_") || strings.HasPrefix(line, "capgate_apikey_cache_total") {
			got = append(got, line)
		}
	}
	slices.Sort(got)
	slices.Sort(want)
	if !slices.Equal(got, want) {
		t.Fatalf("counters = %v, want %v", got, want)
	}
}

// Done is evaluated by the waiter's select after DoChan has registered it.
type cacheWaiter struct {
	context.Context
	signalJoined func()
}

func (w cacheWaiter) Done() <-chan struct{} {
	w.signalJoined()
	return w.Context.Done()
}

func TestCacheLeaderCancellation(t *testing.T) {
	for _, kind := range []string{"entitlement", "key"} {
		t.Run(kind, func(t *testing.T) {
			db, p := cacheFixture(t)
			m := metrics.New()
			var queries atomic.Int32
			started := make(chan struct{})
			joined := make(chan struct{})
			waiter := cacheWaiter{t.Context(), sync.OnceFunc(func() { close(joined) })}
			// Hold the shared query until the leader has returned and the waiter has joined.
			if err := db.Callback().Row().Before("gorm:row").Register("test:hold", func(tx *gorm.DB) {
				if queries.Add(1) == 1 {
					close(started)
					select {
					case <-joined:
					case <-tx.Statement.Context.Done():
					}
				}
			}); err != nil {
				t.Fatal(err)
			}
			ent := entitlement.NewCache(db, nil, entitlement.CacheConfig{}, m)
			keys := identity.NewAPIKeyCache(db, nil, identity.KeyCacheConfig{}, m)
			lookup := func(ctx context.Context) bool {
				if kind == "key" {
					principal, ok := keys.ResolveKey(ctx, cacheKey)
					return ok && principal.ConsumerID == p.ConsumerID
				}
				snap, err := ent.Load(ctx, p)
				return err == nil && snap != nil
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			first := make(chan bool, 1)
			go func() { first <- lookup(ctx) }()
			select {
			case <-started:
			case <-time.After(5 * time.Second):
				t.Fatal("PG query did not start")
			}
			cancel()
			if <-first {
				t.Fatal("canceled leader succeeded")
			}
			if !lookup(waiter) || queries.Load() != 1 {
				t.Fatalf("shared lookup failed, queries=%d", queries.Load())
			}
			if kind == "key" {
				checkCacheCounters(t, m, `capgate_apikey_cache_total{result="miss"} 1`)
				return
			}
			p.ConsumerVersion--
			if _, err := ent.Load(t.Context(), p); !errors.Is(err, sql.ErrNoRows) || queries.Load() != 1 {
				t.Fatalf("invalidated hit: %v, queries=%d", err, queries.Load())
			}
			checkCacheCounters(t, m, `capgate_entitlement_cache_total{result="miss",tier="l1"} 2`, `capgate_entitlement_cache_total{result="hit",tier="pg"} 1`, `capgate_entitlement_cache_total{result="hit",tier="l1"} 1`)
		})
	}
}

func TestCacheWatermarkWriteBack(t *testing.T) {
	db, p := cacheFixture(t)
	for _, outcome := range []string{"error", "rejected_stale"} {
		t.Run(outcome, func(t *testing.T) {
			rdb, _ := redistest.Start(t)
			m := metrics.New()
			ctx := t.Context()
			wantL1 := outcome == "error"
			if wantL1 {
				if err := rdb.Close(); err != nil {
					t.Fatal(err)
				}
			} else if err := rdb.Set(ctx, identity.ConsumerWatermarkKey(p.ConsumerID), 1<<40, time.Minute).Err(); err != nil {
				t.Fatal(err)
			}
			ent := entitlement.NewCache(db, rdb, entitlement.CacheConfig{}, m)
			keys := identity.NewAPIKeyCache(db, rdb, identity.KeyCacheConfig{}, m)
			snap, loadErr := ent.Load(ctx, p)
			if wantL1 {
				if loadErr != nil || snap == nil {
					t.Fatalf("snapshot: %v %v", snap, loadErr)
				}
			} else if snap != nil || !errors.Is(loadErr, entitlement.ErrStaleWatermark) {
				t.Fatalf("persistent stale must fail closed: snap=%+v err=%v", snap, loadErr)
			}
			principal, keyOK := keys.ResolveKey(ctx, cacheKey)
			if wantL1 {
				if !keyOK || principal.ConsumerID != p.ConsumerID {
					t.Fatalf("principal: %+v", principal)
				}
			} else if keyOK {
				t.Fatalf("persistent stale key must fail closed: %+v", principal)
			}
			_, cached := ent.L1Expiry(p.ConsumerID)
			if cached != wantL1 || keys.HasL1Entry(cacheKey) != wantL1 {
				t.Fatalf("L1 entitlement=%t key=%t want %t", cached, keys.HasL1Entry(cacheKey), wantL1)
			}
			want := []string{`capgate_apikey_cache_total{result="miss"} 1`, `capgate_entitlement_cache_total{result="miss",tier="l1"} 1`}
			if wantL1 {
				want = append(want,
					`capgate_entitlement_watermark_total{result="error"} 2`,
					`capgate_entitlement_cache_total{result="hit",tier="pg"} 1`,
					`capgate_apikey_cache_total{result="error"} 1`,
					`capgate_entitlement_cache_total{result="error",tier="l2"} 1`,
				)
			} else {
				want = append(want,
					`capgate_entitlement_watermark_total{result="rejected_stale"} 4`,
					`capgate_entitlement_cache_total{result="hit",tier="pg"} 2`,
					`capgate_entitlement_cache_total{result="miss",tier="l2"} 1`,
				)
			}
			checkCacheCounters(t, m, want...)
		})
	}
}

func TestCacheL2DenialsStopFallback(t *testing.T) {
	rdb, _ := redistest.Start(t)
	ctx := t.Context()
	m := metrics.New()
	digest := sha256.Sum256([]byte(cacheKey))
	if err := rdb.Set(ctx, identity.KeyCacheKey(hex.EncodeToString(digest[:])), "none", time.Minute).Err(); err != nil {
		t.Fatal(err)
	}
	if err := rdb.Set(ctx, entitlement.CacheKey("alice"), `{"disabled":true}`, time.Minute).Err(); err != nil {
		t.Fatal(err)
	}
	// Neither denial should need a database, including after promotion to L1.
	keys := identity.NewAPIKeyCache(nil, rdb, identity.KeyCacheConfig{}, m)
	ent := entitlement.NewCache(nil, rdb, entitlement.CacheConfig{}, m)
	for range 2 {
		if _, ok := keys.ResolveKey(ctx, cacheKey); ok {
			t.Fatal("negative key accepted")
		}
		if _, err := ent.Load(ctx, identity.Principal{ConsumerID: "alice"}); !errors.Is(err, sql.ErrNoRows) {
			t.Fatalf("disabled consumer: %v", err)
		}
	}
	checkCacheCounters(t, m,
		`capgate_apikey_cache_total{result="hit_negative"} 2`,
		`capgate_entitlement_cache_total{result="miss",tier="l1"} 1`,
		`capgate_entitlement_cache_total{result="hit",tier="l2"} 1`,
		`capgate_entitlement_cache_total{result="hit",tier="l1"} 1`)
}
