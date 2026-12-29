package redistest

import (
	"context"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/tsukisic/capgate/internal/testkit"
)

func TestWithDBIndex(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name    string
		raw     string
		db      int
		want    string
		wantErr bool
	}{
		{name: "replace db", raw: "redis://127.0.0.1:6379/0", db: 7, want: "redis://127.0.0.1:6379/7"},
		{name: "append db", raw: "redis://127.0.0.1:6379", db: 3, want: "redis://127.0.0.1:6379/3"},
		{name: "preserve auth and query", raw: "redis://:secret@127.0.0.1:6379/2?dial_timeout=2s", db: 11, want: "redis://:secret@127.0.0.1:6379/11?dial_timeout=2s"},
		{name: "negative db rejected", raw: "redis://127.0.0.1:6379/0", db: -1, wantErr: true},
		{name: "missing host rejected", raw: "not-a-url", db: 1, wantErr: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got, err := withDBIndex(tc.raw, tc.db)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("withDBIndex(%q, %d) = %q, want error", tc.raw, tc.db, got)
				}
				return
			}
			if err != nil || got != tc.want {
				t.Fatalf("withDBIndex(%q, %d) = (%q, %v), want %q", tc.raw, tc.db, got, err, tc.want)
			}
		})
	}
}

func TestWithDBIndexStripsDBQueryOverride(t *testing.T) {
	t.Parallel()
	got, err := withDBIndex("redis://localhost:6379/0?db=3&read_timeout=2s", 7)
	if err != nil {
		t.Fatal(err)
	}
	opts, err := redis.ParseURL(got)
	if err != nil {
		t.Fatalf("ParseURL(%q): %v", got, err)
	}
	if opts.DB != 7 {
		t.Fatalf("ParseURL(%q).DB = %d, want 7", got, opts.DB)
	}
	if opts.ReadTimeout != 2*time.Second {
		t.Fatalf("ParseURL(%q).ReadTimeout = %v, want 2s", got, opts.ReadTimeout)
	}
}

func TestRenewLockLoopRenewsLeaseAndStopsOnCancel(t *testing.T) {
	fakeRedis := testkit.NewFakeRedis()
	rdb := fakeRedis.Client()
	defer func() { _ = rdb.Close() }()
	ctx, cancel := context.WithCancel(t.Context())

	key := dbLockKey(7)
	if err := rdb.Set(ctx, key, "owner-a", time.Second).Err(); err != nil {
		t.Fatal(err)
	}
	ticks := make(chan time.Time)
	renewed := make(chan struct{}, 1)
	done := make(chan struct{})
	go func() {
		defer close(done)
		runRenewLockTicks(ctx, ticks, func(ctx context.Context) (bool, error) {
			ok, err := renewLockScript.Run(ctx, rdb, []string{key}, "owner-a", dbLockTTL.Milliseconds()).Int()
			renewed <- struct{}{}
			return ok == 1, err
		})
	}()

	ticks <- time.Now()
	select {
	case <-renewed:
	case <-time.After(time.Second):
		t.Fatal("lease renewal did not run")
	}
	ttl, err := rdb.PTTL(ctx, key).Result()
	if err != nil {
		t.Fatal(err)
	}
	if ttl < dbLockTTL/2 {
		t.Fatalf("renewed TTL = %v, want close to %v", ttl, dbLockTTL)
	}

	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("renewal loop did not stop after cancel")
	}
}

func TestRenewLockLoopStopsWhenLeaseOwnerChanged(t *testing.T) {
	t.Parallel()
	fakeRedis := testkit.NewFakeRedis()
	rdb := fakeRedis.Client()
	defer func() { _ = rdb.Close() }()
	ctx := t.Context()

	key := dbLockKey(8)
	if err := rdb.Set(ctx, key, "owner-new", time.Second).Err(); err != nil {
		t.Fatal(err)
	}
	ticks := make(chan time.Time)
	done := make(chan struct{})
	go func() {
		defer close(done)
		runRenewLockTicks(ctx, ticks, func(ctx context.Context) (bool, error) {
			ok, err := renewLockScript.Run(ctx, rdb, []string{key}, "owner-old", dbLockTTL.Milliseconds()).Int()
			return ok == 1, err
		})
	}()

	ticks <- time.Now()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("renewal loop did not stop after losing lease ownership")
	}
	if value, _ := fakeRedis.Value(key); value != "owner-new" {
		t.Fatalf("lease owner changed to %q", value)
	}
}
