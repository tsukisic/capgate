// Package redistest starts a real Redis 7.4 container configured with
// --maxmemory-policy noeviction for integration tests.
package redistest

import (
	"context"
	"fmt"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

const (
	redisImage      = "redis:7.4-alpine"
	envTestRedisURL = "CAPGATE_TEST_REDIS_URL"
	dbLockPrefix    = "capgate:testdb:lock:"
	dbLockTTL       = 5 * time.Minute
)

var releaseLockScript = redis.NewScript(`
if redis.call("GET", KEYS[1]) == ARGV[1] then
	return redis.call("DEL", KEYS[1])
end
return 0
`)

var renewLockScript = redis.NewScript(`
if redis.call("GET", KEYS[1]) == ARGV[1] then
	return redis.call("PEXPIRE", KEYS[1], ARGV[2])
end
return 0
`)

var (
	sharedOnce sync.Once
	sharedInst *sharedRedis
	sharedErr  error
	leaseSeq   atomic.Uint64
)

type sharedRedis struct {
	baseURL string
	coord   *redis.Client
	maxDB   int
}

// Start returns an isolated Redis DB backed by CAPGATE_TEST_REDIS_URL when set
// (e.g. CI service container) or a shared per-package Redis 7.4 container with
// --maxmemory-policy noeviction.
func Start(t *testing.T) (*redis.Client, string) {
	t.Helper()
	if testing.Short() {
		t.Skip("skipping Redis container integration test in -short mode")
	}
	inst := getSharedRedis(t)
	dbIndex, owner := inst.leaseDB(t)
	stopRenewal := inst.startLeaseRenewal(dbIndex, owner)
	redisURL, err := withDBIndex(inst.baseURL, dbIndex)
	if err != nil {
		stopRenewal()
		inst.releaseDB(dbIndex, owner)
		t.Fatalf("build redis url for db %d: %v", dbIndex, err)
	}
	client, err := newClient(redisURL)
	if err != nil {
		stopRenewal()
		inst.releaseDB(dbIndex, owner)
		t.Fatalf("connect redis db %d: %v", dbIndex, err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := client.FlushDB(ctx).Err(); err != nil {
		_ = client.Close()
		stopRenewal()
		inst.releaseDB(dbIndex, owner)
		t.Fatalf("flush redis db %d on acquire: %v", dbIndex, err)
	}
	t.Cleanup(func() {
		stopRenewal()
		_ = client.Close()
		inst.releaseDB(dbIndex, owner)
	})
	return client, redisURL
}

// StartControllable launches a dedicated Redis 7.4 container with noeviction and also
// returns a stop function so fault-injection tests can terminate Redis mid-test.
func StartControllable(t *testing.T) (*redis.Client, string, func()) {
	t.Helper()
	if testing.Short() {
		t.Skip("skipping Redis container integration test in -short mode")
	}
	ctx := context.Background()
	container, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		Image:        redisImage,
		Cmd:          []string{"redis-server", "--maxmemory-policy", "noeviction"},
		ExposedPorts: []string{"6379/tcp"},
		WaitingFor:   wait.ForLog("Ready to accept connections").WithStartupTimeout(30 * time.Second),
		Started:      true,
	})
	if err != nil {
		t.Fatal(err)
	}
	stopped := false
	stop := func() {
		if stopped {
			return
		}
		stopped = true
		if err := container.Terminate(ctx); err != nil {
			t.Logf("terminate redis container: %v", err)
		}
	}
	t.Cleanup(stop)

	host, err := container.Host(ctx)
	if err != nil {
		t.Fatal(err)
	}
	port, err := container.MappedPort(ctx, "6379/tcp")
	if err != nil {
		t.Fatal(err)
	}
	redisURL := fmt.Sprintf("redis://%s:%s/0", host, port.Port())
	client, err := newClient(redisURL)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	return client, redisURL, stop
}

func getSharedRedis(t *testing.T) *sharedRedis {
	t.Helper()
	sharedOnce.Do(func() {
		rawURL := strings.TrimSpace(os.Getenv(envTestRedisURL))
		if rawURL == "" {
			ctx := context.Background()
			container, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
				Image:        redisImage,
				Cmd:          []string{"redis-server", "--maxmemory-policy", "noeviction", "--databases", "32"},
				ExposedPorts: []string{"6379/tcp"},
				WaitingFor:   wait.ForLog("Ready to accept connections").WithStartupTimeout(30 * time.Second),
				Started:      true,
			})
			if err != nil {
				sharedErr = fmt.Errorf("start shared redis container: %w", err)
				return
			}
			// Ryuk automatically terminates this shared per-package container when the test binary exits.
			host, err := container.Host(ctx)
			if err != nil {
				sharedErr = fmt.Errorf("read shared redis host: %w", err)
				return
			}
			port, err := container.MappedPort(ctx, "6379/tcp")
			if err != nil {
				sharedErr = fmt.Errorf("read shared redis port: %w", err)
				return
			}
			rawURL = fmt.Sprintf("redis://%s:%s/0", host, port.Port())
		}

		coordURL, err := withDBIndex(rawURL, 0)
		if err != nil {
			sharedErr = err
			return
		}
		coord, err := newClient(coordURL)
		if err != nil {
			sharedErr = fmt.Errorf("connect shared redis coordinator: %w", err)
			return
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		maxDB := detectMaxDatabases(ctx, coord)
		sharedInst = &sharedRedis{
			baseURL: coordURL,
			coord:   coord,
			maxDB:   maxDB,
		}
	})
	if sharedErr != nil {
		t.Fatal(sharedErr)
	}
	return sharedInst
}

func detectMaxDatabases(ctx context.Context, coord *redis.Client) int {
	vals, err := coord.ConfigGet(ctx, "databases").Result()
	if err == nil {
		if raw, ok := vals["databases"]; ok {
			if n, convErr := strconv.Atoi(raw); convErr == nil && n >= 2 {
				return n
			}
		}
	}
	return 16
}

func (s *sharedRedis) leaseDB(t *testing.T) (int, string) {
	t.Helper()
	slots := s.maxDB - 1
	seq := leaseSeq.Add(1)
	owner := fmt.Sprintf("pid=%d:seq=%d:t=%d", os.Getpid(), seq, time.Now().UnixNano())
	start := int((uint64(os.Getpid()) + seq) % uint64(slots))
	deadline := time.Now().Add(15 * time.Second)
	for {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		for i := range slots {
			db := 1 + (start+i)%slots
			ok, err := s.coord.SetNX(ctx, dbLockKey(db), owner, dbLockTTL).Result()
			if err != nil {
				cancel()
				t.Fatalf("acquire redis test db lock %d: %v", db, err)
			}
			if ok {
				cancel()
				return db, owner
			}
		}
		cancel()
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for free redis test db slot (slots=%d)", slots)
		}
		time.Sleep(25 * time.Millisecond)
	}
}

func (s *sharedRedis) startLeaseRenewal(db int, owner string) func() {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		renewLockLoop(ctx, dbLockTTL/3, func(ctx context.Context) (bool, error) {
			rCtx, rCancel := context.WithTimeout(ctx, 2*time.Second)
			defer rCancel()
			renewed, err := renewLockScript.Run(rCtx, s.coord, []string{dbLockKey(db)}, owner, dbLockTTL.Milliseconds()).Int()
			return renewed == 1, err
		})
	}()
	var once sync.Once
	return func() {
		once.Do(func() {
			cancel()
			<-done
		})
	}
}

func renewLockLoop(ctx context.Context, interval time.Duration, renew func(context.Context) (bool, error)) {
	if interval <= 0 {
		interval = time.Second
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	runRenewLockTicks(ctx, ticker.C, renew)
}

func runRenewLockTicks(ctx context.Context, ticks <-chan time.Time, renew func(context.Context) (bool, error)) {
	for {
		select {
		case <-ctx.Done():
			return
		case _, ok := <-ticks:
			if !ok {
				return
			}
			renewed, err := renew(ctx)
			if err != nil {
				continue
			}
			if !renewed {
				return
			}
		}
	}
}

func (s *sharedRedis) releaseDB(db int, owner string) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = releaseLockScript.Run(ctx, s.coord, []string{dbLockKey(db)}, owner).Err()
}

func dbLockKey(db int) string {
	return dbLockPrefix + strconv.Itoa(db)
}

func withDBIndex(rawURL string, db int) (string, error) {
	if db < 0 {
		return "", fmt.Errorf("invalid redis db index %d", db)
	}
	u, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil {
		return "", fmt.Errorf("parse redis url: %w", err)
	}
	if u.Scheme == "" || u.Host == "" {
		return "", fmt.Errorf("invalid redis url %q", rawURL)
	}
	u.Path = "/" + strconv.Itoa(db)
	query := u.Query()
	for key := range query {
		if strings.EqualFold(key, "db") {
			query.Del(key)
		}
	}
	u.RawQuery = query.Encode()
	return u.String(), nil
}

func newClient(redisURL string) (*redis.Client, error) {
	opts, err := redis.ParseURL(redisURL)
	if err != nil {
		return nil, err
	}
	opts.DialTimeout = 2 * time.Second
	opts.ReadTimeout = 2 * time.Second
	opts.WriteTimeout = 2 * time.Second
	client := redis.NewClient(opts)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := client.Ping(ctx).Err(); err != nil {
		_ = client.Close()
		return nil, err
	}
	return client, nil
}
