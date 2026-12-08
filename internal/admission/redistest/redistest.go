// Package redistest starts a real Redis 7.4 container configured with
// --maxmemory-policy noeviction for integration tests.
package redistest

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

// Start launches a Redis 7.4 container with noeviction and returns a connected client and URL.
func Start(t *testing.T) (*redis.Client, string) {
	t.Helper()
	client, url, _ := StartControllable(t)
	return client, url
}

// StartControllable launches a Redis 7.4 container with noeviction and also returns a
// stop function so fault-injection tests can terminate Redis mid-test.
func StartControllable(t *testing.T) (*redis.Client, string, func()) {
	t.Helper()
	if testing.Short() {
		t.Skip("skipping Redis container integration test in -short mode")
	}
	ctx := context.Background()
	container, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		Image:        "redis:7.4-alpine",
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
	opts, err := redis.ParseURL(redisURL)
	if err != nil {
		t.Fatal(err)
	}
	opts.DialTimeout = 2 * time.Second
	opts.ReadTimeout = 2 * time.Second
	opts.WriteTimeout = 2 * time.Second
	client := redis.NewClient(opts)
	t.Cleanup(func() { _ = client.Close() })
	if err := client.Ping(ctx).Err(); err != nil {
		t.Fatal(err)
	}
	return client, redisURL, stop
}
