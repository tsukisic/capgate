package main

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/tsukisic/capgate/internal/call"
	"github.com/tsukisic/capgate/internal/config"
	"github.com/tsukisic/capgate/internal/healthprobe"
	"github.com/tsukisic/capgate/internal/server"
)

func TestShutdownWaitsForFinalization(t *testing.T) {
	lifecycle := server.NewLifecycle(time.Minute)
	defer lifecycle.CancelRequests()
	router := server.New(slog.New(slog.NewTextHandler(io.Discard, nil)), lifecycle.Readiness(func(context.Context) error { return nil }))
	router.Use(lifecycle.Middleware())
	canceled := make(chan error, 1)
	finalize := make(chan struct{})
	router.GET("/stream", func(c *gin.Context) {
		_, _ = io.WriteString(c.Writer, "started\n")
		c.Writer.Flush()
		<-c.Request.Context().Done()
		canceled <- context.Cause(c.Request.Context())
		<-finalize
	})
	srv := httptest.NewUnstartedServer(router)
	srv.Config.BaseContext = lifecycle.BaseContext
	srv.Start()
	defer srv.Close()
	defer func() {
		select {
		case <-finalize:
		default:
			close(finalize)
		}
	}()
	resp, err := http.Get(srv.URL + "/stream")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	done := make(chan struct{})
	go func() { shutdown(srv.Config, lifecycle, 0, 20*time.Millisecond); close(done) }()
	select {
	case cause := <-canceled:
		if !errors.Is(cause, call.ErrShutdown) {
			t.Fatal(cause)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("remaining handler not canceled")
	}
	if !lifecycle.Draining() {
		t.Error("readiness retained during drain")
	}
	select {
	case <-done:
		t.Error("shutdown returned before ledger finalization")
	default:
	}
	close(finalize)
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("shutdown did not finish")
	}
}

func TestProbeHealth(t *testing.T) {
	okSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer okSrv.Close()
	if err := healthprobe.Probe(context.Background(), okSrv.URL); err != nil {
		t.Fatalf("expected 200 probe to succeed, got: %v", err)
	}

	failSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer failSrv.Close()
	if err := healthprobe.Probe(context.Background(), failSrv.URL); err == nil {
		t.Fatal("expected 503 probe to fail")
	}

	if err := healthprobe.Probe(context.Background(), "http://127.0.0.1:1"); err == nil {
		t.Fatal("expected unreachable probe to fail")
	}
}

func TestValidateRuntimeDepsAndRunFailFast(t *testing.T) {
	if err := validateRuntimeDeps(config.Config{
		Kafka: config.KafkaConfig{Brokers: []string{"kafka:9092"}},
	}); err == nil || !strings.Contains(err.Error(), "redis.url") {
		t.Fatalf("expected redis.url error, got %v", err)
	}

	if err := validateRuntimeDeps(config.Config{
		Redis: config.RedisConfig{URL: "redis://127.0.0.1:6379/0"},
	}); err == nil || !strings.Contains(err.Error(), "kafka.brokers") {
		t.Fatalf("expected kafka.brokers error, got %v", err)
	}

	if err := validateRuntimeDeps(config.Config{
		Redis: config.RedisConfig{URL: "redis://127.0.0.1:6379/0"},
		Kafka: config.KafkaConfig{Brokers: []string{"kafka:9092"}},
	}); err != nil {
		t.Fatalf("expected valid deps to pass, got %v", err)
	}

	_, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("CAPGATE_TEST_ADMIN", "admin-secret")
	t.Setenv("CAPGATE_TEST_PRIV", base64.StdEncoding.EncodeToString(priv))
	t.Setenv("CAPGATE_REDIS_URL", "")
	t.Setenv("CAPGATE_KAFKA_BROKERS", "")

	baseYAML := `listen: ":8080"
database:
  url: postgres://127.0.0.1:5432/capgate?sslmode=disable
auth:
  admin_token_env: CAPGATE_TEST_ADMIN
  delegation:
    private_key_env: CAPGATE_TEST_PRIV
    key_id: k1
`
	log := slog.New(slog.DiscardHandler)

	t.Run("run fails fast without redis.url", func(t *testing.T) {
		cfgFile := filepath.Join(t.TempDir(), "config.yaml")
		if err := os.WriteFile(cfgFile, []byte(baseYAML+"kafka:\n  brokers: ['127.0.0.1:9092']\n"), 0600); err != nil {
			t.Fatal(err)
		}
		t.Setenv("CAPGATE_KAFKA_BROKERS", "127.0.0.1:9092")
		if err := run(cfgFile, log); err == nil || !strings.Contains(err.Error(), "redis.url") {
			t.Fatalf("expected redis.url fail-fast error, got %v", err)
		}
	})

	t.Run("run fails fast without kafka.brokers", func(t *testing.T) {
		cfgFile := filepath.Join(t.TempDir(), "config.yaml")
		if err := os.WriteFile(cfgFile, []byte(baseYAML+"redis:\n  url: redis://127.0.0.1:6379/0\n"), 0600); err != nil {
			t.Fatal(err)
		}
		t.Setenv("CAPGATE_REDIS_URL", "redis://127.0.0.1:6379/0")
		t.Setenv("CAPGATE_KAFKA_BROKERS", "")
		if err := run(cfgFile, log); err == nil || !strings.Contains(err.Error(), "kafka.brokers") {
			t.Fatalf("expected kafka.brokers fail-fast error, got %v", err)
		}
	})
}

func TestStartPprofServer(t *testing.T) {
	srv, err := startPprofServer("127.0.0.1:0", slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = srv.Shutdown(t.Context()) }()
	resp, err := http.Get("http://" + srv.Addr + "/debug/pprof/")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status=%d, want 200", resp.StatusCode)
	}
}

func TestWaitEntitlementReady(t *testing.T) {
	t.Run("ready immediately returns true", func(t *testing.T) {
		var buf bytes.Buffer
		log := slog.New(slog.NewJSONHandler(&buf, nil))
		ready := make(chan struct{})
		close(ready)

		if ok := waitEntitlementReady(t.Context(), ready, 50*time.Millisecond, log, "capgate-gw-a"); !ok {
			t.Fatal("waitEntitlementReady = false, want true")
		}
		if buf.Len() != 0 {
			t.Fatalf("unexpected log output on ready: %s", buf.String())
		}
	})

	t.Run("timeout returns false and logs entitlement_degraded", func(t *testing.T) {
		var buf bytes.Buffer
		log := slog.New(slog.NewJSONHandler(&buf, nil))
		ready := make(chan struct{})

		start := time.Now()
		ok := waitEntitlementReady(t.Context(), ready, 25*time.Millisecond, log, "capgate-gw-a")
		elapsed := time.Since(start)
		if ok {
			t.Fatal("waitEntitlementReady = true, want false on timeout")
		}
		if elapsed > time.Second {
			t.Fatalf("waitEntitlementReady blocked for %v", elapsed)
		}

		var entry map[string]any
		if err := json.Unmarshal(buf.Bytes(), &entry); err != nil {
			t.Fatalf("unmarshal log %q: %v", buf.String(), err)
		}
		if entry["level"] != "WARN" {
			t.Fatalf("level = %v, want WARN", entry["level"])
		}
		if entry["entitlement_degraded"] != true {
			t.Fatalf("entitlement_degraded = %v, want true", entry["entitlement_degraded"])
		}
		if entry["reason"] != "timeout" {
			t.Fatalf("reason = %v, want timeout", entry["reason"])
		}
		if entry["group"] != "capgate-gw-a" {
			t.Fatalf("group = %v, want capgate-gw-a", entry["group"])
		}
	})

	t.Run("canceled context returns false without blocking", func(t *testing.T) {
		var buf bytes.Buffer
		log := slog.New(slog.NewJSONHandler(&buf, nil))
		ready := make(chan struct{})
		ctx, cancel := context.WithCancel(t.Context())
		go func() {
			time.Sleep(15 * time.Millisecond)
			cancel()
		}()

		start := time.Now()
		ok := waitEntitlementReady(ctx, ready, 5*time.Second, log, "capgate-gw-b")
		elapsed := time.Since(start)
		if ok {
			t.Fatal("waitEntitlementReady = true, want false on cancel")
		}
		if elapsed > time.Second {
			t.Fatalf("waitEntitlementReady blocked for %v after cancel", elapsed)
		}

		var entry map[string]any
		if err := json.Unmarshal(buf.Bytes(), &entry); err != nil {
			t.Fatalf("unmarshal log %q: %v", buf.String(), err)
		}
		if entry["level"] != "WARN" {
			t.Fatalf("level = %v, want WARN", entry["level"])
		}
		if entry["entitlement_degraded"] != true {
			t.Fatalf("entitlement_degraded = %v, want true", entry["entitlement_degraded"])
		}
		if entry["reason"] != "context_canceled" {
			t.Fatalf("reason = %v, want context_canceled", entry["reason"])
		}
	})
}
