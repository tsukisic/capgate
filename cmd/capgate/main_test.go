package main

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/tsukisic/capgate/internal/call"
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
	go func() { shutdown(srv.Config, lifecycle, 0, 20*time.Millisecond, func() {}); close(done) }()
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
