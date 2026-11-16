package main

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/tsukisic/gateway/internal/call"
	"github.com/tsukisic/gateway/internal/config"
	"github.com/tsukisic/gateway/internal/identity"
	"github.com/tsukisic/gateway/internal/ledger"
	"github.com/tsukisic/gateway/internal/pg"
	"github.com/tsukisic/gateway/internal/proxy"
	"github.com/tsukisic/gateway/internal/route"
	"github.com/tsukisic/gateway/internal/server"
	"github.com/tsukisic/gateway/internal/ui"
)

func run(log *slog.Logger) error {
	cfg, err := config.Load("config.yaml")
	if err != nil {
		return err
	}
	db, err := pg.Open(cfg.Database.URL)
	if err != nil {
		return err
	}
	pool, err := db.DB()
	if err != nil {
		return err
	}
	defer func() { _ = pool.Close() }()
	var draining atomic.Bool
	router := server.New(log, func(ctx context.Context) error {
		if draining.Load() {
			return errors.New("draining")
		}
		return pool.PingContext(ctx)
	})
	router.Use(func(c *gin.Context) {
		if strings.HasPrefix(c.Request.URL.Path, "/v1/") {
			identity.Middleware(identity.DefaultResolver{StaticToken: cfg.Auth.StaticToken})(c)
		}
	})
	accounting := ledger.New(db)
	sweepCtx, stopSweep := context.WithCancel(context.Background())
	var sweep sync.WaitGroup
	sweep.Add(1)
	go func() {
		defer sweep.Done()
		accounting.Run(sweepCtx, cfg.Lifecycle.SweepInterval, cfg.Lifecycle.MaxRequestDuration, log)
	}()
	defer func() { stopSweep(); sweep.Wait() }()
	root, cancelRequests := context.WithCancelCause(context.Background())
	defer cancelRequests(nil)
	var handlers sync.WaitGroup
	router.Use(func(c *gin.Context) {
		handlers.Add(1)
		defer handlers.Done()
		ctx, cancel := context.WithTimeout(c.Request.Context(), cfg.Lifecycle.MaxRequestDuration)
		defer cancel()
		c.Request = c.Request.WithContext(ctx)
		c.Next()
	})
	ui.Mount(router)
	server.RegisterChat(router, log, route.New(cfg), proxy.New(), accounting)
	srv := &http.Server{
		Addr:              cfg.Listen,
		BaseContext:       func(net.Listener) context.Context { return root },
		Handler:           router,
		ReadHeaderTimeout: 5 * time.Second,
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	done := make(chan error, 1)
	go func() { done <- srv.ListenAndServe() }()
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		draining.Store(true)
		stopSweep()
		time.Sleep(cfg.Lifecycle.ReadinessWait)
		shutdown, cancel := context.WithTimeout(context.Background(), cfg.Lifecycle.DrainTimeout)
		defer cancel()
		if err := srv.Shutdown(shutdown); err != nil {
			cancelRequests(call.ErrShutdown)
			// Cancellation releases upstream reads; handlers finish their bounded ledger writes.
			_ = srv.Close()
			handlers.Wait()
			return nil
		}
		return nil
	}
}

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	if err := run(log); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Error("startup or shutdown failed", "error", err)
		os.Exit(1)
	}
}
