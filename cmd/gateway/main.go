package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/tsukisic/gateway/internal/admin"
	"github.com/tsukisic/gateway/internal/config"
	"github.com/tsukisic/gateway/internal/identity"
	"github.com/tsukisic/gateway/internal/ledger"
	"github.com/tsukisic/gateway/internal/pg"
	"github.com/tsukisic/gateway/internal/proxy"
	"github.com/tsukisic/gateway/internal/route"
	"github.com/tsukisic/gateway/internal/server"
	"github.com/tsukisic/gateway/internal/tools/kb"
	"github.com/tsukisic/gateway/internal/ui"
	"github.com/tsukisic/gateway/internal/upstreamslots"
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
	lifecycle := server.NewLifecycle(cfg.Lifecycle.MaxRequestDuration)
	defer lifecycle.CancelRequests()
	router := server.New(log, lifecycle.Readiness(pool.PingContext))
	router.Use(lifecycle.Middleware())
	accounting := ledger.New(db)
	stopSweep := startSweeper(accounting, cfg, log)
	defer stopSweep()
	ui.Mount(router)
	auth := server.Authenticate(identity.DefaultResolver{StaticToken: cfg.Auth.StaticToken})
	server.RegisterAdmin(router.Group("/admin", auth), admin.New(accounting, cfg, log))
	var knowledge *kb.Client
	if cfg.KB.Address != "" {
		knowledge, err = kb.New(cfg.KB.Address, cfg.Auth.KBServiceToken, kb.DefaultTimeout)
		if err != nil {
			return err
		}
		defer func() { _ = knowledge.Close() }()
	}
	server.RegisterKB(router.Group("/api/kb", auth), knowledge, accounting, log)
	server.RegisterMCP(router.Group("/mcp", auth), knowledge, accounting, log)
	v1 := router.Group("/v1", server.Authenticate(identity.DefaultResolver{
		StaticToken: cfg.Auth.StaticToken, KBServiceToken: cfg.Auth.KBServiceToken,
	}))
	entries := server.NewV1(log, route.New(cfg), proxy.New(upstreamslots.New(cfg.Upstreams)), accounting)
	entries.Register(v1)
	srv := &http.Server{
		Addr:              cfg.Listen,
		BaseContext:       lifecycle.BaseContext,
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
		shutdown(srv, lifecycle, cfg.Lifecycle.ReadinessWait, cfg.Lifecycle.DrainTimeout, stopSweep)
		return nil
	}
}

func startSweeper(accounting *ledger.Ledger, cfg config.Config, log *slog.Logger) func() {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		accounting.Run(ctx, cfg.Lifecycle.SweepInterval, cfg.Lifecycle.MaxRequestDuration, log)
	}()
	return func() { cancel(); <-done }
}

func shutdown(srv *http.Server, lifecycle *server.Lifecycle, readinessWait, drainTimeout time.Duration, stopSweep func()) {
	// DESIGN §3.1 step 1: withdraw readiness and allow routing to converge.
	lifecycle.StartDrain()
	stopSweep()
	time.Sleep(readinessWait)
	// Step 2: stop accepting connections and drain in-flight responses.
	ctx, cancel := context.WithTimeout(context.Background(), drainTimeout)
	defer cancel()
	if err := srv.Shutdown(ctx); err != nil {
		// Step 3: cancel remaining upstream requests and release blocked client I/O.
		lifecycle.CancelRequests()
		_ = srv.Close()
	}
	// Step 4: Close releases sockets; handlers still need to finish ledger writes
	// before run's deferred database pool close.
	lifecycle.WaitHandlers()
}

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	if err := run(log); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Error("startup or shutdown failed", "error", err)
		os.Exit(1)
	}
}
