package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/tsukisic/gateway/internal/admission"
	"github.com/tsukisic/gateway/internal/config"
	"github.com/tsukisic/gateway/internal/ledger"
	"github.com/tsukisic/gateway/internal/metrics"
	"github.com/tsukisic/gateway/internal/pg"
	"github.com/tsukisic/gateway/internal/server"
	"github.com/tsukisic/gateway/internal/tools/kb"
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

	var rdb *redis.Client
	readinessChecks := []func(context.Context) error{pool.PingContext}
	if cfg.Redis.URL != "" {
		rdb, err = admission.NewRedisClient(cfg.Redis)
		if err != nil {
			return err
		}
		defer func() { _ = rdb.Close() }()
		readinessChecks = append(readinessChecks, func(ctx context.Context) error {
			return rdb.Ping(ctx).Err()
		})
	}

	lifecycle := server.NewLifecycle(cfg.Lifecycle.MaxRequestDuration)
	defer lifecycle.CancelRequests()
	m := metrics.New()
	router := server.NewWithMetrics(log, lifecycle.Readiness(server.CompositePing(readinessChecks...)), m)
	router.Use(lifecycle.Middleware())
	accounting := ledger.New(db)
	ui.Mount(router)
	var knowledge *kb.Client
	if cfg.KB.Address != "" {
		knowledge, err = kb.New(cfg.KB.Address, cfg.Auth.KBServiceToken, kb.DefaultTimeout)
		if err != nil {
			return err
		}
		defer func() { _ = knowledge.Close() }()
	}
	server.RegisterRoutesWithOptions(router, cfg, db, knowledge, accounting, log, server.Options{
		Redis:   rdb,
		Metrics: m,
	})
	stopSweep := startSweeper(accounting, cfg, log)
	defer stopSweep()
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
		accounting.RunWithCutoffs(
			ctx,
			cfg.Lifecycle.SweepInterval,
			cfg.Lifecycle.AdmittingTimeout,
			cfg.Lifecycle.MaxRequestDuration+cfg.Lifecycle.SweepGrace,
			log,
		)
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

func probeHealth(ctx context.Context, rawURL string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return err
	}
	client := &http.Client{Timeout: 2 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, resp.Body)
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("healthcheck returned status %d", resp.StatusCode)
	}
	return nil
}

func main() {
	healthcheckURL := flag.String("healthcheck-url", "", "probe HTTP URL and exit 0 on 200")
	flag.Parse()
	if *healthcheckURL != "" {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		err := probeHealth(ctx, *healthcheckURL)
		cancel()
		if err != nil {
			os.Exit(1)
		}
		return
	}
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	if err := run(log); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Error("startup or shutdown failed", "error", err)
		os.Exit(1)
	}
}
