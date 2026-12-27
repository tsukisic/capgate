package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/http/pprof"
	"os"
	"os/signal"
	"runtime"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/tsukisic/capgate/internal/admission"
	"github.com/tsukisic/capgate/internal/config"
	"github.com/tsukisic/capgate/internal/entitlement"
	"github.com/tsukisic/capgate/internal/healthprobe"
	"github.com/tsukisic/capgate/internal/identity"
	"github.com/tsukisic/capgate/internal/ledger"
	"github.com/tsukisic/capgate/internal/mcproxy"
	"github.com/tsukisic/capgate/internal/metrics"
	"github.com/tsukisic/capgate/internal/pg"
	"github.com/tsukisic/capgate/internal/server"
	"github.com/tsukisic/capgate/internal/tools/kb"
)

const entitlementReadyWait = 3 * time.Second

// waitEntitlementReady bounds startup wait for initial Kafka partition assignment.
// On timeout or cancellation it logs entitlement_degraded=true and lets HTTP start
// under the L1/L2 remaining-TTL fallback contract.
func waitEntitlementReady(ctx context.Context, ready <-chan struct{}, timeout time.Duration, log *slog.Logger, group string) bool {
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	if ready == nil {
		return true
	}
	select {
	case <-ready:
		return true
	default:
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-ready:
		return true
	case <-timer.C:
		log.Warn("entitlement subscriber ready wait timed out; starting degraded",
			"group", group, "timeout", timeout, "reason", "timeout", "entitlement_degraded", true)
		return false
	case <-ctx.Done():
		log.Warn("entitlement subscriber ready wait canceled; starting degraded",
			"group", group, "reason", "context_canceled", "error", ctx.Err(), "entitlement_degraded", true)
		return false
	}
}

func validateRuntimeDeps(cfg config.Config) error {
	if strings.TrimSpace(cfg.Redis.URL) == "" {
		return errors.New("redis.url: required for capgate")
	}
	if len(cfg.Kafka.Brokers) == 0 {
		return errors.New("kafka.brokers: at least one broker is required for capgate")
	}
	return nil
}

func run(configPath string, log *slog.Logger) error {
	cfg, err := config.Load(configPath)
	if err != nil {
		return err
	}
	if err := validateRuntimeDeps(cfg); err != nil {
		return err
	}
	db, err := pg.OpenWithPool(cfg.Database.URL, pg.PoolConfig{
		MaxOpenConns:    cfg.Database.MaxOpenConns,
		MaxIdleConns:    cfg.Database.MaxIdleConns,
		ConnMaxLifetime: cfg.Database.ConnMaxLifetime,
	})
	if err != nil {
		return err
	}
	pool, err := db.DB()
	if err != nil {
		return err
	}
	defer func() { _ = pool.Close() }()

	rdb, err := admission.NewRedisClient(cfg.Redis)
	if err != nil {
		return err
	}
	defer func() { _ = rdb.Close() }()

	readinessChecks := []func(context.Context) error{
		pool.PingContext,
		func(ctx context.Context) error { return rdb.Ping(ctx).Err() },
	}

	lifecycle := server.NewLifecycle(cfg.Lifecycle.MaxRequestDuration)
	defer lifecycle.CancelRequests()
	m := metrics.New()
	m.RegisterDBStats(pool, "capgate")
	router := server.NewWithMetrics(log, lifecycle.Readiness(server.CompositePing(readinessChecks...)), m)
	router.Use(lifecycle.Middleware())
	accounting := ledger.New(db)
	var knowledge *kb.Client
	if cfg.KB.Address != "" {
		knowledge, err = kb.New(cfg.KB.Address, cfg.Auth.KBServiceToken, kb.DefaultTimeout)
		if err != nil {
			return err
		}
		defer func() { _ = knowledge.Close() }()
	}

	redisCfg := cfg.Redis.WithDefaults()
	wmTTL := entitlement.WatermarkTTL(redisCfg.EntitlementL2TTL, redisCfg.NegativeKeyTTL, redisCfg.PGFallbackTimeout)
	keyCache := identity.NewAPIKeyCache(db, rdb, identity.KeyCacheConfig{
		L1TTL:                 redisCfg.EntitlementL1TTL,
		L2TTL:                 redisCfg.EntitlementL2TTL,
		NegativeKeyTTL:        redisCfg.NegativeKeyTTL,
		NegativeKeyMaxEntries: redisCfg.NegativeKeyMaxEntries,
		PGFallbackTimeout:     redisCfg.PGFallbackTimeout,
		WatermarkTTL:          wmTTL,
	}, m)
	entCache := entitlement.NewCache(db, rdb, entitlement.CacheConfig{
		L1TTL:             redisCfg.EntitlementL1TTL,
		L1Size:            redisCfg.EntitlementL1Size,
		L2TTL:             redisCfg.EntitlementL2TTL,
		PGFallbackTimeout: redisCfg.PGFallbackTimeout,
		WatermarkTTL:      wmTTL,
	}, m)

	kafkaCfg := cfg.Kafka.WithDefaults()
	sub, err := entitlement.NewSubscriber(rdb, entCache, keyCache, m, entitlement.SubscriberConfig{
		Brokers:      kafkaCfg.Brokers,
		Topic:        kafkaCfg.EntitlementTopic,
		ClientID:     kafkaCfg.ClientID,
		InstanceID:   cfg.EffectiveInstanceID(),
		WatermarkTTL: wmTTL,
		RedisTimeout: redisCfg.PGFallbackTimeout,
	}, log)
	if err != nil {
		return err
	}
	subCtx, subCancel := context.WithCancel(context.Background())
	subDone := make(chan struct{})
	go func() {
		defer close(subDone)
		sub.Run(subCtx)
	}()
	var stopOnce sync.Once
	defer func() {
		stopOnce.Do(func() {
			subCancel()
			<-subDone
			sub.Close()
		})
	}()
	log.Info("entitlement subscriber started",
		"group", sub.Group(),
		"topic", kafkaCfg.EntitlementTopic,
	)

	var mcpManager *mcproxy.Manager
	if len(cfg.MCPUpstreams) > 0 {
		mcpManager = mcproxy.New(cfg.MCPUpstreams, log)
		defer mcpManager.Close()
	}

	server.RegisterRoutesWithOptions(router, cfg, db, knowledge, accounting, log, server.Options{
		Redis:            rdb,
		Metrics:          m,
		APIKeyCache:      keyCache,
		EntitlementCache: entCache,
		MCPManager:       mcpManager,
	})

	if pprofAddr := strings.TrimSpace(os.Getenv("CAPGATE_PPROF_LISTEN")); pprofAddr != "" {
		pprofSrv, err := startPprofServer(pprofAddr, log)
		if err != nil {
			return err
		}
		defer func() {
			pprofCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = pprofSrv.Shutdown(pprofCtx)
		}()
	}

	srv := &http.Server{
		Addr:              cfg.Listen,
		BaseContext:       lifecycle.BaseContext,
		Handler:           router,
		ReadHeaderTimeout: 5 * time.Second,
		IdleTimeout:       120 * time.Second,
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	waitEntitlementReady(ctx, sub.Ready(), entitlementReadyWait, log, sub.Group())
	done := make(chan error, 1)
	go func() { done <- srv.ListenAndServe() }()
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		shutdown(srv, lifecycle, cfg.Lifecycle.ReadinessWait, cfg.Lifecycle.DrainTimeout)
		return nil
	}
}

func startPprofServer(addr string, log *slog.Logger) (*http.Server, error) {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("pprof listen %q: %w", addr, err)
	}
	runtime.SetMutexProfileFraction(1)
	mux := http.NewServeMux()
	mux.HandleFunc("/debug/pprof/", pprof.Index)
	mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
	mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
	mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
	mux.HandleFunc("/debug/pprof/trace", pprof.Trace)
	srv := &http.Server{Addr: ln.Addr().String(), Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	go func() {
		log.Info("pprof server listening", "addr", srv.Addr)
		if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("pprof server failed", "error", err)
		}
	}()
	return srv, nil
}

func shutdown(srv *http.Server, lifecycle *server.Lifecycle, readinessWait, drainTimeout time.Duration) {
	// DESIGN §3.1 step 1: withdraw readiness, stop advertising keep-alive so reverse
	// proxies drain pooled connections cleanly before listener close, and wait for
	// routing to converge.
	lifecycle.StartDrain()
	srv.SetKeepAlivesEnabled(false)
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
	healthcheckURL := flag.String("healthcheck-url", "", "probe HTTP URL and exit 0 on 200")
	flag.Parse()
	if *healthcheckURL != "" {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		err := healthprobe.Probe(ctx, *healthcheckURL)
		cancel()
		if err != nil {
			os.Exit(1)
		}
		return
	}
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	if err := run("config.yaml", log); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Error("startup or shutdown failed", "error", err)
		os.Exit(1)
	}
}
