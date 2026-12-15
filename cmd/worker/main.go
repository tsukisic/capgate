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
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/tsukisic/capgate/internal/admission"
	"github.com/tsukisic/capgate/internal/config"
	"github.com/tsukisic/capgate/internal/healthprobe"
	"github.com/tsukisic/capgate/internal/ledger"
	"github.com/tsukisic/capgate/internal/metrics"
	"github.com/tsukisic/capgate/internal/outbox"
	"github.com/tsukisic/capgate/internal/pg"
	"github.com/tsukisic/capgate/internal/rollup"
	"github.com/tsukisic/capgate/internal/settle"
	"github.com/tsukisic/capgate/internal/settlement"
)

const (
	topicEnsureAttempts = 15
	topicEnsureInterval = time.Second
	topicEnsureTimeout  = 5 * time.Second
)

func ensureTopicsWithRetry(ctx context.Context, kafkaCfg config.KafkaConfig, partitions int32, log *slog.Logger) error {
	if partitions <= 0 {
		partitions = 3
	}
	topics := map[string]int32{
		kafkaCfg.UsageTopic:       partitions,
		kafkaCfg.EntitlementTopic: partitions,
	}
	var lastErr error
	for attempt := 1; attempt <= topicEnsureAttempts; attempt++ {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		attemptCtx, cancel := context.WithTimeout(ctx, topicEnsureTimeout)
		err := outbox.EnsureTopics(attemptCtx, kafkaCfg.Brokers, topics)
		cancel()
		if err == nil {
			return nil
		}
		lastErr = err
		log.Warn("worker ensure topics failed; retrying", "attempt", attempt, "max_attempts", topicEnsureAttempts, "error", err)
		timer := time.NewTimer(topicEnsureInterval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
	return fmt.Errorf("ensure kafka topics after %d attempts: %w", topicEnsureAttempts, lastErr)
}

func startHealthServer(addr string, checks []func(context.Context) error, m *metrics.Metrics, log *slog.Logger) (*http.Server, <-chan error) {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "ok\n")
	})
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, r *http.Request) {
		probeCtx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		for _, check := range checks {
			if check == nil {
				continue
			}
			if err := check(probeCtx); err != nil {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
		}
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "ok\n")
	})
	if m != nil {
		mux.Handle("/metrics", m.Handler())
	}

	srv := &http.Server{
		Addr:              addr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      10 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	errCh := make(chan error, 1)
	go func() {
		log.Info("worker health server listening", "addr", addr)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
		close(errCh)
	}()
	return srv, errCh
}

func validateWorkerDeps(cfg config.Config) error {
	kafkaCfg := cfg.Kafka.WithDefaults()
	if len(kafkaCfg.Brokers) == 0 {
		return errors.New("kafka.brokers: at least one broker is required for worker")
	}
	if strings.TrimSpace(cfg.Redis.URL) == "" {
		return errors.New("redis.url: redis is required for worker")
	}
	return nil
}

func run(configPath string, log *slog.Logger) error {
	cfg, err := config.Load(configPath)
	if err != nil {
		return err
	}
	if err := validateWorkerDeps(cfg); err != nil {
		return err
	}
	kafkaCfg := cfg.Kafka.WithDefaults()
	workerCfg := cfg.Worker.WithDefaults()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()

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

	m := metrics.New()
	m.RegisterDBStats(pool, "capgate")
	rdb, err := admission.NewRedisClient(cfg.Redis)
	if err != nil {
		return err
	}
	defer func() { _ = rdb.Close() }()
	readinessChecks := []func(context.Context) error{
		pool.PingContext,
		func(c context.Context) error {
			return rdb.Ping(c).Err()
		},
	}
	admitter := admission.New(rdb, db, cfg.Redis, m, log)

	if err := ensureTopicsWithRetry(ctx, kafkaCfg, workerCfg.TopicPartitions, log); err != nil {
		return err
	}

	producer, err := outbox.NewProducer(kafkaCfg)
	if err != nil {
		return err
	}
	defer producer.Close()

	relay := outbox.NewRelay(db, producer, outbox.RelayConfig{
		Interval:       workerCfg.RelayInterval,
		BatchSize:      workerCfg.RelayBatchSize,
		ProduceTimeout: kafkaCfg.ProduceTimeout,
		Retention:      workerCfg.OutboxRetention,
	}, log)

	settler, err := settle.New(db, admitter, settle.Config{
		Kafka:     kafkaCfg,
		Group:     workerCfg.SettleGroup,
		BatchSize: workerCfg.SettleBatchSize,
		Metrics:   m,
	}, log)
	if err != nil {
		return err
	}
	defer settler.Close()

	aggregator, err := rollup.New(db, rollup.Config{
		Kafka:     kafkaCfg,
		Group:     workerCfg.RollupGroup,
		BatchSize: workerCfg.SettleBatchSize,
	}, log)
	if err != nil {
		return err
	}
	defer aggregator.Close()

	accounting := ledger.New(db)
	settlement.ConfigureLedger(accounting, admitter, cfg, log)

	var healthSrv *http.Server
	var healthErrCh <-chan error
	if workerCfg.HealthListen != "" {
		healthSrv, healthErrCh = startHealthServer(workerCfg.HealthListen, readinessChecks, m, log)
	}

	log.Info("worker starting",
		"brokers", kafkaCfg.Brokers,
		"usage_topic", kafkaCfg.UsageTopic,
		"entitlement_topic", kafkaCfg.EntitlementTopic,
		"settle_group", workerCfg.SettleGroup,
		"rollup_group", workerCfg.RollupGroup,
		"sweep_interval", cfg.Lifecycle.SweepInterval.String(),
	)

	var wg sync.WaitGroup
	wg.Go(func() { relay.Run(ctx) })
	wg.Go(func() { settler.Run(ctx) })
	wg.Go(func() { aggregator.Run(ctx) })
	wg.Go(func() {
		accounting.RunWithAdvisoryLock(
			ctx,
			cfg.Lifecycle.SweepInterval,
			cfg.Lifecycle.AdmittingTimeout,
			cfg.Lifecycle.MaxRequestDuration+cfg.Lifecycle.SweepGrace,
			log,
		)
	})

	var runErr error
	select {
	case <-ctx.Done():
	case err, ok := <-healthErrCh:
		if ok && err != nil {
			runErr = err
			stop()
		}
	}

	log.Info("worker shutting down; finishing current batches and committing offsets")
	if healthSrv != nil {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_ = healthSrv.Shutdown(shutdownCtx)
		cancel()
	}
	wg.Wait()
	log.Info("worker stopped cleanly")
	return runErr
}

func main() {
	configPath := flag.String("config", "config.yaml", "path to config file")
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
	if err := run(*configPath, log); err != nil {
		log.Error("worker exited with error", "error", err)
		os.Exit(1)
	}
}
