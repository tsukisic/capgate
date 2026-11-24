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
	"sync"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/tsukisic/gateway/internal/admission"
	"github.com/tsukisic/gateway/internal/config"
	"github.com/tsukisic/gateway/internal/ledger"
	"github.com/tsukisic/gateway/internal/metrics"
	"github.com/tsukisic/gateway/internal/outbox"
	"github.com/tsukisic/gateway/internal/pg"
	"github.com/tsukisic/gateway/internal/reconcile"
	"github.com/tsukisic/gateway/internal/rollup"
	"github.com/tsukisic/gateway/internal/settle"
	"github.com/tsukisic/gateway/internal/wallet"
	"gorm.io/gorm"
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
		kafkaCfg.UsageDLQTopic:    1,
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

func configureWorkerLedger(accounting *ledger.Ledger, admitter *admission.Admission, cfg config.Config, log *slog.Logger) {
	asyncSettlement := cfg.Settlement.EffectiveMode() == config.SettlementAsync
	usageTopic := cfg.Kafka.WithDefaults().UsageTopic
	if asyncSettlement {
		accounting.SetTransactionalSettlementHook(func(tx *gorm.DB, event ledger.SettlementEvent) (ledger.SettlementResult, error) {
			payload := outbox.UsageEvent{
				EventID:         outbox.NewEventID(),
				RequestID:       event.RequestID,
				ConsumerID:      event.ConsumerID,
				Capability:      event.Capability,
				Kind:            event.Kind,
				InputTokens:     event.InputTokens,
				CachedTokens:    event.CachedTokens,
				ReasoningTokens: event.ReasoningTokens,
				OutputTokens:    event.OutputTokens,
				UsageStatus:     event.UsageStatus,
				Cost:            event.Cost,
				FinishedAt:      event.FinishedAt.UTC(),
			}
			if err := outbox.InsertTx(tx, usageTopic, event.ConsumerID, payload); err != nil {
				return ledger.SettlementResult{}, err
			}
			return ledger.SettlementResult{}, nil
		})
	} else {
		accounting.SetTransactionalSettlementHook(func(tx *gorm.DB, event ledger.SettlementEvent) (ledger.SettlementResult, error) {
			res, err := wallet.ChargeTx(tx, event.ConsumerID, event.RequestID, event.Cost)
			if err != nil {
				return ledger.SettlementResult{}, err
			}
			return ledger.SettlementResult{
				Balance: res.Balance,
				Version: res.Version,
				Applied: res.Applied,
			}, nil
		})
	}
	if admitter != nil {
		accounting.SetPostSweepHook(func(ctx context.Context, event ledger.SettlementEvent, res ledger.SettlementResult) {
			settleCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), ledger.WriteTimeout)
			defer cancel()
			if asyncSettlement && event.Cost > 0 {
				if _, err := admitter.Finalize(settleCtx, event.ConsumerID, event.RequestID, event.Cost, 0, 0, -1, true); err != nil {
					log.Warn("worker redis post-sweep finalize failed", "request_id", event.RequestID, "consumer_id", event.ConsumerID, "error", err)
				}
				return
			}
			var bal, ver int64
			if res.Applied {
				bal, ver = res.Balance, res.Version
			}
			if err := admitter.Settle(settleCtx, event.ConsumerID, []string{event.RequestID}, bal, ver); err != nil {
				log.Warn("worker redis post-sweep settle failed", "request_id", event.RequestID, "consumer_id", event.ConsumerID, "error", err)
			}
		})
	}
}

func startHealthServer(addr string, checks []func(context.Context) error, log *slog.Logger) (*http.Server, <-chan error) {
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

	srv := &http.Server{
		Addr:              addr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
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

func run(configPath string, log *slog.Logger) error {
	cfg, err := config.Load(configPath)
	if err != nil {
		return err
	}
	kafkaCfg := cfg.Kafka.WithDefaults()
	workerCfg := cfg.Worker.WithDefaults()
	if len(kafkaCfg.Brokers) == 0 {
		return errors.New("kafka.brokers: at least one broker is required for worker")
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()

	db, err := pg.Open(cfg.Database.URL)
	if err != nil {
		return err
	}
	pool, err := db.DB()
	if err != nil {
		return err
	}
	defer func() { _ = pool.Close() }()

	readinessChecks := []func(context.Context) error{pool.PingContext}
	var rdb *redis.Client
	var admitter *admission.Admission
	if cfg.Redis.URL != "" {
		rdb, err = admission.NewRedisClient(cfg.Redis)
		if err != nil {
			return err
		}
		defer func() { _ = rdb.Close() }()
		readinessChecks = append(readinessChecks, func(c context.Context) error {
			return rdb.Ping(c).Err()
		})
		admitter = admission.New(rdb, db, cfg.Redis, metrics.New(), log)
	}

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
	configureWorkerLedger(accounting, admitter, cfg, log)

	reconciler := reconcile.New(db, rdb, admitter, reconcile.Config{}, log)

	var healthSrv *http.Server
	var healthErrCh <-chan error
	if workerCfg.HealthListen != "" {
		healthSrv, healthErrCh = startHealthServer(workerCfg.HealthListen, readinessChecks, log)
	}

	log.Info("worker starting",
		"brokers", kafkaCfg.Brokers,
		"usage_topic", kafkaCfg.UsageTopic,
		"usage_dlq_topic", kafkaCfg.UsageDLQTopic,
		"entitlement_topic", kafkaCfg.EntitlementTopic,
		"settle_group", workerCfg.SettleGroup,
		"rollup_group", workerCfg.RollupGroup,
		"reconcile_interval", workerCfg.ReconcileInterval.String(),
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
	wg.Go(func() { reconciler.Run(ctx, workerCfg.ReconcileInterval) })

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
	configPath := flag.String("config", "config.yaml", "path to config file")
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
	if err := run(*configPath, log); err != nil {
		log.Error("worker exited with error", "error", err)
		os.Exit(1)
	}
}
