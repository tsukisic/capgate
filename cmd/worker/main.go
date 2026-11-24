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
	"github.com/tsukisic/gateway/internal/metrics"
	"github.com/tsukisic/gateway/internal/outbox"
	"github.com/tsukisic/gateway/internal/pg"
	"github.com/tsukisic/gateway/internal/rollup"
	"github.com/tsukisic/gateway/internal/settle"
)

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
	var admitter *admission.Admission
	if cfg.Redis.URL != "" {
		rdb, err = admission.NewRedisClient(cfg.Redis)
		if err != nil {
			return err
		}
		defer func() { _ = rdb.Close() }()
		admitter = admission.New(rdb, db, cfg.Redis, metrics.New(), log)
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

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()

	log.Info("worker starting",
		"brokers", kafkaCfg.Brokers,
		"usage_topic", kafkaCfg.UsageTopic,
		"usage_dlq_topic", kafkaCfg.UsageDLQTopic,
		"settle_group", workerCfg.SettleGroup,
		"rollup_group", workerCfg.RollupGroup,
	)

	var wg sync.WaitGroup
	wg.Go(func() { relay.Run(ctx) })
	wg.Go(func() { settler.Run(ctx) })
	wg.Go(func() { aggregator.Run(ctx) })

	<-ctx.Done()
	log.Info("worker shutting down; finishing current batches and committing offsets")
	wg.Wait()
	log.Info("worker stopped cleanly")
	return nil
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
