package outbox

import (
	"context"
	"log/slog"
	"time"

	"github.com/tsukisic/capgate/internal/pg"
	"github.com/twmb/franz-go/pkg/kgo"
	"gorm.io/gorm"
)

const defaultCleanupInterval = time.Hour

// Producer is the minimal synchronous Kafka publish interface used by Relay.
type Producer interface {
	ProduceSync(ctx context.Context, rs ...*kgo.Record) kgo.ProduceResults
}

// RelayConfig controls polling interval, batch size, publish timeout, and retention cleanup.
type RelayConfig struct {
	Interval        time.Duration
	BatchSize       int
	ProduceTimeout  time.Duration
	Retention       time.Duration
	CleanupInterval time.Duration
}

func (c RelayConfig) withDefaults() RelayConfig {
	if c.Interval <= 0 {
		c.Interval = 100 * time.Millisecond
	}
	if c.BatchSize <= 0 {
		c.BatchSize = 200
	}
	if c.ProduceTimeout <= 0 {
		c.ProduceTimeout = 5 * time.Second
	}
	if c.Retention <= 0 {
		c.Retention = 168 * time.Hour
	}
	if c.CleanupInterval <= 0 {
		c.CleanupInterval = defaultCleanupInterval
	}
	return c
}

// Relay polls unpublished capgate.outbox rows with FOR UPDATE SKIP LOCKED, produces
// them synchronously to Kafka, and marks published_at before committing PG.
type Relay struct {
	db       *gorm.DB
	producer Producer
	cfg      RelayConfig
	log      *slog.Logger
}

func NewRelay(db *gorm.DB, producer Producer, cfg RelayConfig, log *slog.Logger) *Relay {
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	return &Relay{
		db:       db,
		producer: producer,
		cfg:      cfg.withDefaults(),
		log:      log,
	}
}

type outboxRow struct {
	ID      int64
	Topic   string
	Key     string
	Payload []byte
}

// RelayOnce claims up to BatchSize unpublished rows in one PG transaction, waits
// for synchronous broker acks, marks published_at, and commits. Any broker error
// rolls back the transaction so the rows remain eligible for retry.
func (r *Relay) RelayOnce(ctx context.Context) (int, error) {
	var published int
	err := r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		rows, err := tx.Raw(selectUnpublishedOutboxSQL, r.cfg.BatchSize).Rows()
		if err != nil {
			return err
		}
		var batch []outboxRow
		for rows.Next() {
			var row outboxRow
			if err := rows.Scan(&row.ID, &row.Topic, &row.Key, &row.Payload); err != nil {
				_ = rows.Close()
				return err
			}
			batch = append(batch, row)
		}
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			return err
		}
		if err := rows.Close(); err != nil {
			return err
		}
		if len(batch) == 0 {
			return nil
		}

		records := make([]*kgo.Record, len(batch))
		ids := make([]int64, len(batch))
		for i, row := range batch {
			ids[i] = row.ID
			records[i] = &kgo.Record{
				Topic: row.Topic,
				Key:   []byte(row.Key),
				Value: row.Payload,
			}
		}

		produceCtx, cancel := context.WithTimeout(ctx, r.cfg.ProduceTimeout)
		defer cancel()
		if err := r.producer.ProduceSync(produceCtx, records...).FirstErr(); err != nil {
			return err
		}

		if err := tx.Exec(markOutboxPublishedSQL, pg.NewInt64Array(ids)).Error; err != nil {
			return err
		}
		published = len(batch)
		return nil
	})
	if err != nil {
		return 0, err
	}
	return published, nil
}

// CleanupPublished deletes published outbox rows older than the configured retention period.
func (r *Relay) CleanupPublished(ctx context.Context) (int64, error) {
	return r.CleanupPublishedBefore(ctx, time.Now().Add(-r.cfg.Retention))
}

// CleanupPublishedBefore deletes published outbox rows with published_at < cutoff.
func (r *Relay) CleanupPublishedBefore(ctx context.Context, cutoff time.Time) (int64, error) {
	res := r.db.WithContext(ctx).Exec(cleanupPublishedOutboxSQL, cutoff)
	return res.RowsAffected, res.Error
}

// Run continuously relays unpublished outbox rows and periodically cleans up old published rows
// until ctx is canceled.
func (r *Relay) Run(ctx context.Context) {
	relayTicker := time.NewTicker(r.cfg.Interval)
	defer relayTicker.Stop()
	cleanupTicker := time.NewTicker(r.cfg.CleanupInterval)
	defer cleanupTicker.Stop()

	drain := func() {
		for ctx.Err() == nil {
			n, err := r.RelayOnce(ctx)
			if err != nil {
				if ctx.Err() == nil {
					r.log.Error("outbox relay batch failed", "error", err)
				}
				return
			}
			if n < r.cfg.BatchSize {
				return
			}
		}
	}

	drain()
	for {
		select {
		case <-ctx.Done():
			return
		case <-relayTicker.C:
			drain()
		case <-cleanupTicker.C:
			cleanCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
			deleted, err := r.CleanupPublished(cleanCtx)
			cancel()
			if err != nil && ctx.Err() == nil {
				r.log.Warn("outbox cleanup failed", "error", err)
			} else if deleted > 0 {
				r.log.Info("outbox published rows cleaned", "deleted", deleted)
			}
		}
	}
}
