// Package rollup consumes usage.v1 in an independent consumer group,
// deduplicates events via gw.processed_events, and aggregates daily usage into gw.usage_daily.
package rollup

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/tsukisic/gateway/internal/config"
	"github.com/tsukisic/gateway/internal/outbox"
	"github.com/tsukisic/gateway/internal/pg"
	"github.com/tsukisic/gateway/internal/pricing"
	"github.com/tsukisic/gateway/internal/settle"
	"github.com/twmb/franz-go/pkg/kgo"
	"gorm.io/gorm"
)

// DailyUsage represents one aggregated row from gw.usage_daily.
type DailyUsage struct {
	ConsumerID   string `json:"consumer_id"`
	Day          string `json:"day"`
	Capability   string `json:"capability"`
	Calls        int64  `json:"calls"`
	InputTokens  int64  `json:"input_tokens"`
	OutputTokens int64  `json:"output_tokens"`
	Cost         int64  `json:"cost"`
}

// QueryDaily reads aggregated usage rows from gw.usage_daily filtered by optional consumerID and day (YYYY-MM-DD).
func QueryDaily(ctx context.Context, db *gorm.DB, consumerID, day string) ([]DailyUsage, error) {
	query := `
SELECT consumer_id, to_char(day, 'YYYY-MM-DD') AS day, capability, calls, input_tokens, output_tokens, cost
FROM gw.usage_daily
WHERE 1=1`
	var args []any
	if consumerID != "" {
		query += ` AND consumer_id = ?`
		args = append(args, consumerID)
	}
	if day != "" {
		query += ` AND day = ?::date`
		args = append(args, day)
	}
	query += ` ORDER BY day DESC, consumer_id ASC, capability ASC`

	rows, err := db.WithContext(ctx).Raw(query, args...).Rows()
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()

	items := make([]DailyUsage, 0)
	for rows.Next() {
		var item DailyUsage
		if err := rows.Scan(&item.ConsumerID, &item.Day, &item.Capability, &item.Calls, &item.InputTokens, &item.OutputTokens, &item.Cost); err != nil {
			return nil, err
		}
		items = append(items, item)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return items, nil
}

// Config configures the Rollup consumer.
type Config struct {
	Kafka         config.KafkaConfig
	Group         string
	BatchSize     int
	RetryBackoff  time.Duration
	CommitTimeout time.Duration
}

func (c Config) withDefaults() Config {
	c.Kafka = c.Kafka.WithDefaults()
	if c.Group == "" {
		c.Group = "gw-rollup"
	}
	if c.BatchSize <= 0 {
		c.BatchSize = 200
	}
	if c.RetryBackoff <= 0 {
		c.RetryBackoff = 200 * time.Millisecond
	}
	if c.CommitTimeout <= 0 {
		c.CommitTimeout = 5 * time.Second
	}
	return c
}

type topicPartition struct {
	topic     string
	partition int32
}

// Rollup aggregates usage.v1 into gw.usage_daily with event_id deduplication and
// contiguous per-partition manual offset commits.
type Rollup struct {
	db       *gorm.DB
	consumer *kgo.Client
	cfg      Config
	log      *slog.Logger

	mu      sync.Mutex
	pending map[topicPartition][]*kgo.Record
}

// New creates a Rollup worker backed by a real Kafka consumer.
func New(db *gorm.DB, cfg Config, log *slog.Logger) (*Rollup, error) {
	cfg = cfg.withDefaults()
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	if len(cfg.Kafka.Brokers) == 0 {
		return nil, errors.New("kafka.brokers: at least one broker is required")
	}

	r := &Rollup{
		db:      db,
		cfg:     cfg,
		log:     log,
		pending: make(map[topicPartition][]*kgo.Record),
	}

	consumer, err := kgo.NewClient(
		kgo.SeedBrokers(cfg.Kafka.Brokers...),
		kgo.ClientID(cfg.Kafka.ClientID+"-rollup"),
		kgo.ConsumerGroup(cfg.Group),
		kgo.ConsumeTopics(cfg.Kafka.UsageTopic),
		kgo.DisableAutoCommit(),
		kgo.OnPartitionsRevoked(r.onPartitionsRevoked),
		kgo.OnPartitionsLost(r.onPartitionsLost),
	)
	if err != nil {
		return nil, err
	}
	r.consumer = consumer
	return r, nil
}

// Close shuts down the Kafka consumer cleanly.
func (r *Rollup) Close() {
	if r.consumer != nil {
		r.consumer.Close()
	}
}

func (r *Rollup) onPartitionsRevoked(ctx context.Context, cl *kgo.Client, revoked map[string][]int32) {
	r.dropPending(revoked)
	if err := cl.CommitMarkedOffsets(ctx); err != nil {
		r.log.Warn("rollup commit marked offsets on revoke failed", "error", err)
	}
}

func (r *Rollup) onPartitionsLost(_ context.Context, _ *kgo.Client, lost map[string][]int32) {
	r.dropPending(lost)
}

func (r *Rollup) dropPending(partitions map[string][]int32) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for topic, parts := range partitions {
		for _, p := range parts {
			delete(r.pending, topicPartition{topic: topic, partition: p})
		}
	}
}

// ApplyBatch deduplicates events against gw.processed_events for group and upserts
// only newly seen events into gw.usage_daily inside one PostgreSQL transaction.
func ApplyBatch(ctx context.Context, db *gorm.DB, group string, events []outbox.UsageEvent) (int, error) {
	if len(events) == 0 {
		return 0, nil
	}

	// Deduplicate within the batch first so a duplicate event_id in the same poll
	// cannot be aggregated twice.
	byEventID := make(map[string]outbox.UsageEvent, len(events))
	eventIDs := make([]string, 0, len(events))
	for _, ev := range events {
		if _, dup := byEventID[ev.EventID]; dup {
			continue
		}
		byEventID[ev.EventID] = ev
		eventIDs = append(eventIDs, ev.EventID)
	}

	var applied int
	err := db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var insertedIDs []string
		if err := tx.Raw(insertProcessedEventsSQL, group, pg.NewTextArray(eventIDs)).Scan(&insertedIDs).Error; err != nil {
			return err
		}
		if len(insertedIDs) == 0 {
			return nil
		}

		type aggKey struct {
			consumerID string
			day        string
			capability string
		}
		type aggVal struct {
			calls        int64
			inputTokens  int64
			outputTokens int64
			cost         int64
		}
		buckets := make(map[aggKey]aggVal, len(insertedIDs))
		keys := make([]aggKey, 0, len(insertedIDs))
		for _, eid := range insertedIDs {
			ev := byEventID[eid]
			k := aggKey{
				consumerID: ev.ConsumerID,
				day:        ev.FinishedAt.UTC().Format("2006-01-02"),
				capability: ev.Capability,
			}
			v, exists := buckets[k]
			if !exists {
				keys = append(keys, k)
			}
			v.calls++
			v.inputTokens += ev.InputTokens
			v.outputTokens += ev.OutputTokens
			v.cost += ev.Cost
			buckets[k] = v
		}

		// Deterministic lock order prevents deadlocks across concurrent rollup workers.
		slices.SortFunc(keys, func(a, b aggKey) int {
			if c := cmp.Compare(a.consumerID, b.consumerID); c != 0 {
				return c
			}
			if c := cmp.Compare(a.day, b.day); c != 0 {
				return c
			}
			return cmp.Compare(a.capability, b.capability)
		})

		for _, k := range keys {
			v := buckets[k]
			if err := tx.Exec(upsertUsageDailySQL, k.consumerID, k.day, k.capability, v.calls, v.inputTokens, v.outputTokens, v.cost).Error; err != nil {
				return err
			}
		}
		applied = len(insertedIDs)
		return nil
	})
	if err != nil {
		return 0, err
	}
	return applied, nil
}

// ProcessPartition validates and aggregates a partition's records, skipping
// deterministic malformed records to avoid head-of-line blocking.
func (r *Rollup) ProcessPartition(ctx context.Context, records []*kgo.Record) (prefix *kgo.Record, pending []*kgo.Record, err error) {
	if len(records) == 0 {
		return nil, nil, nil
	}
	completed := make([]bool, len(records))
	validEvents := make([]outbox.UsageEvent, 0, len(records))
	validIndices := make([]int, 0, len(records))

	for i, rec := range records {
		ev, badReason := parseRollupEvent(rec.Value)
		if badReason != "" {
			r.log.Warn("rollup skipping malformed usage record",
				"topic", rec.Topic, "partition", rec.Partition, "offset", rec.Offset, "reason", badReason)
			completed[i] = true
			continue
		}
		validEvents = append(validEvents, ev)
		validIndices = append(validIndices, i)
	}

	var batchErr error
	if len(validEvents) > 0 {
		if _, err := ApplyBatch(ctx, r.db, r.cfg.Group, validEvents); err != nil {
			batchErr = err
		} else {
			for _, idx := range validIndices {
				completed[idx] = true
			}
		}
	}

	prefix, next := settle.ContiguousCompletedPrefix(records, completed)
	if next < len(records) {
		pending = slices.Clone(records[next:])
	}
	return prefix, pending, batchErr
}

func (r *Rollup) hasPending() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.pending) > 0
}

// PollOnce retries pending partitions and polls one batch from Kafka.
func (r *Rollup) PollOnce(ctx context.Context) (int, error) {
	var errs []error
	processed := 0
	if n, retryErr := r.retryPending(ctx); retryErr != nil {
		errs = append(errs, retryErr)
		processed += n
	} else {
		processed += n
	}

	// Bound PollRecords when any partition is paused awaiting retry so a topic
	// where all assigned partitions are paused cannot block retryPending forever.
	pollCtx := ctx
	if r.hasPending() {
		var pollCancel context.CancelFunc
		pollCtx, pollCancel = context.WithTimeout(ctx, r.cfg.RetryBackoff)
		defer pollCancel()
	}

	fetches := r.consumer.PollRecords(pollCtx, r.cfg.BatchSize)
	if fetches.IsClientClosed() {
		return processed, errors.Join(errs...)
	}
	fetches.EachError(func(topic string, partition int32, fetchErr error) {
		if !errors.Is(fetchErr, context.Canceled) && !errors.Is(fetchErr, context.DeadlineExceeded) {
			errs = append(errs, fmt.Errorf("fetch %s[%d]: %w", topic, partition, fetchErr))
		}
	})

	fetches.EachPartition(func(p kgo.FetchTopicPartition) {
		if len(p.Records) == 0 {
			return
		}
		tp := topicPartition{topic: p.Topic, partition: p.Partition}
		batchCtx, batchCancel := context.WithTimeout(context.WithoutCancel(ctx), 3*r.cfg.CommitTimeout)
		prefix, pending, pErr := r.ProcessPartition(batchCtx, p.Records)
		batchCancel()
		if prefix != nil {
			commitCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), r.cfg.CommitTimeout)
			if cErr := r.consumer.CommitRecords(commitCtx, prefix); cErr != nil {
				errs = append(errs, fmt.Errorf("commit %s[%d]@%d: %w", p.Topic, p.Partition, prefix.Offset+1, cErr))
			} else {
				processed++
			}
			cancel()
		}
		if len(pending) > 0 {
			r.mu.Lock()
			r.pending[tp] = pending
			r.mu.Unlock()
			r.consumer.PauseFetchPartitions(map[string][]int32{p.Topic: {p.Partition}})
		}
		if pErr != nil {
			errs = append(errs, pErr)
		}
	})
	return processed, errors.Join(errs...)
}

func (r *Rollup) retryPending(ctx context.Context) (int, error) {
	r.mu.Lock()
	if len(r.pending) == 0 {
		r.mu.Unlock()
		return 0, nil
	}
	snapshot := make(map[topicPartition][]*kgo.Record, len(r.pending))
	maps.Copy(snapshot, r.pending)
	r.mu.Unlock()

	var errs []error
	processed := 0
	for tp, recs := range snapshot {
		prefix, remaining, pErr := r.ProcessPartition(ctx, recs)
		if prefix != nil {
			commitCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), r.cfg.CommitTimeout)
			if cErr := r.consumer.CommitRecords(commitCtx, prefix); cErr != nil {
				errs = append(errs, fmt.Errorf("commit retry %s[%d]@%d: %w", tp.topic, tp.partition, prefix.Offset+1, cErr))
			} else {
				processed++
			}
			cancel()
		}
		if len(remaining) == 0 {
			r.mu.Lock()
			delete(r.pending, tp)
			r.mu.Unlock()
			r.consumer.ResumeFetchPartitions(map[string][]int32{tp.topic: {tp.partition}})
		} else {
			r.mu.Lock()
			r.pending[tp] = remaining
			r.mu.Unlock()
		}
		if pErr != nil {
			errs = append(errs, pErr)
		}
	}
	return processed, errors.Join(errs...)
}

// Run continuously polls usage.v1 until ctx is canceled.
func (r *Rollup) Run(ctx context.Context) {
	for ctx.Err() == nil {
		_, err := r.PollOnce(ctx)
		if err != nil && ctx.Err() == nil {
			r.log.Error("rollup batch failed; will retry", "error", err)
			timer := time.NewTimer(r.cfg.RetryBackoff)
			select {
			case <-ctx.Done():
				timer.Stop()
				return
			case <-timer.C:
			}
		}
	}
}

func parseRollupEvent(raw []byte) (outbox.UsageEvent, string) {
	var ev outbox.UsageEvent
	if err := json.Unmarshal(raw, &ev); err != nil {
		return outbox.UsageEvent{}, fmt.Sprintf("invalid_json: %v", err)
	}
	if ev.EventID == "" || ev.ConsumerID == "" || ev.Capability == "" || ev.FinishedAt.IsZero() {
		return outbox.UsageEvent{}, "missing_required_field"
	}
	if ev.Cost < 0 || ev.Cost > pricing.MaxSafeAmount || ev.InputTokens < 0 || ev.OutputTokens < 0 {
		return outbox.UsageEvent{}, "invalid_numeric_field"
	}
	return ev, ""
}
