// Package rollup consumes usage.v1 in an independent consumer group,
// deduplicates events via capgate.processed_events, and aggregates daily usage into capgate.usage_daily.
package rollup

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"slices"
	"time"

	"github.com/tsukisic/capgate/internal/config"
	"github.com/tsukisic/capgate/internal/kafkaconsumer"
	"github.com/tsukisic/capgate/internal/outbox"
	"github.com/tsukisic/capgate/internal/pg"
	"github.com/tsukisic/capgate/internal/pricing"
	"github.com/twmb/franz-go/pkg/kgo"
	"gorm.io/gorm"
)

// DailyUsage represents one aggregated row from capgate.usage_daily.
type DailyUsage struct {
	ConsumerID         string `json:"consumer_id"`
	Day                string `json:"day"`
	Capability         string `json:"capability"`
	Calls              int64  `json:"calls"`
	InputTokens        int64  `json:"input_tokens"`
	OutputTokens       int64  `json:"output_tokens"`
	Cost               int64  `json:"cost"`
	CachedTokens       int64  `json:"cached_tokens"`
	ReasoningTokens    int64  `json:"reasoning_tokens"`
	ReroutedCalls      int64  `json:"rerouted_calls"`
	FirstOutputMsSum   int64  `json:"first_output_ms_sum"`
	FirstOutputSamples int64  `json:"first_output_samples"`
}

// QueryDaily reads aggregated usage rows from capgate.usage_daily filtered by optional consumerID and day (YYYY-MM-DD).
func QueryDaily(ctx context.Context, db *gorm.DB, consumerID, day string) ([]DailyUsage, error) {
	query := `
SELECT consumer_id, to_char(day, 'YYYY-MM-DD') AS day, capability,
       calls, input_tokens, output_tokens, cost,
       cached_tokens, reasoning_tokens, rerouted_calls,
       first_output_ms_sum, first_output_samples
FROM capgate.usage_daily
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
		if err := rows.Scan(
			&item.ConsumerID, &item.Day, &item.Capability,
			&item.Calls, &item.InputTokens, &item.OutputTokens, &item.Cost,
			&item.CachedTokens, &item.ReasoningTokens, &item.ReroutedCalls,
			&item.FirstOutputMsSum, &item.FirstOutputSamples,
		); err != nil {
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
		c.Group = "capgate-rollup"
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

// Rollup aggregates usage.v1 into capgate.usage_daily with event_id deduplication and
// contiguous per-partition manual offset commits.
type Rollup struct {
	db       *gorm.DB
	consumer *kafkaconsumer.PartitionConsumer
	cfg      Config
	log      *slog.Logger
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
		db:  db,
		cfg: cfg,
		log: log,
	}

	consumer, err := kafkaconsumer.New(kafkaconsumer.Config{
		Name:          "rollup",
		Brokers:       cfg.Kafka.Brokers,
		ClientID:      cfg.Kafka.ClientID + "-rollup",
		Group:         cfg.Group,
		Topic:         cfg.Kafka.UsageTopic,
		BatchSize:     cfg.BatchSize,
		RetryBackoff:  cfg.RetryBackoff,
		CommitTimeout: cfg.CommitTimeout,
	}, r.ProcessPartition, log)
	if err != nil {
		return nil, err
	}
	r.consumer = consumer
	return r, nil
}

// NewProcessor constructs a Rollup without opening a Kafka consumer, suitable for
// direct ProcessPartition unit tests.
func NewProcessor(db *gorm.DB, cfg Config, log *slog.Logger) *Rollup {
	cfg = cfg.withDefaults()
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	return &Rollup{
		db:  db,
		cfg: cfg,
		log: log,
	}
}

// Close shuts down the Kafka consumer cleanly.
func (r *Rollup) Close() {
	if r.consumer != nil {
		r.consumer.Close()
	}
}

// ApplyBatch deduplicates events against capgate.processed_events for group and upserts
// only newly seen non-release usage events into capgate.usage_daily inside one PostgreSQL transaction.
func ApplyBatch(ctx context.Context, db *gorm.DB, group string, events []outbox.UsageEvent) (int, error) {
	return applyBatch(ctx, db, group, events, slog.Default())
}

func applyBatch(ctx context.Context, db *gorm.DB, group string, events []outbox.UsageEvent, log *slog.Logger) (int, error) {
	if len(events) == 0 {
		return 0, nil
	}
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}

	// Filter out reservation-release-only events and deduplicate within the batch first
	// so a release intent or duplicate event_id in the same poll cannot inflate usage.
	byEventID := make(map[string]outbox.UsageEvent, len(events))
	eventIDs := make([]string, 0, len(events))
	for _, ev := range events {
		if ev.IsNonUsage() {
			continue
		}
		if _, dup := byEventID[ev.EventID]; dup {
			continue
		}
		sanitizeOptionalAIMetrics(&ev, log)
		byEventID[ev.EventID] = ev
		eventIDs = append(eventIDs, ev.EventID)
	}
	if len(eventIDs) == 0 {
		return 0, nil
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
			calls              int64
			inputTokens        int64
			outputTokens       int64
			cost               int64
			cachedTokens       int64
			reasoningTokens    int64
			reroutedCalls      int64
			firstOutputMsSum   int64
			firstOutputSamples int64
		}
		grouped := make(map[aggKey][]outbox.UsageEvent, len(insertedIDs))
		keys := make([]aggKey, 0, len(insertedIDs))
		for _, eid := range insertedIDs {
			ev := byEventID[eid]
			k := aggKey{
				consumerID: ev.ConsumerID,
				day:        ev.FinishedAt.UTC().Format("2006-01-02"),
				capability: ev.Capability,
			}
			if _, exists := grouped[k]; !exists {
				keys = append(keys, k)
			}
			grouped[k] = append(grouped[k], ev)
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
			// Ensure the row exists before acquiring FOR UPDATE so concurrent first-insert
			// transactions serialize on the exact committed baseline rather than both seeing
			// an empty row.
			if err := tx.Exec(ensureUsageDailyRowSQL, k.consumerID, k.day, k.capability).Error; err != nil {
				return err
			}
			var base aggVal
			if err := tx.Raw(selectUsageDailyForUpdateSQL, k.consumerID, k.day, k.capability).Row().Scan(
				&base.calls,
				&base.inputTokens,
				&base.outputTokens,
				&base.cost,
				&base.cachedTokens,
				&base.reasoningTokens,
				&base.reroutedCalls,
				&base.firstOutputMsSum,
				&base.firstOutputSamples,
			); err != nil {
				return err
			}
			base.calls = max(base.calls, 0)
			base.inputTokens = max(base.inputTokens, 0)
			base.outputTokens = max(base.outputTokens, 0)
			base.cost = max(base.cost, 0)
			base.cachedTokens = max(base.cachedTokens, 0)
			base.reasoningTokens = max(base.reasoningTokens, 0)
			base.reroutedCalls = max(base.reroutedCalls, 0)
			base.firstOutputMsSum = max(base.firstOutputMsSum, 0)
			base.firstOutputSamples = max(base.firstOutputSamples, 0)

			var v aggVal
			for _, ev := range grouped[k] {
				inputTokens := max(ev.InputTokens, 0)
				outputTokens := max(ev.OutputTokens, 0)
				cost := max(ev.Cost, 0)
				if 1 > math.MaxInt64-base.calls-v.calls {
					log.Warn("rollup dropping overflowing metric",
						"event_id", ev.EventID, "field", "calls", "value", 1)
				} else {
					v.calls++
				}
				if inputTokens > math.MaxInt64-base.inputTokens-v.inputTokens {
					log.Warn("rollup dropping overflowing metric",
						"event_id", ev.EventID, "field", "input_tokens", "value", inputTokens)
				} else {
					v.inputTokens += inputTokens
				}
				if outputTokens > math.MaxInt64-base.outputTokens-v.outputTokens {
					log.Warn("rollup dropping overflowing metric",
						"event_id", ev.EventID, "field", "output_tokens", "value", outputTokens)
				} else {
					v.outputTokens += outputTokens
				}
				if cost > math.MaxInt64-base.cost-v.cost {
					log.Warn("rollup dropping overflowing metric",
						"event_id", ev.EventID, "field", "cost", "value", cost)
				} else {
					v.cost += cost
				}

				if ev.CachedTokens > math.MaxInt64-base.cachedTokens-v.cachedTokens {
					log.Warn("rollup dropping overflowing optional ai metric",
						"event_id", ev.EventID, "field", "cached_tokens", "value", ev.CachedTokens)
				} else {
					v.cachedTokens += ev.CachedTokens
				}
				if ev.ReasoningTokens > math.MaxInt64-base.reasoningTokens-v.reasoningTokens {
					log.Warn("rollup dropping overflowing optional ai metric",
						"event_id", ev.EventID, "field", "reasoning_tokens", "value", ev.ReasoningTokens)
				} else {
					v.reasoningTokens += ev.ReasoningTokens
				}
				if ev.Rerouted {
					if 1 > math.MaxInt64-base.reroutedCalls-v.reroutedCalls {
						log.Warn("rollup dropping overflowing optional ai metric",
							"event_id", ev.EventID, "field", "rerouted_calls", "value", 1)
					} else {
						v.reroutedCalls++
					}
				}
				if ev.FirstOutputMs != nil {
					if *ev.FirstOutputMs > math.MaxInt64-base.firstOutputMsSum-v.firstOutputMsSum ||
						1 > math.MaxInt64-base.firstOutputSamples-v.firstOutputSamples {
						log.Warn("rollup dropping overflowing optional ai metric",
							"event_id", ev.EventID, "field", "first_output_ms", "value", *ev.FirstOutputMs)
					} else {
						v.firstOutputMsSum += *ev.FirstOutputMs
						v.firstOutputSamples++
					}
				}
			}

			if err := tx.Exec(
				updateUsageDailySQL,
				v.calls, v.calls,
				v.inputTokens, v.inputTokens,
				v.outputTokens, v.outputTokens,
				v.cost, v.cost,
				v.cachedTokens, v.cachedTokens,
				v.reasoningTokens, v.reasoningTokens,
				v.reroutedCalls, v.reroutedCalls,
				v.firstOutputMsSum, v.firstOutputSamples, v.firstOutputMsSum,
				v.firstOutputMsSum, v.firstOutputSamples, v.firstOutputSamples,
				k.consumerID, k.day, k.capability,
			).Error; err != nil {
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
		ev, releaseOnly, badReason := parseRollupEvent(rec.Value, r.log)
		if badReason != "" {
			r.log.Warn("rollup skipping malformed usage record",
				"topic", rec.Topic, "partition", rec.Partition, "offset", rec.Offset, "reason", badReason)
			completed[i] = true
			continue
		}
		if releaseOnly {
			completed[i] = true
			continue
		}
		validEvents = append(validEvents, ev)
		validIndices = append(validIndices, i)
	}

	var batchErr error
	if len(validEvents) > 0 {
		if _, err := applyBatch(ctx, r.db, r.cfg.Group, validEvents, r.log); err != nil {
			batchErr = err
		} else {
			for _, idx := range validIndices {
				completed[idx] = true
			}
		}
	}

	prefix, next := kafkaconsumer.ContiguousCompletedPrefix(records, completed)
	if next < len(records) {
		pending = slices.Clone(records[next:])
	}
	return prefix, pending, batchErr
}

// PollOnce retries pending partitions and polls one batch from Kafka.
func (r *Rollup) PollOnce(ctx context.Context) (int, error) {
	return r.consumer.PollOnce(ctx)
}

// Run continuously polls usage.v1 until ctx is canceled.
func (r *Rollup) Run(ctx context.Context) {
	r.consumer.Run(ctx)
}

type rawRollupEvent struct {
	EventID         string          `json:"event_id"`
	EventType       string          `json:"event_type,omitempty"`
	RequestID       string          `json:"request_id"`
	ConsumerID      string          `json:"consumer_id"`
	Capability      string          `json:"capability"`
	Kind            string          `json:"kind"`
	InputTokens     int64           `json:"input_tokens"`
	CachedTokens    json.RawMessage `json:"cached_tokens"`
	ReasoningTokens json.RawMessage `json:"reasoning_tokens"`
	OutputTokens    int64           `json:"output_tokens"`
	UsageStatus     string          `json:"usage_status"`
	Cost            *int64          `json:"cost"`
	Rerouted        json.RawMessage `json:"rerouted"`
	FirstOutputMs   json.RawMessage `json:"first_output_ms"`
	FinishedAt      time.Time       `json:"finished_at"`
}

func parseRollupEvent(raw []byte, log *slog.Logger) (outbox.UsageEvent, bool, string) {
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	var rev rawRollupEvent
	if err := json.Unmarshal(raw, &rev); err != nil {
		return outbox.UsageEvent{}, false, fmt.Sprintf("invalid_json: %v", err)
	}
	ev := outbox.UsageEvent{
		EventID:      rev.EventID,
		EventType:    rev.EventType,
		RequestID:    rev.RequestID,
		ConsumerID:   rev.ConsumerID,
		Capability:   rev.Capability,
		Kind:         rev.Kind,
		InputTokens:  rev.InputTokens,
		OutputTokens: rev.OutputTokens,
		UsageStatus:  rev.UsageStatus,
		FinishedAt:   rev.FinishedAt,
	}
	if rev.Cost != nil {
		ev.Cost = *rev.Cost
	}
	if ev.IsNonUsage() {
		return ev, true, ""
	}
	if ev.EventType != "" && ev.EventType != outbox.UsageEventTypeUsage {
		return outbox.UsageEvent{}, false, fmt.Sprintf("invalid_event_type: %s", ev.EventType)
	}
	if ev.EventID == "" || ev.ConsumerID == "" || ev.Capability == "" || ev.FinishedAt.IsZero() || rev.Cost == nil {
		return outbox.UsageEvent{}, false, "missing_required_field"
	}
	if ev.Cost < 0 || ev.Cost > pricing.MaxSafeAmount || ev.InputTokens < 0 || ev.OutputTokens < 0 {
		return outbox.UsageEvent{}, false, "invalid_numeric_field"
	}
	ev.CachedTokens = parseOptionalNonNegInt64(rev.CachedTokens, "cached_tokens", ev.EventID, log)
	ev.ReasoningTokens = parseOptionalNonNegInt64(rev.ReasoningTokens, "reasoning_tokens", ev.EventID, log)
	ev.Rerouted = parseOptionalBool(rev.Rerouted, "rerouted", ev.EventID, log)
	ev.FirstOutputMs = parseOptionalNonNegInt64Ptr(rev.FirstOutputMs, "first_output_ms", ev.EventID, log)
	return ev, false, ""
}

func sanitizeOptionalAIMetrics(ev *outbox.UsageEvent, log *slog.Logger) {
	if ev.CachedTokens < 0 {
		log.Warn("rollup clamping invalid optional ai metric",
			"event_id", ev.EventID, "field", "cached_tokens", "value", ev.CachedTokens)
		ev.CachedTokens = 0
	}
	if ev.ReasoningTokens < 0 {
		log.Warn("rollup clamping invalid optional ai metric",
			"event_id", ev.EventID, "field", "reasoning_tokens", "value", ev.ReasoningTokens)
		ev.ReasoningTokens = 0
	}
	if ev.FirstOutputMs != nil && *ev.FirstOutputMs < 0 {
		log.Warn("rollup ignoring invalid optional ai metric",
			"event_id", ev.EventID, "field", "first_output_ms", "value", *ev.FirstOutputMs)
		ev.FirstOutputMs = nil
	}
}

func isNullOrEmptyJSON(raw json.RawMessage) bool {
	trimmed := bytes.TrimSpace(raw)
	return len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null"))
}

func parseOptionalNonNegInt64(raw json.RawMessage, field, eventID string, log *slog.Logger) int64 {
	if isNullOrEmptyJSON(raw) {
		return 0
	}
	var val int64
	if err := json.Unmarshal(raw, &val); err != nil {
		log.Warn("rollup clamping invalid optional ai metric",
			"event_id", eventID, "field", field, "raw", string(bytes.TrimSpace(raw)), "error", err)
		return 0
	}
	if val < 0 {
		log.Warn("rollup clamping invalid optional ai metric",
			"event_id", eventID, "field", field, "value", val)
		return 0
	}
	return val
}

func parseOptionalNonNegInt64Ptr(raw json.RawMessage, field, eventID string, log *slog.Logger) *int64 {
	if isNullOrEmptyJSON(raw) {
		return nil
	}
	var val int64
	if err := json.Unmarshal(raw, &val); err != nil {
		log.Warn("rollup ignoring invalid optional ai metric",
			"event_id", eventID, "field", field, "raw", string(bytes.TrimSpace(raw)), "error", err)
		return nil
	}
	if val < 0 {
		log.Warn("rollup ignoring invalid optional ai metric",
			"event_id", eventID, "field", field, "value", val)
		return nil
	}
	return &val
}

func parseOptionalBool(raw json.RawMessage, field, eventID string, log *slog.Logger) bool {
	if isNullOrEmptyJSON(raw) {
		return false
	}
	var val bool
	if err := json.Unmarshal(raw, &val); err != nil {
		log.Warn("rollup ignoring invalid optional ai metric",
			"event_id", eventID, "field", field, "raw", string(bytes.TrimSpace(raw)), "error", err)
		return false
	}
	return val
}
