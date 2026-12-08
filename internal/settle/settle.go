// Package settle implements partition-serial batch CTE wallet settlement,
// unidirectional Redis settlement repair, contiguous per-partition offset
// commits, and structured poison-message skipping for unrecoverable payloads.
package settle

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/tsukisic/capgate/internal/admission"
	"github.com/tsukisic/capgate/internal/config"
	"github.com/tsukisic/capgate/internal/kafkaconsumer"
	"github.com/tsukisic/capgate/internal/metrics"
	"github.com/tsukisic/capgate/internal/outbox"
	"github.com/tsukisic/capgate/internal/pg"
	"github.com/tsukisic/capgate/internal/pricing"
	"github.com/twmb/franz-go/pkg/kgo"
	"gorm.io/gorm"
)

const (
	PoisonInvalidJSON          = "invalid_json"
	PoisonMissingRequiredField = "missing_required_field"
	PoisonInvalidCost          = "invalid_cost"
)

var (
	// ErrWalletMismatch indicates the batch CTE inserted entries for at least one
	// consumer whose wallet row was missing, rolling back the whole transaction.
	ErrWalletMismatch = errors.New("settle: wallet update count or total mismatch")
)

// BatchResult reports the invariant counts returned by ApplyBatchCTE.
type BatchResult struct {
	InsertedEntries int64
	ExpectedWallets int64
	UpdatedWallets  int64
	ExpectedTotal   int64
	AppliedTotal    int64
}

// Hooks exposes deterministic chaos/test injection points without polluting business paths.
type Hooks struct {
	// AfterPGCommitBeforeRedis runs after ApplyBatchCTE commits in PG and before
	// settle.lua repairs Redis. Returning an error simulates a crash/transient failure
	// at Breakpoint #2 and prevents offset commit.
	AfterPGCommitBeforeRedis func(ctx context.Context, events []outbox.UsageEvent) error

	// BeforeRedisSettleConsumer runs before settle.lua for each consumer in a batch,
	// enabling deterministic transient failure injection on a single consumer.
	BeforeRedisSettleConsumer func(ctx context.Context, consumerID string, requestIDs []string) error
}

// Config configures the Settler consumer.
type Config struct {
	Kafka         config.KafkaConfig
	Group         string
	BatchSize     int
	RetryBackoff  time.Duration
	CommitTimeout time.Duration
	Metrics       *metrics.Metrics
	Hooks         Hooks
}

func (c Config) withDefaults() Config {
	c.Kafka = c.Kafka.WithDefaults()
	if c.Group == "" {
		c.Group = "capgate-settler"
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

// Settler consumes usage.v1 per-partition serially, applies batch CTE wallet debits,
// repairs Redis via settle.lua (including zero-cost/release intents), skips only
// unrecoverable payload-format poison messages with structured ERROR logs + metrics,
// and commits only the contiguous completed offset prefix per partition.
type Settler struct {
	db       *gorm.DB
	admitter *admission.Admission
	consumer *kafkaconsumer.PartitionConsumer
	metrics  *metrics.Metrics
	cfg      Config
	log      *slog.Logger
}

// New creates a Settler backed by a real Kafka consumer client.
func New(db *gorm.DB, admitter *admission.Admission, cfg Config, log *slog.Logger) (*Settler, error) {
	cfg = cfg.withDefaults()
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	if len(cfg.Kafka.Brokers) == 0 {
		return nil, errors.New("kafka.brokers: at least one broker is required")
	}

	s := &Settler{
		db:       db,
		admitter: admitter,
		metrics:  cfg.Metrics,
		cfg:      cfg,
		log:      log,
	}

	consumer, err := kafkaconsumer.New(kafkaconsumer.Config{
		Name:          "settler",
		Brokers:       cfg.Kafka.Brokers,
		ClientID:      cfg.Kafka.ClientID + "-settler",
		Group:         cfg.Group,
		Topic:         cfg.Kafka.UsageTopic,
		BatchSize:     cfg.BatchSize,
		RetryBackoff:  cfg.RetryBackoff,
		CommitTimeout: cfg.CommitTimeout,
	}, s.ProcessPartition, log)
	if err != nil {
		return nil, err
	}
	s.consumer = consumer
	return s, nil
}

// NewProcessor constructs a Settler without opening a Kafka consumer, suitable for
// direct ProcessPartition unit tests.
func NewProcessor(db *gorm.DB, admitter *admission.Admission, cfg Config, log *slog.Logger) *Settler {
	cfg = cfg.withDefaults()
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	return &Settler{
		db:       db,
		admitter: admitter,
		metrics:  cfg.Metrics,
		cfg:      cfg,
		log:      log,
	}
}

// Close releases underlying Kafka clients cleanly.
func (s *Settler) Close() {
	if s.consumer != nil {
		s.consumer.Close()
	}
}

// ApplyBatchCTE inserts charge wallet_entries deduplicated by request_id, aggregates
// new debits per consumer, updates capgate.wallets once per consumer, and verifies
// updated_wallets == expected_wallets and applied_total == expected_total.
// Any mismatch or error rolls back the entire transaction.
func ApplyBatchCTE(ctx context.Context, db *gorm.DB, events []outbox.UsageEvent) (BatchResult, error) {
	chargeEvents := make([]outbox.UsageEvent, 0, len(events))
	for _, ev := range events {
		if !ev.IsRelease() && ev.Cost > 0 {
			chargeEvents = append(chargeEvents, ev)
		}
	}
	if len(chargeEvents) == 0 {
		return BatchResult{}, nil
	}

	consumerIDs := make([]string, len(chargeEvents))
	costs := make([]int64, len(chargeEvents))
	requestIDs := make([]string, len(chargeEvents))
	for i, ev := range chargeEvents {
		consumerIDs[i] = ev.ConsumerID
		costs[i] = ev.Cost
		requestIDs[i] = ev.RequestID
	}

	var result BatchResult
	err := db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := tx.Raw(
			batchSettleCTESQL,
			pg.NewTextArray(consumerIDs),
			pg.NewInt64Array(costs),
			pg.NewTextArray(requestIDs),
		).Row().Scan(
			&result.InsertedEntries,
			&result.ExpectedWallets,
			&result.UpdatedWallets,
			&result.ExpectedTotal,
			&result.AppliedTotal,
		); err != nil {
			return err
		}
		if result.UpdatedWallets != result.ExpectedWallets || result.AppliedTotal != result.ExpectedTotal {
			return fmt.Errorf("%w: updated_wallets=%d expected_wallets=%d applied_total=%d expected_total=%d",
				ErrWalletMismatch, result.UpdatedWallets, result.ExpectedWallets, result.AppliedTotal, result.ExpectedTotal)
		}
		return nil
	})
	if err != nil {
		return BatchResult{}, err
	}
	return result, nil
}

type parsedCandidate struct {
	idx   int
	rec   *kgo.Record
	event outbox.UsageEvent
}

// ProcessPartition processes a single partition's records (in ascending offset order),
// returning the contiguous completed prefix record, any remaining uncommitted records
// starting from the first failed record, and the joined retryable error (if any).
func (s *Settler) ProcessPartition(ctx context.Context, records []*kgo.Record) (prefix *kgo.Record, pending []*kgo.Record, err error) {
	if len(records) == 0 {
		return nil, nil, nil
	}

	completed := make([]bool, len(records))
	var chargeCandidates []parsedCandidate
	var zeroCandidates []parsedCandidate
	var walletSyncCandidates []parsedCandidate

	for i, rec := range records {
		ev, poisonReason, detail := parseAndValidateUsage(rec.Value)
		if poisonReason != "" {
			s.log.Error("settle skipping poison usage message",
				"reason", poisonReason,
				"detail", detail,
				"topic", rec.Topic,
				"partition", rec.Partition,
				"offset", rec.Offset,
				"message_key", string(rec.Key),
				"event_id", ev.EventID,
				"request_id", ev.RequestID,
				"consumer_id", ev.ConsumerID,
			)
			s.metrics.IncSettlePoisonMessage(poisonReason)
			completed[i] = true
			continue
		}
		if ev.IsWalletSync() {
			walletSyncCandidates = append(walletSyncCandidates, parsedCandidate{idx: i, rec: rec, event: ev})
			continue
		}
		if ev.IsRelease() || ev.Cost == 0 {
			zeroCandidates = append(zeroCandidates, parsedCandidate{idx: i, rec: rec, event: ev})
			continue
		}
		chargeCandidates = append(chargeCandidates, parsedCandidate{idx: i, rec: rec, event: ev})
	}

	var retryErrs []error

	if len(chargeCandidates) > 0 {
		chargeEvents := make([]outbox.UsageEvent, len(chargeCandidates))
		for i, c := range chargeCandidates {
			chargeEvents[i] = c.event
		}
		if _, cteErr := ApplyBatchCTE(ctx, s.db, chargeEvents); cteErr != nil {
			if isMissingWalletOrFKError(cteErr) {
				s.log.Error("settle blocked on missing wallet or consumer; retaining uncommitted prefix for retry",
					"count", len(chargeCandidates),
					"first_offset", chargeCandidates[0].rec.Offset,
					"error", cteErr,
				)
			}
			retryErrs = append(retryErrs, cteErr)
		} else if err := s.repairRedisAfterCommit(ctx, chargeCandidates, completed); err != nil {
			retryErrs = append(retryErrs, err)
		}
	}

	if len(zeroCandidates) > 0 {
		if err := s.repairRedisZeroCost(ctx, zeroCandidates, completed); err != nil {
			retryErrs = append(retryErrs, err)
		}
	}

	if len(walletSyncCandidates) > 0 {
		if err := s.repairRedisWalletSync(ctx, walletSyncCandidates, completed); err != nil {
			retryErrs = append(retryErrs, err)
		}
	}

	prefix, next := kafkaconsumer.ContiguousCompletedPrefix(records, completed)
	if next < len(records) {
		pending = slices.Clone(records[next:])
	}
	return prefix, pending, errors.Join(retryErrs...)
}

type consumerBatch struct {
	consumerID string
	rids       []string
	ridSeen    map[string]struct{}
	indices    []int
}

func groupCandidatesByConsumer(candidates []parsedCandidate) (map[string]*consumerBatch, []string) {
	byConsumer := make(map[string]*consumerBatch)
	order := make([]string, 0)
	for _, c := range candidates {
		cb, ok := byConsumer[c.event.ConsumerID]
		if !ok {
			cb = &consumerBatch{
				consumerID: c.event.ConsumerID,
				ridSeen:    make(map[string]struct{}),
			}
			byConsumer[c.event.ConsumerID] = cb
			order = append(order, c.event.ConsumerID)
		}
		cb.indices = append(cb.indices, c.idx)
		if _, dup := cb.ridSeen[c.event.RequestID]; !dup {
			cb.ridSeen[c.event.RequestID] = struct{}{}
			cb.rids = append(cb.rids, c.event.RequestID)
		}
	}
	return byConsumer, order
}

func (s *Settler) repairRedisAfterCommit(ctx context.Context, valid []parsedCandidate, completed []bool) error {
	validEvents := make([]outbox.UsageEvent, len(valid))
	for i, c := range valid {
		validEvents[i] = c.event
	}
	if s.cfg.Hooks.AfterPGCommitBeforeRedis != nil {
		if err := s.cfg.Hooks.AfterPGCommitBeforeRedis(ctx, validEvents); err != nil {
			return err
		}
	}
	if s.admitter == nil {
		for _, c := range valid {
			completed[c.idx] = true
		}
		return nil
	}

	byConsumer, consumerOrder := groupCandidatesByConsumer(valid)

	type snap struct {
		balance int64
		version int64
	}
	snaps := make(map[string]snap, len(consumerOrder))
	rows, err := s.db.WithContext(ctx).Raw(selectWalletSnapshotsSQL, pg.NewTextArray(consumerOrder)).Rows()
	if err != nil {
		return err
	}
	for rows.Next() {
		var cid string
		var bal, ver int64
		if err := rows.Scan(&cid, &bal, &ver); err != nil {
			_ = rows.Close()
			return err
		}
		snaps[cid] = snap{balance: bal, version: ver}
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return err
	}
	if err := rows.Close(); err != nil {
		return err
	}

	var errs []error
	for _, cid := range consumerOrder {
		cb := byConsumer[cid]
		ws, ok := snaps[cid]
		if !ok {
			errs = append(errs, fmt.Errorf("settle: wallet snapshot missing after commit for %s", cid))
			continue
		}
		if s.cfg.Hooks.BeforeRedisSettleConsumer != nil {
			if err := s.cfg.Hooks.BeforeRedisSettleConsumer(ctx, cid, cb.rids); err != nil {
				errs = append(errs, err)
				continue
			}
		}
		if err := s.admitter.Settle(ctx, cid, cb.rids, ws.balance, ws.version); err != nil {
			errs = append(errs, err)
			continue
		}
		for _, idx := range cb.indices {
			completed[idx] = true
		}
	}
	return errors.Join(errs...)
}

func (s *Settler) repairRedisZeroCost(ctx context.Context, candidates []parsedCandidate, completed []bool) error {
	if s.admitter == nil {
		for _, c := range candidates {
			completed[c.idx] = true
		}
		return nil
	}

	byConsumer, consumerOrder := groupCandidatesByConsumer(candidates)
	var errs []error
	for _, cid := range consumerOrder {
		cb := byConsumer[cid]
		if s.cfg.Hooks.BeforeRedisSettleConsumer != nil {
			if err := s.cfg.Hooks.BeforeRedisSettleConsumer(ctx, cid, cb.rids); err != nil {
				errs = append(errs, err)
				continue
			}
		}
		if err := s.admitter.Settle(ctx, cid, cb.rids, 0, 0); err != nil {
			errs = append(errs, err)
			continue
		}
		for _, idx := range cb.indices {
			completed[idx] = true
		}
	}
	return errors.Join(errs...)
}

func (s *Settler) repairRedisWalletSync(ctx context.Context, candidates []parsedCandidate, completed []bool) error {
	if s.admitter == nil {
		for _, c := range candidates {
			completed[c.idx] = true
		}
		return nil
	}

	byConsumer, consumerOrder := groupCandidatesByConsumer(candidates)

	type snap struct {
		balance int64
		version int64
	}
	snaps := make(map[string]snap, len(consumerOrder))
	rows, err := s.db.WithContext(ctx).Raw(selectWalletSnapshotsSQL, pg.NewTextArray(consumerOrder)).Rows()
	if err != nil {
		return err
	}
	for rows.Next() {
		var cid string
		var bal, ver int64
		if err := rows.Scan(&cid, &bal, &ver); err != nil {
			_ = rows.Close()
			return err
		}
		snaps[cid] = snap{balance: bal, version: ver}
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return err
	}
	if err := rows.Close(); err != nil {
		return err
	}

	var errs []error
	for _, cid := range consumerOrder {
		cb := byConsumer[cid]
		ws, ok := snaps[cid]
		if !ok {
			errs = append(errs, fmt.Errorf("settle: wallet snapshot missing for wallet_sync %s", cid))
			continue
		}
		if s.cfg.Hooks.BeforeRedisSettleConsumer != nil {
			if err := s.cfg.Hooks.BeforeRedisSettleConsumer(ctx, cid, nil); err != nil {
				errs = append(errs, err)
				continue
			}
		}
		if err := s.admitter.RefreshBalance(ctx, cid, ws.balance, ws.version); err != nil {
			errs = append(errs, err)
			continue
		}
		for _, idx := range cb.indices {
			completed[idx] = true
		}
	}
	return errors.Join(errs...)
}

// PollOnce retries any pending partitions and polls one batch of records from Kafka,
// committing only the contiguous completed prefix for each partition.
func (s *Settler) PollOnce(ctx context.Context) (processed int, err error) {
	return s.consumer.PollOnce(ctx)
}

// Run loops PollOnce until ctx is canceled, backing off on transient errors.
func (s *Settler) Run(ctx context.Context) {
	s.consumer.Run(ctx)
}

// rawUsageEvent decodes the core UsageEvent fields that rollup also validates strictly,
// intentionally omitting the optional AI observability fields (cached_tokens,
// reasoning_tokens, rerouted, first_output_ms) that rollup parses defensively via
// json.RawMessage so malformed optional AI fields never cause settler/rollup divergence.
type rawUsageEvent struct {
	EventID      string    `json:"event_id"`
	EventType    string    `json:"event_type,omitempty"`
	RequestID    string    `json:"request_id"`
	ConsumerID   string    `json:"consumer_id"`
	Capability   string    `json:"capability"`
	Kind         string    `json:"kind"`
	InputTokens  int64     `json:"input_tokens"`
	OutputTokens int64     `json:"output_tokens"`
	UsageStatus  string    `json:"usage_status"`
	Cost         *int64    `json:"cost"`
	FinishedAt   time.Time `json:"finished_at"`
}

func parseAndValidateUsage(raw []byte) (outbox.UsageEvent, string, string) {
	var rev rawUsageEvent
	if err := json.Unmarshal(raw, &rev); err != nil {
		var partial struct {
			EventID    string `json:"event_id"`
			RequestID  string `json:"request_id"`
			ConsumerID string `json:"consumer_id"`
		}
		_ = json.Unmarshal(raw, &partial)
		return outbox.UsageEvent{
			EventID:    partial.EventID,
			RequestID:  partial.RequestID,
			ConsumerID: partial.ConsumerID,
		}, PoisonInvalidJSON, err.Error()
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
	switch ev.EventType {
	case "", outbox.UsageEventTypeUsage, outbox.UsageEventTypeRelease, outbox.UsageEventTypeWalletSync:
	default:
		return ev, PoisonInvalidJSON, fmt.Sprintf("unknown event_type %q", ev.EventType)
	}
	if ev.EventID == "" {
		return ev, PoisonMissingRequiredField, "event_id"
	}
	if ev.ConsumerID == "" {
		return ev, PoisonMissingRequiredField, "consumer_id"
	}
	if !ev.IsWalletSync() && ev.RequestID == "" {
		return ev, PoisonMissingRequiredField, "request_id"
	}
	if !ev.IsNonUsage() && rev.Cost == nil {
		return ev, PoisonMissingRequiredField, "cost"
	}
	if ev.Cost < 0 || ev.Cost > pricing.MaxSafeAmount {
		return ev, PoisonInvalidCost, fmt.Sprintf("cost=%d", ev.Cost)
	}
	if ev.IsNonUsage() && ev.Cost != 0 {
		return ev, PoisonInvalidCost, fmt.Sprintf("non-usage event cost=%d", ev.Cost)
	}
	return ev, "", ""
}

func isMissingWalletOrFKError(err error) bool {
	if errors.Is(err, ErrWalletMismatch) {
		return true
	}
	if pgErr, ok := errors.AsType[*pgconn.PgError](err); ok && pgErr.Code == "23503" {
		return true
	}
	return false
}
