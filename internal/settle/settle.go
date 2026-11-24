// Package settle implements partition-serial batch CTE wallet settlement,
// unidirectional Redis settlement repair, contiguous per-partition offset
// commits, and deterministic DLQ persistence.
package settle

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/tsukisic/gateway/internal/admission"
	"github.com/tsukisic/gateway/internal/config"
	"github.com/tsukisic/gateway/internal/outbox"
	"github.com/tsukisic/gateway/internal/pg"
	"github.com/tsukisic/gateway/internal/pricing"
	"github.com/twmb/franz-go/pkg/kgo"
	"gorm.io/gorm"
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

// DLQEnvelope is the payload written to usage.v1.dlq for deterministic bad records.
type DLQEnvelope struct {
	SourceTopic     string    `json:"source_topic"`
	SourcePartition int32     `json:"source_partition"`
	SourceOffset    int64     `json:"source_offset"`
	ConsumerGroup   string    `json:"consumer_group"`
	MessageKey      string    `json:"message_key"`
	Payload         string    `json:"payload"`
	Reason          string    `json:"reason"`
	FailedAt        time.Time `json:"failed_at"`
}

// Hooks exposes deterministic chaos/test injection points without polluting business paths.
type Hooks struct {
	// AfterPGCommitBeforeRedis runs after ApplyBatchCTE commits in PG and before
	// settle.lua repairs Redis. Returning an error simulates a crash/transient failure
	// at Breakpoint #2 and prevents offset commit.
	AfterPGCommitBeforeRedis func(ctx context.Context, events []outbox.UsageEvent) error

	// AfterDLQPersistedBeforeCommit runs after DLQ produce (acks=all) and
	// gw.dlq_messages insert succeed, before the source partition offset commits
	// (Breakpoint #3).
	AfterDLQPersistedBeforeCommit func(ctx context.Context, env DLQEnvelope) error

	// BeforeRedisSettleConsumer runs before settle.lua for each consumer in a batch,
	// enabling deterministic transient failure injection on a single consumer.
	BeforeRedisSettleConsumer func(ctx context.Context, consumerID string, requestIDs []string) error
}

// Config configures the Settler consumer and DLQ producer.
type Config struct {
	Kafka          config.KafkaConfig
	Group          string
	BatchSize      int
	RetryBackoff   time.Duration
	CommitTimeout  time.Duration
	DLQProducer    outbox.Producer // optional override for testing
	Hooks          Hooks
}

func (c Config) withDefaults() Config {
	c.Kafka = c.Kafka.WithDefaults()
	if c.Group == "" {
		c.Group = "gw-settler"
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

// Settler consumes usage.v1 per-partition serially, applies batch CTE wallet debits,
// repairs Redis via settle.lua, routes deterministic bad data to DLQ, and commits
// only the contiguous completed offset prefix per partition.
type Settler struct {
	db             *gorm.DB
	admitter       *admission.Admission
	consumer       *kgo.Client
	dlqProducer    outbox.Producer
	ownedDLQClient *kgo.Client
	cfg            Config
	log            *slog.Logger

	mu      sync.Mutex
	pending map[topicPartition][]*kgo.Record
}

// New creates a Settler backed by real Kafka consumer and DLQ producer clients.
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
		cfg:      cfg,
		log:      log,
		pending:  make(map[topicPartition][]*kgo.Record),
	}

	if cfg.DLQProducer != nil {
		s.dlqProducer = cfg.DLQProducer
	} else {
		dlqClient, err := outbox.NewProducer(cfg.Kafka)
		if err != nil {
			return nil, err
		}
		s.dlqProducer = dlqClient
		s.ownedDLQClient = dlqClient
	}

	consumer, err := kgo.NewClient(
		kgo.SeedBrokers(cfg.Kafka.Brokers...),
		kgo.ClientID(cfg.Kafka.ClientID+"-settler"),
		kgo.ConsumerGroup(cfg.Group),
		kgo.ConsumeTopics(cfg.Kafka.UsageTopic),
		kgo.DisableAutoCommit(),
		kgo.OnPartitionsRevoked(s.onPartitionsRevoked),
		kgo.OnPartitionsLost(s.onPartitionsLost),
	)
	if err != nil {
		if s.ownedDLQClient != nil {
			s.ownedDLQClient.Close()
		}
		return nil, err
	}
	s.consumer = consumer
	return s, nil
}

// NewProcessor constructs a Settler without opening a Kafka consumer, suitable for
// direct ProcessPartition unit tests.
func NewProcessor(db *gorm.DB, admitter *admission.Admission, dlqProducer outbox.Producer, cfg Config, log *slog.Logger) *Settler {
	cfg = cfg.withDefaults()
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	return &Settler{
		db:          db,
		admitter:    admitter,
		dlqProducer: dlqProducer,
		cfg:         cfg,
		log:         log,
		pending:     make(map[topicPartition][]*kgo.Record),
	}
}

// Close releases underlying Kafka clients cleanly.
func (s *Settler) Close() {
	if s.consumer != nil {
		s.consumer.Close()
	}
	if s.ownedDLQClient != nil {
		s.ownedDLQClient.Close()
	}
}

func (s *Settler) onPartitionsRevoked(ctx context.Context, cl *kgo.Client, revoked map[string][]int32) {
	s.dropPending(revoked)
	if err := cl.CommitMarkedOffsets(ctx); err != nil {
		s.log.Warn("settler commit marked offsets on revoke failed", "error", err)
	}
}

func (s *Settler) onPartitionsLost(_ context.Context, _ *kgo.Client, lost map[string][]int32) {
	s.dropPending(lost)
}

func (s *Settler) dropPending(partitions map[string][]int32) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for topic, parts := range partitions {
		for _, p := range parts {
			delete(s.pending, topicPartition{topic: topic, partition: p})
		}
	}
}

// ApplyBatchCTE inserts charge wallet_entries deduplicated by request_id, aggregates
// new debits per consumer, updates gw.wallets once per consumer, and verifies
// updated_wallets == expected_wallets and applied_total == expected_total.
// Any mismatch or error rolls back the entire transaction.
func ApplyBatchCTE(ctx context.Context, db *gorm.DB, events []outbox.UsageEvent) (BatchResult, error) {
	chargeEvents := make([]outbox.UsageEvent, 0, len(events))
	for _, ev := range events {
		if ev.Cost > 0 {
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

// ContiguousCompletedPrefix returns the last record in the contiguous completed prefix
// starting from index 0, and the index of the first incomplete record (or len(records)
// when all records completed).
func ContiguousCompletedPrefix(records []*kgo.Record, completed []bool) (*kgo.Record, int) {
	var prefix *kgo.Record
	next := 0
	for i, rec := range records {
		if i >= len(completed) || !completed[i] {
			break
		}
		prefix = rec
		next = i + 1
	}
	return prefix, next
}

type parsedCandidate struct {
	idx   int
	rec   *kgo.Record
	event outbox.UsageEvent
}

type badRecord struct {
	idx    int
	rec    *kgo.Record
	reason string
}

// ProcessPartition processes a single partition's records (in ascending offset order),
// returning the contiguous completed prefix record, any remaining uncommitted records
// starting from the first failed record, and the joined transient error (if any).
func (s *Settler) ProcessPartition(ctx context.Context, records []*kgo.Record) (prefix *kgo.Record, pending []*kgo.Record, err error) {
	if len(records) == 0 {
		return nil, nil, nil
	}

	completed := make([]bool, len(records))
	var candidates []parsedCandidate
	var bads []badRecord

	for i, rec := range records {
		ev, badReason := parseAndValidateUsage(rec.Value)
		if badReason != "" {
			bads = append(bads, badRecord{idx: i, rec: rec, reason: badReason})
			continue
		}
		if ev.Cost == 0 {
			completed[i] = true
			continue
		}
		candidates = append(candidates, parsedCandidate{idx: i, rec: rec, event: ev})
	}

	var transientErrs []error

	if len(candidates) > 0 {
		validCandidates, missingBads, cteErr := s.executeBatchCTEWithFallback(ctx, candidates)
		bads = append(bads, missingBads...)
		if cteErr != nil {
			transientErrs = append(transientErrs, cteErr)
		} else if len(validCandidates) > 0 {
			if err := s.repairRedisAfterCommit(ctx, validCandidates, completed); err != nil {
				transientErrs = append(transientErrs, err)
			}
		}
	}

	// Sort bads in ascending record order for deterministic DLQ handling.
	slices.SortFunc(bads, func(a, b badRecord) int {
		return a.idx - b.idx
	})
	for _, bad := range bads {
		if err := s.persistDLQ(ctx, bad.rec, bad.reason); err != nil {
			transientErrs = append(transientErrs, err)
			continue
		}
		completed[bad.idx] = true
	}

	prefix, next := ContiguousCompletedPrefix(records, completed)
	if next < len(records) {
		pending = slices.Clone(records[next:])
	}
	return prefix, pending, errors.Join(transientErrs...)
}

func (s *Settler) executeBatchCTEWithFallback(ctx context.Context, candidates []parsedCandidate) (valid []parsedCandidate, missing []badRecord, err error) {
	events := make([]outbox.UsageEvent, len(candidates))
	for i, c := range candidates {
		events[i] = c.event
	}
	_, cteErr := ApplyBatchCTE(ctx, s.db, events)
	if cteErr == nil {
		return candidates, nil, nil
	}
	if !isMissingWalletOrFKError(cteErr) {
		return nil, nil, cteErr
	}

	// Deterministic rollback: isolate records whose consumer or wallet is missing.
	existing, checkErr := s.lookupExistingWallets(ctx, candidates)
	if checkErr != nil {
		return nil, nil, checkErr
	}
	for _, c := range candidates {
		if !existing[c.event.ConsumerID] {
			missing = append(missing, badRecord{
				idx:    c.idx,
				rec:    c.rec,
				reason: fmt.Sprintf("missing_wallet:%s", c.event.ConsumerID),
			})
			continue
		}
		valid = append(valid, c)
	}
	if len(missing) == 0 {
		// Could not attribute the failure to missing wallets; treat as transient.
		return nil, nil, cteErr
	}
	if len(valid) == 0 {
		return nil, missing, nil
	}

	validEvents := make([]outbox.UsageEvent, len(valid))
	for i, c := range valid {
		validEvents[i] = c.event
	}
	if _, retryErr := ApplyBatchCTE(ctx, s.db, validEvents); retryErr != nil {
		return nil, missing, retryErr
	}
	return valid, missing, nil
}

func (s *Settler) lookupExistingWallets(ctx context.Context, candidates []parsedCandidate) (map[string]bool, error) {
	seen := make(map[string]struct{}, len(candidates))
	ids := make([]string, 0, len(candidates))
	for _, c := range candidates {
		if _, ok := seen[c.event.ConsumerID]; !ok {
			seen[c.event.ConsumerID] = struct{}{}
			ids = append(ids, c.event.ConsumerID)
		}
	}
	var found []string
	if err := s.db.WithContext(ctx).Raw(selectExistingWalletsSQL, pg.NewTextArray(ids)).Scan(&found).Error; err != nil {
		return nil, err
	}
	existing := make(map[string]bool, len(found))
	for _, id := range found {
		existing[id] = true
	}
	return existing, nil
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

	type consumerBatch struct {
		consumerID string
		rids       []string
		ridSeen    map[string]struct{}
		indices    []int
	}
	byConsumer := make(map[string]*consumerBatch)
	consumerOrder := make([]string, 0)
	for _, c := range valid {
		cb, ok := byConsumer[c.event.ConsumerID]
		if !ok {
			cb = &consumerBatch{
				consumerID: c.event.ConsumerID,
				ridSeen:    make(map[string]struct{}),
			}
			byConsumer[c.event.ConsumerID] = cb
			consumerOrder = append(consumerOrder, c.event.ConsumerID)
		}
		cb.indices = append(cb.indices, c.idx)
		if _, dup := cb.ridSeen[c.event.RequestID]; !dup {
			cb.ridSeen[c.event.RequestID] = struct{}{}
			cb.rids = append(cb.rids, c.event.RequestID)
		}
	}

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

func (s *Settler) persistDLQ(ctx context.Context, rec *kgo.Record, reason string) error {
	env := DLQEnvelope{
		SourceTopic:     rec.Topic,
		SourcePartition: rec.Partition,
		SourceOffset:    rec.Offset,
		ConsumerGroup:   s.cfg.Group,
		MessageKey:      string(rec.Key),
		Payload:         string(rec.Value),
		Reason:          reason,
		FailedAt:        time.Now().UTC(),
	}
	raw, err := json.Marshal(env)
	if err != nil {
		return err
	}
	dlqRec := &kgo.Record{
		Topic: s.cfg.Kafka.UsageDLQTopic,
		Key:   rec.Key,
		Value: raw,
	}
	produceCtx, cancel := context.WithTimeout(ctx, s.cfg.Kafka.ProduceTimeout)
	defer cancel()
	if err := s.dlqProducer.ProduceSync(produceCtx, dlqRec).FirstErr(); err != nil {
		return fmt.Errorf("dlq produce: %w", err)
	}
	if err := s.db.WithContext(ctx).Exec(
		insertDLQMessageSQL,
		s.cfg.Kafka.UsageDLQTopic,
		env.SourceTopic,
		env.SourcePartition,
		env.SourceOffset,
		env.ConsumerGroup,
		env.MessageKey,
		env.Payload,
		env.Reason,
	).Error; err != nil {
		return fmt.Errorf("dlq db persist: %w", err)
	}
	if s.cfg.Hooks.AfterDLQPersistedBeforeCommit != nil {
		if err := s.cfg.Hooks.AfterDLQPersistedBeforeCommit(ctx, env); err != nil {
			return err
		}
	}
	return nil
}

func (s *Settler) hasPending() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.pending) > 0
}

// PollOnce retries any pending partitions and polls one batch of records from Kafka,
// committing only the contiguous completed prefix for each partition.
func (s *Settler) PollOnce(ctx context.Context) (processed int, err error) {
	var errs []error
	if n, retryErr := s.retryPending(ctx); retryErr != nil {
		errs = append(errs, retryErr)
		processed += n
	} else {
		processed += n
	}

	// Bound PollRecords when any partition is paused awaiting retry so a topic
	// where all assigned partitions are paused cannot block retryPending forever.
	pollCtx := ctx
	if s.hasPending() {
		var pollCancel context.CancelFunc
		pollCtx, pollCancel = context.WithTimeout(ctx, s.cfg.RetryBackoff)
		defer pollCancel()
	}

	fetches := s.consumer.PollRecords(pollCtx, s.cfg.BatchSize)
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
		// Detach batch execution from poll cancellation so a SIGTERM finishes
		// the already-polled batch and commits its contiguous prefix cleanly.
		batchCtx, batchCancel := context.WithTimeout(context.WithoutCancel(ctx), 3*s.cfg.CommitTimeout)
		prefix, pending, pErr := s.ProcessPartition(batchCtx, p.Records)
		batchCancel()
		if prefix != nil {
			commitCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), s.cfg.CommitTimeout)
			if cErr := s.consumer.CommitRecords(commitCtx, prefix); cErr != nil {
				errs = append(errs, fmt.Errorf("commit %s[%d]@%d: %w", p.Topic, p.Partition, prefix.Offset+1, cErr))
			} else {
				processed++
			}
			cancel()
		}
		if len(pending) > 0 {
			s.mu.Lock()
			s.pending[tp] = pending
			s.mu.Unlock()
			s.consumer.PauseFetchPartitions(map[string][]int32{p.Topic: {p.Partition}})
		}
		if pErr != nil {
			errs = append(errs, pErr)
		}
	})
	return processed, errors.Join(errs...)
}

func (s *Settler) retryPending(ctx context.Context) (int, error) {
	s.mu.Lock()
	if len(s.pending) == 0 {
		s.mu.Unlock()
		return 0, nil
	}
	snapshot := make(map[topicPartition][]*kgo.Record, len(s.pending))
	maps.Copy(snapshot, s.pending)
	s.mu.Unlock()

	var errs []error
	processed := 0
	for tp, recs := range snapshot {
		prefix, remaining, pErr := s.ProcessPartition(ctx, recs)
		if prefix != nil {
			commitCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), s.cfg.CommitTimeout)
			if cErr := s.consumer.CommitRecords(commitCtx, prefix); cErr != nil {
				errs = append(errs, fmt.Errorf("commit retry %s[%d]@%d: %w", tp.topic, tp.partition, prefix.Offset+1, cErr))
			} else {
				processed++
			}
			cancel()
		}
		if len(remaining) == 0 {
			s.mu.Lock()
			delete(s.pending, tp)
			s.mu.Unlock()
			s.consumer.ResumeFetchPartitions(map[string][]int32{tp.topic: {tp.partition}})
		} else {
			s.mu.Lock()
			s.pending[tp] = remaining
			s.mu.Unlock()
		}
		if pErr != nil {
			errs = append(errs, pErr)
		}
	}
	return processed, errors.Join(errs...)
}

// Run loops PollOnce until ctx is canceled, backing off on transient errors.
func (s *Settler) Run(ctx context.Context) {
	for ctx.Err() == nil {
		_, err := s.PollOnce(ctx)
		if err != nil && ctx.Err() == nil {
			s.log.Error("settler batch failed; will retry", "error", err)
			timer := time.NewTimer(s.cfg.RetryBackoff)
			select {
			case <-ctx.Done():
				timer.Stop()
				return
			case <-timer.C:
			}
		}
	}
}

func parseAndValidateUsage(raw []byte) (outbox.UsageEvent, string) {
	var ev outbox.UsageEvent
	if err := json.Unmarshal(raw, &ev); err != nil {
		return outbox.UsageEvent{}, fmt.Sprintf("invalid_json: %v", err)
	}
	if ev.EventID == "" {
		return outbox.UsageEvent{}, "missing_required_field: event_id"
	}
	if ev.RequestID == "" {
		return outbox.UsageEvent{}, "missing_required_field: request_id"
	}
	if ev.ConsumerID == "" {
		return outbox.UsageEvent{}, "missing_required_field: consumer_id"
	}
	if ev.Cost < 0 || ev.Cost > pricing.MaxSafeAmount {
		return outbox.UsageEvent{}, fmt.Sprintf("invalid_cost: %d", ev.Cost)
	}
	return ev, ""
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
