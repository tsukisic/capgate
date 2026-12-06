package settle_test

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tsukisic/capgate/internal/admission"
	"github.com/tsukisic/capgate/internal/admission/redistest"
	"github.com/tsukisic/capgate/internal/config"
	"github.com/tsukisic/capgate/internal/metrics"
	"github.com/tsukisic/capgate/internal/outbox"
	"github.com/tsukisic/capgate/internal/outbox/kafkatest"
	"github.com/tsukisic/capgate/internal/pg/pgtest"
	"github.com/tsukisic/capgate/internal/settle"
	"github.com/tsukisic/capgate/internal/wallet"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"gorm.io/gorm"
)

func seedConsumerWithWallet(t *testing.T, db *gorm.DB, projectID, planID, consumerID string, balance int64) {
	t.Helper()
	if err := db.Exec(`INSERT INTO capgate.projects (id, name) VALUES (?, ?) ON CONFLICT DO NOTHING`, projectID, projectID).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Exec(`INSERT INTO capgate.plans (id, project_id, name, capabilities, max_concurrency, enforce_balance) VALUES (?, ?, ?, '{}'::jsonb, 4, true) ON CONFLICT DO NOTHING`, planID, projectID, planID).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Exec(`INSERT INTO capgate.consumers (id, project_id, plan_id, kind, name) VALUES (?, ?, ?, 'end_user', ?) ON CONFLICT DO NOTHING`, consumerID, projectID, planID, consumerID).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Exec(`INSERT INTO capgate.wallets (consumer_id, balance) VALUES (?, 0) ON CONFLICT DO NOTHING`, consumerID).Error; err != nil {
		t.Fatal(err)
	}
	if balance > 0 {
		if _, err := wallet.TopUp(t.Context(), db, consumerID, "seed-"+consumerID, balance); err != nil {
			t.Fatal(err)
		}
	}
}

func TestBatchCTEHotWalletAndMissingWalletRollback(t *testing.T) {
	db := pgtest.Open(t)
	ctx := t.Context()

	seedConsumerWithWallet(t, db, "p1", "plan1", "alice", 10_000)

	// 1. Hot wallet batch: 2 new requests + 1 duplicate delivery for the same consumer in one batch.
	now := time.Now().UTC()
	res, err := settle.ApplyBatchCTE(ctx, db, []outbox.UsageEvent{
		{EventID: "e1", RequestID: "r1", ConsumerID: "alice", Capability: "chat", Cost: 300, FinishedAt: now},
		{EventID: "e2", RequestID: "r2", ConsumerID: "alice", Capability: "chat", Cost: 450, FinishedAt: now},
		{EventID: "e1-dup", RequestID: "r1", ConsumerID: "alice", Capability: "chat", Cost: 300, FinishedAt: now},
	})
	if err != nil {
		t.Fatalf("ApplyBatchCTE hot wallet: %v", err)
	}
	if res.InsertedEntries != 2 || res.ExpectedWallets != 1 || res.UpdatedWallets != 1 ||
		res.ExpectedTotal != -750 || res.AppliedTotal != -750 {
		t.Fatalf("unexpected batch result: %+v", res)
	}

	var entryCount int64
	if err := db.Raw(`SELECT count(*) FROM capgate.wallet_entries WHERE consumer_id = 'alice' AND kind = 'charge'`).Scan(&entryCount).Error; err != nil || entryCount != 2 {
		t.Fatalf("charge entries=%d (want 2), err=%v", entryCount, err)
	}
	snap, err := wallet.Balance(ctx, db, "alice")
	if err != nil || snap.Balance != 9250 || snap.Version != 2 { // v1 from topup + v2 from single aggregated UPDATE
		t.Fatalf("alice wallet=%+v (want balance=9250 version=2), err=%v", snap, err)
	}
	if bal, sum, ok, err := wallet.VerifyInvariant(ctx, db, "alice"); err != nil || !ok || bal != 9250 || sum != 9250 {
		t.Fatalf("invariant broken: bal=%d sum=%d ok=%t err=%v", bal, sum, ok, err)
	}

	// 2. Missing wallet (consumer exists in capgate.consumers, wallet row deleted) rolls back entire batch.
	seedConsumerWithWallet(t, db, "p1", "plan1", "orphan", 0)
	if err := db.Exec(`DELETE FROM capgate.wallets WHERE consumer_id = 'orphan'`).Error; err != nil {
		t.Fatal(err)
	}

	_, err = settle.ApplyBatchCTE(ctx, db, []outbox.UsageEvent{
		{EventID: "e3", RequestID: "r3", ConsumerID: "alice", Capability: "chat", Cost: 100, FinishedAt: now},
		{EventID: "e4", RequestID: "r4", ConsumerID: "orphan", Capability: "chat", Cost: 200, FinishedAt: now},
	})
	if !errors.Is(err, settle.ErrWalletMismatch) {
		t.Fatalf("expected ErrWalletMismatch on missing wallet, got %v", err)
	}
	// Verify complete rollback: r3 must not have been inserted and alice balance unchanged.
	var r3Count int64
	if err := db.Raw(`SELECT count(*) FROM capgate.wallet_entries WHERE request_id = 'r3'`).Scan(&r3Count).Error; err != nil || r3Count != 0 {
		t.Fatalf("rollback failed: r3 entries=%d, err=%v", r3Count, err)
	}
	snap, err = wallet.Balance(ctx, db, "alice")
	if err != nil || snap.Balance != 9250 || snap.Version != 2 {
		t.Fatalf("alice balance changed after rollback: %+v, err=%v", snap, err)
	}

	// 3. Settler.ProcessPartition isolates the missing-wallet message into DLQ and completes valid messages.
	var dlqSent []*kgo.Record
	fakeDLQ := stubProducer(func(_ context.Context, rs ...*kgo.Record) kgo.ProduceResults {
		dlqSent = append(dlqSent, rs...)
		out := make(kgo.ProduceResults, len(rs))
		for i, r := range rs {
			out[i] = kgo.ProduceResult{Record: r}
		}
		return out
	})
	proc := settle.NewProcessor(db, nil, fakeDLQ, settle.Config{
		Kafka: config.KafkaConfig{UsageTopic: "usage.v1", UsageDLQTopic: "usage.v1.dlq"},
		Group: "capgate-settler-unit",
	}, slog.New(slog.DiscardHandler))

	recValid := makeUsageRecord("usage.v1", 0, 10, outbox.UsageEvent{EventID: "e3", RequestID: "r3", ConsumerID: "alice", Capability: "chat", Cost: 100, FinishedAt: now})
	recOrphan := makeUsageRecord("usage.v1", 0, 11, outbox.UsageEvent{EventID: "e4", RequestID: "r4", ConsumerID: "orphan", Capability: "chat", Cost: 200, FinishedAt: now})
	prefix, pending, err := proc.ProcessPartition(ctx, []*kgo.Record{recValid, recOrphan})
	if err != nil || prefix != recOrphan || len(pending) != 0 {
		t.Fatalf("ProcessPartition fallback: prefix=%v pending=%d err=%v", prefix, len(pending), err)
	}
	if len(dlqSent) != 1 {
		t.Fatalf("expected 1 DLQ message, got %d", len(dlqSent))
	}
	snap, err = wallet.Balance(ctx, db, "alice")
	if err != nil || snap.Balance != 9150 || snap.Version != 3 {
		t.Fatalf("alice balance after fallback=%+v, err=%v", snap, err)
	}
}

func TestUnidirectionalStateMachineAndDuplicateRepair(t *testing.T) {
	db := pgtest.Open(t)
	rdb, _ := redistest.Start(t)
	ctx := t.Context()

	seedConsumerWithWallet(t, db, "p1", "plan1", "alice", 5000)
	adm := admission.New(rdb, db, config.RedisConfig{LeaseTTL: 10 * time.Second, RenewInterval: 2 * time.Second}, metrics.New(), slog.New(slog.DiscardHandler))

	// Case 1: Settler deletes p:<rid> BEFORE late finalize.lua arrives -> finalize returns noop and never resurrects p:<rid>.
	res, lease, err := adm.Admit(ctx, admission.Request{
		RequestID: "req-race", ConsumerID: "alice", SlotKey: "alice", SlotLimit: 4,
		TPM: 1000, EstTokens: 100, ReserveAmount: 500, EnforceBalance: true,
	})
	if err != nil || !res.Allowed {
		t.Fatalf("admit req-race: res=%+v err=%v", res, err)
	}
	lease.Release()

	now := time.Now().UTC()
	proc := settle.NewProcessor(db, adm, noopProducer{}, settle.Config{}, slog.New(slog.DiscardHandler))
	recRace := makeUsageRecord("usage.v1", 0, 1, outbox.UsageEvent{
		EventID: "e-race", RequestID: "req-race", ConsumerID: "alice", Capability: "chat", Cost: 320, FinishedAt: now,
	})
	if _, _, err := proc.ProcessPartition(ctx, []*kgo.Record{recRace}); err != nil {
		t.Fatalf("settler req-race: %v", err)
	}

	// Late finalize.lua must return noop and leave p:req-race absent with pending == 0.
	status, err := adm.Finalize(ctx, "alice", "req-race", 320, 1000, 100, 80, true)
	if err != nil || status != "noop" {
		t.Fatalf("late finalize: status=%q (want noop) err=%v", status, err)
	}
	walMap, err := rdb.HGetAll(ctx, admission.WalletKey("alice")).Result()
	if err != nil {
		t.Fatal(err)
	}
	if walMap["balance"] != "4680" || walMap["version"] != "2" || walMap["pending"] != "0" {
		t.Fatalf("unexpected wal after late finalize: %+v", walMap)
	}
	if _, resurrected := walMap["p:req-race"]; resurrected {
		t.Fatalf("p:req-race resurrected by late finalize: %+v", walMap)
	}

	// Case 2: Breakpoint #2 (PG commits, Redis repair fails) followed by duplicate delivery where CTE RETURNING is empty.
	res, lease, err = adm.Admit(ctx, admission.Request{
		RequestID: "req-bp2", ConsumerID: "alice", SlotKey: "alice", SlotLimit: 4,
		ReserveAmount: 600, EnforceBalance: true,
	})
	if err != nil || !res.Allowed {
		t.Fatalf("admit req-bp2: res=%+v err=%v", res, err)
	}
	lease.Release()
	status, err = adm.Finalize(ctx, "alice", "req-bp2", 280, 0, 0, -1, true)
	if err != nil || status != "finalized" {
		t.Fatalf("finalize req-bp2: status=%q err=%v", status, err)
	}

	bp2Err := errors.New("crash after PG commit before Redis repair")
	var failOnce atomic.Bool
	failOnce.Store(true)
	procBP2 := settle.NewProcessor(db, adm, noopProducer{}, settle.Config{
		Hooks: settle.Hooks{
			AfterPGCommitBeforeRedis: func(_ context.Context, _ []outbox.UsageEvent) error {
				if failOnce.Swap(false) {
					return bp2Err
				}
				return nil
			},
		},
	}, slog.New(slog.DiscardHandler))

	recBP2 := makeUsageRecord("usage.v1", 0, 2, outbox.UsageEvent{
		EventID: "e-bp2", RequestID: "req-bp2", ConsumerID: "alice", Capability: "chat", Cost: 280, FinishedAt: now,
	})
	prefix, pending, err := procBP2.ProcessPartition(ctx, []*kgo.Record{recBP2})
	if !errors.Is(err, bp2Err) || prefix != nil || len(pending) != 1 {
		t.Fatalf("first attempt at BP2: prefix=%v pending=%d err=%v", prefix, len(pending), err)
	}
	// PG has debited 4680 - 280 = 4400 (v3), while Redis still holds stale balance=4680 and p:req-bp2=finalized:280.
	walMap, _ = rdb.HGetAll(ctx, admission.WalletKey("alice")).Result()
	if walMap["balance"] != "4680" || walMap["p:req-bp2"] != "finalized:280" || walMap["pending"] != "280" {
		t.Fatalf("expected stale redis before retry: %+v", walMap)
	}

	// Duplicate redelivery hits ON CONFLICT DO NOTHING (empty RETURNING), yet MUST repair Redis via settle.lua!
	prefix, pending, err = procBP2.ProcessPartition(ctx, []*kgo.Record{recBP2})
	if err != nil || prefix != recBP2 || len(pending) != 0 {
		t.Fatalf("retry after BP2: prefix=%v pending=%d err=%v", prefix, len(pending), err)
	}
	walMap, _ = rdb.HGetAll(ctx, admission.WalletKey("alice")).Result()
	if walMap["balance"] != "4400" || walMap["version"] != "3" || walMap["pending"] != "0" {
		t.Fatalf("redis not repaired after duplicate redelivery: %+v", walMap)
	}
	if _, leftover := walMap["p:req-bp2"]; leftover {
		t.Fatalf("p:req-bp2 still present after duplicate redelivery: %+v", walMap)
	}
}

func TestPartitionContiguousPrefixAndDLQ(t *testing.T) {
	db := pgtest.Open(t)
	rdb, _ := redistest.Start(t)
	brokers := kafkatest.Start(t)
	kafkatest.EnsureTopics(t, brokers, map[string]int32{
		"usage.v1":     1,
		"usage.v1.dlq": 1,
	})
	ctx := t.Context()

	seedConsumerWithWallet(t, db, "p1", "plan1", "c1", 2000)
	seedConsumerWithWallet(t, db, "p1", "plan1", "c2", 2000)
	seedConsumerWithWallet(t, db, "p1", "plan1", "c3", 2000)

	adm := admission.New(rdb, db, config.RedisConfig{LeaseTTL: 10 * time.Second, RenewInterval: 2 * time.Second}, metrics.New(), slog.New(slog.DiscardHandler))
	for _, cid := range []string{"c1", "c2", "c3"} {
		if err := adm.LoadWallet(ctx, cid); err != nil {
			t.Fatal(err)
		}
	}

	prod, err := outbox.NewProducer(config.KafkaConfig{Brokers: brokers, ProduceTimeout: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer prod.Close()

	now := time.Now().UTC()
	msgs := []*kgo.Record{
		makeUsageRecord("usage.v1", 0, 0, outbox.UsageEvent{EventID: "e-c1", RequestID: "r-c1", ConsumerID: "c1", Capability: "chat", Cost: 100, FinishedAt: now}),
		makeUsageRecord("usage.v1", 0, 0, outbox.UsageEvent{EventID: "e-c2", RequestID: "r-c2", ConsumerID: "c2", Capability: "chat", Cost: 200, FinishedAt: now}),
		makeUsageRecord("usage.v1", 0, 0, outbox.UsageEvent{EventID: "e-c3", RequestID: "r-c3", ConsumerID: "c3", Capability: "chat", Cost: 300, FinishedAt: now}),
	}
	if err := prod.ProduceSync(ctx, msgs...).FirstErr(); err != nil {
		t.Fatal(err)
	}

	// Fail transient Redis repair ONLY on c2 (record index 1 of 3 on the same partition).
	var failC2 atomic.Bool
	failC2.Store(true)
	transientErr := errors.New("transient redis timeout on c2")

	const group = "capgate-settler-prefix-test"
	settler, err := settle.New(db, adm, settle.Config{
		Kafka:        config.KafkaConfig{Brokers: brokers, UsageTopic: "usage.v1", UsageDLQTopic: "usage.v1.dlq", ProduceTimeout: 5 * time.Second},
		Group:        group,
		BatchSize:    10,
		RetryBackoff: 20 * time.Millisecond,
		Hooks: settle.Hooks{
			BeforeRedisSettleConsumer: func(_ context.Context, consumerID string, _ []string) error {
				if consumerID == "c2" && failC2.Load() {
					return transientErr
				}
				return nil
			},
		},
	}, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	defer settler.Close()

	// Poll until the 3-record batch is fetched and hits transientErr on c2.
	pollCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	for {
		_, err = settler.PollOnce(pollCtx)
		if errors.Is(err, transientErr) {
			break
		}
		if pollCtx.Err() != nil {
			cancel()
			t.Fatalf("timed out waiting for transientErr on c2, last err=%v", err)
		}
	}
	cancel()

	// Verify committed offset on partition 0 is EXACTLY 1 (only c1's prefix committed, NOT c3's offset 3!).
	admCl, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		t.Fatal(err)
	}
	defer admCl.Close()
	kadmCl := kadm.NewClient(admCl)

	fetchedOffsets, err := kadmCl.FetchOffsets(ctx, group)
	if err != nil {
		t.Fatal(err)
	}
	off0, ok := fetchedOffsets.Lookup("usage.v1", 0)
	if !ok || off0.At != 1 {
		t.Fatalf("committed offset after middle transient failure = %+v (want At=1)", off0)
	}

	// Clear transient error and retry -> pending [c2, c3] complete and offset advances to 3.
	failC2.Store(false)
	retryCtx, retryCancel := context.WithTimeout(ctx, 5*time.Second)
	_, retryErr := settler.PollOnce(retryCtx)
	retryCancel()
	if retryErr != nil && !errors.Is(retryErr, context.DeadlineExceeded) {
		t.Fatalf("retry PollOnce failed: %v", retryErr)
	}

	fetchedOffsets, err = kadmCl.FetchOffsets(ctx, group)
	if err != nil {
		t.Fatal(err)
	}
	off0, ok = fetchedOffsets.Lookup("usage.v1", 0)
	if !ok || off0.At != 3 {
		t.Fatalf("committed offset after recovery = %+v (want At=3)", off0)
	}

	// Now test deterministic bad JSON + Breakpoint #3 (DLQ persisted, before source offset commit).
	var failBP3 atomic.Bool
	failBP3.Store(true)
	bp3Err := errors.New("crash after DLQ ack before source offset commit")

	const dlqGroup = "capgate-settler-dlq-bp3-test"
	kafkatest.EnsureTopics(t, brokers, map[string]int32{"usage.bp3.v1": 1, "usage.bp3.v1.dlq": 1})
	badRec := &kgo.Record{Topic: "usage.bp3.v1", Key: []byte("bad-key"), Value: []byte("{malformed json")}
	if err := prod.ProduceSync(ctx, badRec).FirstErr(); err != nil {
		t.Fatal(err)
	}

	bp3Settler, err := settle.New(db, adm, settle.Config{
		Kafka:        config.KafkaConfig{Brokers: brokers, UsageTopic: "usage.bp3.v1", UsageDLQTopic: "usage.bp3.v1.dlq", ProduceTimeout: 5 * time.Second},
		Group:        dlqGroup,
		BatchSize:    10,
		RetryBackoff: 20 * time.Millisecond,
		Hooks: settle.Hooks{
			AfterDLQPersistedBeforeCommit: func(_ context.Context, _ settle.DLQEnvelope) error {
				if failBP3.Swap(false) {
					return bp3Err
				}
				return nil
			},
		},
	}, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	defer bp3Settler.Close()

	bp3Ctx, bp3Cancel := context.WithTimeout(ctx, 10*time.Second)
	for {
		_, err = bp3Settler.PollOnce(bp3Ctx)
		if errors.Is(err, bp3Err) {
			break
		}
		if bp3Ctx.Err() != nil {
			bp3Cancel()
			t.Fatalf("timed out waiting for bp3Err, last err=%v", err)
		}
	}
	bp3Cancel()

	// Source offset must NOT have committed yet, while capgate.dlq_messages already has 1 row.
	bp3Offsets, err := kadmCl.FetchOffsets(ctx, dlqGroup)
	if err != nil {
		t.Fatal(err)
	}
	if off, exists := bp3Offsets.Lookup("usage.bp3.v1", 0); exists && off.At > 0 {
		t.Fatalf("source offset must not commit before BP3 recovery: %+v", off)
	}
	var dlqRows int64
	if err := db.Raw(`SELECT count(*) FROM capgate.dlq_messages WHERE dlq_topic = 'usage.bp3.v1.dlq'`).Scan(&dlqRows).Error; err != nil || dlqRows != 1 {
		t.Fatalf("dlq_messages count at BP3=%d (want 1), err=%v", dlqRows, err)
	}

	// Retry after BP3: idempotent ON CONFLICT DO NOTHING keeps dlq_messages count == 1 and commits offset 1!
	bp3RetryCtx, bp3RetryCancel := context.WithTimeout(ctx, 5*time.Second)
	_, _ = bp3Settler.PollOnce(bp3RetryCtx)
	bp3RetryCancel()

	if err := db.Raw(`SELECT count(*) FROM capgate.dlq_messages WHERE dlq_topic = 'usage.bp3.v1.dlq'`).Scan(&dlqRows).Error; err != nil || dlqRows != 1 {
		t.Fatalf("dlq_messages count after BP3 replay=%d (want 1), err=%v", dlqRows, err)
	}
	bp3Offsets, err = kadmCl.FetchOffsets(ctx, dlqGroup)
	if err != nil {
		t.Fatal(err)
	}
	if off, exists := bp3Offsets.Lookup("usage.bp3.v1", 0); !exists || off.At != 1 {
		t.Fatalf("source offset after BP3 recovery=%+v (want At=1)", off)
	}

	// Verify DLQ topic actually contains the envelope with source metadata.
	dlqReader, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.ConsumeTopics("usage.bp3.v1.dlq"))
	if err != nil {
		t.Fatal(err)
	}
	defer dlqReader.Close()
	readCtx, readCancel := context.WithTimeout(ctx, 5*time.Second)
	defer readCancel()
	fetches := dlqReader.PollRecords(readCtx, 1)
	if len(fetches.Records()) == 0 {
		t.Fatal("expected DLQ record on usage.bp3.v1.dlq")
	}
	var env settle.DLQEnvelope
	if err := json.Unmarshal(fetches.Records()[0].Value, &env); err != nil {
		t.Fatal(err)
	}
	if env.SourceTopic != "usage.bp3.v1" || env.SourcePartition != 0 || env.SourceOffset != 0 ||
		env.ConsumerGroup != dlqGroup || env.MessageKey != "bad-key" || env.Payload != "{malformed json" {
		t.Fatalf("unexpected DLQ envelope: %+v", env)
	}
}

type stubProducer func(ctx context.Context, rs ...*kgo.Record) kgo.ProduceResults

func (s stubProducer) ProduceSync(ctx context.Context, rs ...*kgo.Record) kgo.ProduceResults {
	return s(ctx, rs...)
}

type noopProducer struct{}

func (noopProducer) ProduceSync(_ context.Context, rs ...*kgo.Record) kgo.ProduceResults {
	out := make(kgo.ProduceResults, len(rs))
	for i, r := range rs {
		out[i] = kgo.ProduceResult{Record: r}
	}
	return out
}

func makeUsageRecord(topic string, partition int32, offset int64, ev outbox.UsageEvent) *kgo.Record {
	raw, _ := json.Marshal(ev)
	return &kgo.Record{
		Topic:     topic,
		Partition: partition,
		Offset:    offset,
		Key:       []byte(ev.ConsumerID),
		Value:     raw,
	}
}
