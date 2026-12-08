package settle_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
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
	"github.com/tsukisic/capgate/internal/pricing"
	"github.com/tsukisic/capgate/internal/rollup"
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

func scrapeMetrics(t *testing.T, m *metrics.Metrics) string {
	t.Helper()
	rec := httptest.NewRecorder()
	m.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("/metrics status=%d", rec.Code)
	}
	return rec.Body.String()
}

func TestProcessPartitionPoisonLoggingAndMetrics(t *testing.T) {
	var logs bytes.Buffer
	log := slog.New(slog.NewJSONHandler(&logs, nil))
	m := metrics.New()
	proc := settle.NewProcessor(nil, nil, settle.Config{Metrics: m}, log)

	records := []*kgo.Record{
		{Topic: "usage.v1", Partition: 0, Offset: 0, Key: []byte("k0"), Value: []byte("{malformed")},
		{Topic: "usage.v1", Partition: 0, Offset: 1, Key: []byte("k1"), Value: []byte(`{"event_id":"e-type","request_id":"r-type","consumer_id":"c1","cost":"not-a-num"}`)},
		{Topic: "usage.v1", Partition: 0, Offset: 2, Key: []byte("k2"), Value: []byte(`{"event_id":"e-miss-req","consumer_id":"c1","cost":10}`)},
		{Topic: "usage.v1", Partition: 0, Offset: 3, Key: []byte("k3"), Value: []byte(`{"event_id":"e-miss-cost","request_id":"r-miss-cost","consumer_id":"c1"}`)},
		{Topic: "usage.v1", Partition: 0, Offset: 4, Key: []byte("k4"), Value: []byte(`{"event_id":"e-null-cost","request_id":"r-null-cost","consumer_id":"c1","cost":null}`)},
		{Topic: "usage.v1", Partition: 0, Offset: 5, Key: []byte("k5"), Value: []byte(`{"event_id":"e-neg","request_id":"r-neg","consumer_id":"c1","cost":-5}`)},
		{Topic: "usage.v1", Partition: 0, Offset: 6, Key: []byte("k6"), Value: []byte(`{"event_id":"e-rel-cost","event_type":"release","request_id":"r-rel-cost","consumer_id":"c1","cost":5}`)},
		{Topic: "usage.v1", Partition: 0, Offset: 7, Key: []byte("k7"), Value: []byte(`{"event_id":"e-big","request_id":"r-big","consumer_id":"c1","cost":` + "9007199254740992" + `}`)},
		// Valid release and wallet_sync events (cost=0) must NOT be treated as poison.
		makeUsageRecord("usage.v1", 0, 8, outbox.UsageEvent{
			EventID: "e-rel-ok", EventType: outbox.UsageEventTypeRelease, RequestID: "r-rel-ok", ConsumerID: "c1", Cost: 0,
		}),
		makeUsageRecord("usage.v1", 0, 9, outbox.UsageEvent{
			EventID: "e-sync-ok", EventType: outbox.UsageEventTypeWalletSync, RequestID: "topup:1", ConsumerID: "c1", Cost: 0,
		}),
	}
	_ = pricing.MaxSafeAmount

	prefix, pending, err := proc.ProcessPartition(t.Context(), records)
	if err != nil || prefix != records[len(records)-1] || len(pending) != 0 {
		t.Fatalf("ProcessPartition poison+release: prefix=%v pending=%d err=%v", prefix, len(pending), err)
	}

	body := scrapeMetrics(t, m)
	for _, want := range []string{
		`capgate_settle_poison_messages_total{reason="invalid_json"} 2`,
		`capgate_settle_poison_messages_total{reason="missing_required_field"} 3`,
		`capgate_settle_poison_messages_total{reason="invalid_cost"} 3`,
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("metrics missing %q:\n%s", want, body)
		}
	}

	// Verify structured ERROR logs include parseable event_id/request_id.
	logText := logs.String()
	for _, wantSub := range []string{
		`"level":"ERROR"`,
		`"event_id":"e-type"`,
		`"request_id":"r-type"`,
		`"event_id":"e-miss-req"`,
		`"event_id":"e-miss-cost"`,
		`"event_id":"e-null-cost"`,
		`"event_id":"e-neg"`,
		`"request_id":"r-neg"`,
		`"event_id":"e-rel-cost"`,
	} {
		if !strings.Contains(logText, wantSub) {
			t.Fatalf("poison logs missing %q:\n%s", wantSub, logText)
		}
	}
	if strings.Contains(logText, `"e-rel-ok"`) || strings.Contains(logText, `"e-sync-ok"`) {
		t.Fatalf("valid release/wallet_sync events should not be logged as poison:\n%s", logText)
	}
}

func TestBatchCTEHotWalletAndMissingWalletBlocksWithoutSkipping(t *testing.T) {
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
	var r3Count int64
	if err := db.Raw(`SELECT count(*) FROM capgate.wallet_entries WHERE request_id = 'r3'`).Scan(&r3Count).Error; err != nil || r3Count != 0 {
		t.Fatalf("rollback failed: r3 entries=%d, err=%v", r3Count, err)
	}
	snap, err = wallet.Balance(ctx, db, "alice")
	if err != nil || snap.Balance != 9250 || snap.Version != 2 {
		t.Fatalf("alice balance changed after rollback: %+v, err=%v", snap, err)
	}

	// 3. RED LINE: Settler.ProcessPartition MUST NOT skip missing_wallet as poison!
	//    It must return ErrWalletMismatch, commit NO offset prefix, retain pending records,
	//    log ERROR, keep poison metric at 0, and succeed in-place once the wallet is restored.
	var logs bytes.Buffer
	m := metrics.New()
	proc := settle.NewProcessor(db, nil, settle.Config{
		Kafka:   config.KafkaConfig{UsageTopic: "usage.v1"},
		Group:   "capgate-settler-unit",
		Metrics: m,
	}, slog.New(slog.NewJSONHandler(&logs, nil)))

	recValid := makeUsageRecord("usage.v1", 0, 10, outbox.UsageEvent{EventID: "e3", RequestID: "r3", ConsumerID: "alice", Capability: "chat", Cost: 100, FinishedAt: now})
	recOrphan := makeUsageRecord("usage.v1", 0, 11, outbox.UsageEvent{EventID: "e4", RequestID: "r4", ConsumerID: "orphan", Capability: "chat", Cost: 200, FinishedAt: now})
	prefix, pending, err := proc.ProcessPartition(ctx, []*kgo.Record{recValid, recOrphan})
	if !errors.Is(err, settle.ErrWalletMismatch) || prefix != nil || len(pending) != 2 {
		t.Fatalf("missing_wallet must block without advancing prefix: prefix=%v pending=%d err=%v", prefix, len(pending), err)
	}
	if strings.Contains(scrapeMetrics(t, m), "capgate_settle_poison_messages_total") {
		t.Fatalf("missing_wallet must NOT increment poison counter:\n%s", scrapeMetrics(t, m))
	}
	if !strings.Contains(logs.String(), `"level":"ERROR"`) {
		t.Fatalf("expected ERROR alarm log on missing_wallet, got: %s", logs.String())
	}

	// Restore orphan's wallet row and retry pending records in-place -> both settle cleanly!
	if err := db.Exec(`INSERT INTO capgate.wallets (consumer_id, balance) VALUES ('orphan', 0)`).Error; err != nil {
		t.Fatal(err)
	}
	if _, err := wallet.TopUp(ctx, db, "orphan", "seed-orphan", 500); err != nil {
		t.Fatal(err)
	}
	prefix, pending, err = proc.ProcessPartition(ctx, pending)
	if err != nil || prefix != recOrphan || len(pending) != 0 {
		t.Fatalf("retry after wallet restore failed: prefix=%v pending=%d err=%v", prefix, len(pending), err)
	}
	snap, err = wallet.Balance(ctx, db, "alice")
	if err != nil || snap.Balance != 9150 || snap.Version != 3 {
		t.Fatalf("alice balance after recovery=%+v, err=%v", snap, err)
	}
	orphanSnap, err := wallet.Balance(ctx, db, "orphan")
	if err != nil || orphanSnap.Balance != 300 || orphanSnap.Version != 2 {
		t.Fatalf("orphan balance after recovery=%+v, err=%v", orphanSnap, err)
	}
}

func TestUnidirectionalStateMachineReleaseAndDuplicateRepair(t *testing.T) {
	db := pgtest.Open(t)
	rdb, _ := redistest.Start(t)
	ctx := t.Context()

	seedConsumerWithWallet(t, db, "p1", "plan1", "alice", 5000)
	adm := admission.New(rdb, db, config.RedisConfig{LeaseTTL: 10 * time.Second, RenewInterval: 2 * time.Second}, metrics.New(), slog.New(slog.DiscardHandler))

	// Case 1: Settler deletes p:<rid> BEFORE late finalize.lua arrives -> first late finalize
	// adjusts TPM once (tpm_adjusted) without resurrecting p:<rid>, and duplicate late finalize returns noop.
	res, lease, err := adm.Admit(ctx, admission.Request{
		RequestID: "req-race", ConsumerID: "alice", SlotKey: "alice", SlotLimit: 4,
		TPM: 1000, EstTokens: 100, ReserveAmount: 500, EnforceBalance: true,
	})
	if err != nil || !res.Allowed {
		t.Fatalf("admit req-race: res=%+v err=%v", res, err)
	}
	lease.Release()

	now := time.Now().UTC()
	proc := settle.NewProcessor(db, adm, settle.Config{}, slog.New(slog.DiscardHandler))
	recRace := makeUsageRecord("usage.v1", 0, 1, outbox.UsageEvent{
		EventID: "e-race", RequestID: "req-race", ConsumerID: "alice", Capability: "chat", Cost: 320, FinishedAt: now,
	})
	if _, _, err := proc.ProcessPartition(ctx, []*kgo.Record{recRace}); err != nil {
		t.Fatalf("settler req-race: %v", err)
	}

	status, err := adm.Finalize(ctx, "alice", "req-race", 320, 1000, 100, 80, true)
	if err != nil || status != "tpm_adjusted" {
		t.Fatalf("first late finalize: status=%q (want tpm_adjusted) err=%v", status, err)
	}
	status, err = adm.Finalize(ctx, "alice", "req-race", 320, 1000, 100, 80, true)
	if err != nil || status != "noop" {
		t.Fatalf("second late finalize: status=%q (want noop) err=%v", status, err)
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

	// Case 2: Release-only event clears Redis p:<rid> & pending even when Complete was skipped, without debiting PG wallet.
	resRel, leaseRel, err := adm.Admit(ctx, admission.Request{
		RequestID: "req-release-only", ConsumerID: "alice", SlotKey: "alice", SlotLimit: 4,
		ReserveAmount: 700, EnforceBalance: true,
	})
	if err != nil || !resRel.Allowed {
		t.Fatalf("admit req-release-only: res=%+v err=%v", resRel, err)
	}
	leaseRel.Release()
	// Skip direct Complete/CancelReservation: wal:{alice} still holds p:req-release-only=reserved:700 and pending=700.
	recRel := makeUsageRecord("usage.v1", 0, 2, outbox.UsageEvent{
		EventID: "e-rel", EventType: outbox.UsageEventTypeRelease, RequestID: "req-release-only", ConsumerID: "alice", Capability: "chat", Cost: 0, FinishedAt: now,
	})
	if prefix, pending, err := proc.ProcessPartition(ctx, []*kgo.Record{recRel}); err != nil || prefix != recRel || len(pending) != 0 {
		t.Fatalf("settler release event: prefix=%v pending=%d err=%v", prefix, len(pending), err)
	}
	walMap, _ = rdb.HGetAll(ctx, admission.WalletKey("alice")).Result()
	if walMap["balance"] != "4680" || walMap["version"] != "2" || walMap["pending"] != "0" || walMap["p:req-release-only"] != "" {
		t.Fatalf("release event did not cleanly clear redis pending: %+v", walMap)
	}
	snap, err := wallet.Balance(ctx, db, "alice")
	if err != nil || snap.Balance != 4680 || snap.Version != 2 {
		t.Fatalf("release event mutated PG wallet: %+v err=%v", snap, err)
	}

	// Case 3: Breakpoint #2 (PG commits, Redis repair fails) followed by duplicate delivery where CTE RETURNING is empty.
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
	procBP2 := settle.NewProcessor(db, adm, settle.Config{
		Hooks: settle.Hooks{
			AfterPGCommitBeforeRedis: func(_ context.Context, _ []outbox.UsageEvent) error {
				if failOnce.Swap(false) {
					return bp2Err
				}
				return nil
			},
		},
	}, slog.New(slog.DiscardHandler))

	recBP2 := makeUsageRecord("usage.v1", 0, 3, outbox.UsageEvent{
		EventID: "e-bp2", RequestID: "req-bp2", ConsumerID: "alice", Capability: "chat", Cost: 280, FinishedAt: now,
	})
	prefix, pending, err := procBP2.ProcessPartition(ctx, []*kgo.Record{recBP2})
	if !errors.Is(err, bp2Err) || prefix != nil || len(pending) != 1 {
		t.Fatalf("first attempt at BP2: prefix=%v pending=%d err=%v", prefix, len(pending), err)
	}
	walMap, _ = rdb.HGetAll(ctx, admission.WalletKey("alice")).Result()
	if walMap["balance"] != "4680" || walMap["p:req-bp2"] != "finalized:280" || walMap["pending"] != "280" {
		t.Fatalf("expected stale redis before retry: %+v", walMap)
	}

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

func TestPartitionContiguousPrefixPoisonAndMissingWallet(t *testing.T) {
	db := pgtest.Open(t)
	rdb, _ := redistest.Start(t)
	brokers := kafkatest.Start(t)
	kafkatest.EnsureTopics(t, brokers, map[string]int32{
		"usage.v1":        1,
		"usage.poison.v1": 1,
		"usage.wallet.v1": 1,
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

	admCl, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		t.Fatal(err)
	}
	defer admCl.Close()
	kadmCl := kadm.NewClient(admCl)

	// 1. Middle transient Redis failure commits only contiguous prefix (offset 1), then recovers to 3.
	now := time.Now().UTC()
	msgs := []*kgo.Record{
		makeUsageRecord("usage.v1", 0, 0, outbox.UsageEvent{EventID: "e-c1", RequestID: "r-c1", ConsumerID: "c1", Capability: "chat", Cost: 100, FinishedAt: now}),
		makeUsageRecord("usage.v1", 0, 0, outbox.UsageEvent{EventID: "e-c2", RequestID: "r-c2", ConsumerID: "c2", Capability: "chat", Cost: 200, FinishedAt: now}),
		makeUsageRecord("usage.v1", 0, 0, outbox.UsageEvent{EventID: "e-c3", RequestID: "r-c3", ConsumerID: "c3", Capability: "chat", Cost: 300, FinishedAt: now}),
	}
	if err := prod.ProduceSync(ctx, msgs...).FirstErr(); err != nil {
		t.Fatal(err)
	}

	var failC2 atomic.Bool
	failC2.Store(true)
	transientErr := errors.New("transient redis timeout on c2")

	const group = "capgate-settler-prefix-test"
	settler, err := settle.New(db, adm, settle.Config{
		Kafka:        config.KafkaConfig{Brokers: brokers, UsageTopic: "usage.v1", ProduceTimeout: 5 * time.Second},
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

	fetchedOffsets, err := kadmCl.FetchOffsets(ctx, group)
	if err != nil {
		t.Fatal(err)
	}
	if off0, ok := fetchedOffsets.Lookup("usage.v1", 0); !ok || off0.At != 1 {
		t.Fatalf("committed offset after middle transient failure = %+v (want At=1)", off0)
	}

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
	if off0, ok := fetchedOffsets.Lookup("usage.v1", 0); !ok || off0.At != 3 {
		t.Fatalf("committed offset after recovery = %+v (want At=3)", off0)
	}

	// 2. Poison payload skipped with ERROR log + counter, allowing subsequent valid record to settle idempotently.
	var poisonLogs bytes.Buffer
	poisonMetrics := metrics.New()
	const poisonGroup = "capgate-settler-poison-test"
	badRec := &kgo.Record{Topic: "usage.poison.v1", Key: []byte("bad-key"), Value: []byte("{malformed json")}
	goodRec := makeUsageRecord("usage.poison.v1", 0, 0, outbox.UsageEvent{
		EventID: "e-after-poison", RequestID: "r-after-poison", ConsumerID: "c1", Capability: "chat", Cost: 50, FinishedAt: now,
	})
	if err := prod.ProduceSync(ctx, badRec, goodRec).FirstErr(); err != nil {
		t.Fatal(err)
	}
	poisonSettler, err := settle.New(db, adm, settle.Config{
		Kafka:        config.KafkaConfig{Brokers: brokers, UsageTopic: "usage.poison.v1", ProduceTimeout: 5 * time.Second},
		Group:        poisonGroup,
		BatchSize:    10,
		RetryBackoff: 20 * time.Millisecond,
		Metrics:      poisonMetrics,
	}, slog.New(slog.NewJSONHandler(&poisonLogs, nil)))
	if err != nil {
		t.Fatal(err)
	}
	defer poisonSettler.Close()

	pDeadline := time.Now().Add(10 * time.Second)
	for {
		pCtx, pCancel := context.WithTimeout(ctx, 500*time.Millisecond)
		_, _ = poisonSettler.PollOnce(pCtx)
		pCancel()
		offs, err := kadmCl.FetchOffsets(ctx, poisonGroup)
		if err == nil {
			if off, ok := offs.Lookup("usage.poison.v1", 0); ok && off.At == 2 {
				break
			}
		}
		if time.Now().After(pDeadline) {
			t.Fatalf("timed out waiting for poison+good partition to commit offset 2")
		}
	}
	if !strings.Contains(scrapeMetrics(t, poisonMetrics), `capgate_settle_poison_messages_total{reason="invalid_json"} 1`) {
		t.Fatalf("expected invalid_json poison counter=1:\n%s", scrapeMetrics(t, poisonMetrics))
	}
	if !strings.Contains(poisonLogs.String(), `"level":"ERROR"`) {
		t.Fatalf("expected ERROR log for poison record: %s", poisonLogs.String())
	}
	c1Snap, err := wallet.Balance(ctx, db, "c1")
	if err != nil || c1Snap.Balance != 1850 {
		t.Fatalf("c1 balance after poison skip + valid charge = %+v (want 1850), err=%v", c1Snap, err)
	}

	// 3. missing_wallet blocks partition without advancing offset, then recovers in-place after wallet creation.
	seedConsumerWithWallet(t, db, "p1", "plan1", "missing-w", 0)
	if err := db.Exec(`DELETE FROM capgate.wallets WHERE consumer_id = 'missing-w'`).Error; err != nil {
		t.Fatal(err)
	}
	const missingGroup = "capgate-settler-missing-wallet-test"
	missingRec := makeUsageRecord("usage.wallet.v1", 0, 0, outbox.UsageEvent{
		EventID: "e-missing-w", RequestID: "r-missing-w", ConsumerID: "missing-w", Capability: "chat", Cost: 75, FinishedAt: now,
	})
	afterMissingRec := makeUsageRecord("usage.wallet.v1", 0, 0, outbox.UsageEvent{
		EventID: "e-after-missing", RequestID: "r-after-missing", ConsumerID: "c1", Capability: "chat", Cost: 25, FinishedAt: now,
	})
	if err := prod.ProduceSync(ctx, missingRec, afterMissingRec).FirstErr(); err != nil {
		t.Fatal(err)
	}
	mwSettler, err := settle.New(db, adm, settle.Config{
		Kafka:        config.KafkaConfig{Brokers: brokers, UsageTopic: "usage.wallet.v1", ProduceTimeout: 5 * time.Second},
		Group:        missingGroup,
		BatchSize:    10,
		RetryBackoff: 20 * time.Millisecond,
	}, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	defer mwSettler.Close()

	mwCtx, mwCancel := context.WithTimeout(ctx, 10*time.Second)
	for {
		_, err = mwSettler.PollOnce(mwCtx)
		if errors.Is(err, settle.ErrWalletMismatch) {
			break
		}
		if mwCtx.Err() != nil {
			mwCancel()
			t.Fatalf("timed out waiting for ErrWalletMismatch, last err=%v", err)
		}
	}
	mwCancel()

	mwOffsets, err := kadmCl.FetchOffsets(ctx, missingGroup)
	if err != nil {
		t.Fatal(err)
	}
	if off, exists := mwOffsets.Lookup("usage.wallet.v1", 0); exists && off.At > 0 {
		t.Fatalf("missing_wallet must NOT advance offset: %+v", off)
	}

	// Restore wallet and retry -> commits offset 2 and settles both records!
	if err := db.Exec(`INSERT INTO capgate.wallets (consumer_id, balance) VALUES ('missing-w', 0)`).Error; err != nil {
		t.Fatal(err)
	}
	if _, err := wallet.TopUp(ctx, db, "missing-w", "restore-mw", 200); err != nil {
		t.Fatal(err)
	}
	mwRetryCtx, mwRetryCancel := context.WithTimeout(ctx, 5*time.Second)
	_, mwRetryErr := mwSettler.PollOnce(mwRetryCtx)
	mwRetryCancel()
	if mwRetryErr != nil && !errors.Is(mwRetryErr, context.DeadlineExceeded) {
		t.Fatalf("missing_wallet recovery PollOnce failed: %v", mwRetryErr)
	}
	mwOffsets, err = kadmCl.FetchOffsets(ctx, missingGroup)
	if err != nil {
		t.Fatal(err)
	}
	if off, exists := mwOffsets.Lookup("usage.wallet.v1", 0); !exists || off.At != 2 {
		t.Fatalf("offset after missing_wallet recovery=%+v (want At=2)", off)
	}
	mwSnap, err := wallet.Balance(ctx, db, "missing-w")
	if err != nil || mwSnap.Balance != 125 {
		t.Fatalf("missing-w balance after recovery=%+v (want 125), err=%v", mwSnap, err)
	}

	// 4. PG transient failure (canceled context during ApplyBatchCTE) retains uncommitted prefix
	//    and recovers cleanly on retry without double-debiting; wallet_sync monotonically refreshes stale Redis balance.
	pgRec := makeUsageRecord("usage.v1", 0, 10, outbox.UsageEvent{
		EventID: "e-pg-transient", RequestID: "r-pg-transient", ConsumerID: "c1", Capability: "chat", Cost: 30, FinishedAt: now,
	})
	procPG := settle.NewProcessor(db, adm, settle.Config{}, slog.New(slog.DiscardHandler))
	canceledCtx, cancelNow := context.WithCancel(ctx)
	cancelNow()
	pgPrefix, pgPending, pgErr := procPG.ProcessPartition(canceledCtx, []*kgo.Record{pgRec})
	if pgErr == nil || pgPrefix != nil || len(pgPending) != 1 {
		t.Fatalf("expected transient PG error to retain pending record: prefix=%v pending=%d err=%v", pgPrefix, len(pgPending), pgErr)
	}
	pgPrefix, pgPending, pgErr = procPG.ProcessPartition(ctx, pgPending)
	if pgErr != nil || pgPrefix != pgRec || len(pgPending) != 0 {
		t.Fatalf("PG transient retry failed: prefix=%v pending=%d err=%v", pgPrefix, len(pgPending), pgErr)
	}

	// Seed stale Redis balance for c1, top up PG directly without immediate RefreshBalance,
	// then process wallet_sync event and confirm Redis catches up monotonically.
	if err := rdb.HSet(ctx, admission.WalletKey("c1"), "balance", "100", "version", "1", "pending", "0").Err(); err != nil {
		t.Fatal(err)
	}
	topRes, err := wallet.TopUp(ctx, db, "c1", "topup-sync-test", 500)
	if err != nil {
		t.Fatal(err)
	}
	syncRec := makeUsageRecord("usage.v1", 0, 11, outbox.UsageEvent{
		EventID: "e-wallet-sync", EventType: outbox.UsageEventTypeWalletSync, RequestID: "topup:sync", ConsumerID: "c1", Cost: 0, FinishedAt: now,
	})
	syncPrefix, syncPending, syncErr := procPG.ProcessPartition(ctx, []*kgo.Record{syncRec})
	if syncErr != nil || syncPrefix != syncRec || len(syncPending) != 0 {
		t.Fatalf("wallet_sync ProcessPartition failed: prefix=%v pending=%d err=%v", syncPrefix, len(syncPending), syncErr)
	}
	walBal, _ := rdb.HGet(ctx, admission.WalletKey("c1"), "balance").Result()
	walVer, _ := rdb.HGet(ctx, admission.WalletKey("c1"), "version").Result()
	if walBal != fmt.Sprintf("%d", topRes.Balance) || walVer != fmt.Sprintf("%d", topRes.Version) {
		t.Fatalf("wallet_sync did not refresh Redis wallet: got bal=%s ver=%s, want bal=%d ver=%d", walBal, walVer, topRes.Balance, topRes.Version)
	}
}

func TestSettlerAndRollupConsistentOnMalformedOptionalAIMetrics(t *testing.T) {
	db := pgtest.Open(t)
	ctx := t.Context()

	seedConsumerWithWallet(t, db, "p1", "plan1", "alice", 1_000)

	// Exact same raw JSON carrying valid required billing fields (cost=100) alongside
	// malformed optional observability fields must debit the wallet AND increment usage_daily.
	raw := []byte(`{
		"event_id":"ev-malformed-opt",
		"event_type":"usage",
		"request_id":"req-malformed-opt",
		"consumer_id":"alice",
		"capability":"chat-default",
		"kind":"chat",
		"input_tokens":50,
		"output_tokens":20,
		"cached_tokens":1.5,
		"reasoning_tokens":"bad",
		"rerouted":"yes",
		"first_output_ms":-10,
		"cost":100,
		"finished_at":"2026-12-03T10:00:00Z"
	}`)
	rec := &kgo.Record{Topic: "usage.v1", Partition: 0, Offset: 1, Key: []byte("alice"), Value: raw}

	m := metrics.New()
	settlerProc := settle.NewProcessor(db, nil, settle.Config{Metrics: m}, slog.New(slog.DiscardHandler))
	sPrefix, sPending, sErr := settlerProc.ProcessPartition(ctx, []*kgo.Record{rec})
	if sErr != nil || sPrefix != rec || len(sPending) != 0 {
		t.Fatalf("settler ProcessPartition: prefix=%v pending=%d err=%v", sPrefix, len(sPending), sErr)
	}
	if strings.Contains(scrapeMetrics(t, m), `capgate_settle_poison_messages_total{`) {
		t.Fatalf("valid billed event with bad optional AI fields must not be counted as poison:\n%s", scrapeMetrics(t, m))
	}
	var bal int64
	if err := db.Raw(`SELECT balance FROM capgate.wallets WHERE consumer_id = 'alice'`).Scan(&bal).Error; err != nil {
		t.Fatal(err)
	}
	if bal != 900 {
		t.Fatalf("wallet balance = %d, want 900 (debited 100)", bal)
	}

	rollupProc := rollup.NewProcessor(db, rollup.Config{Group: "capgate-rollup-consistency"}, slog.New(slog.DiscardHandler))
	rPrefix, rPending, rErr := rollupProc.ProcessPartition(ctx, []*kgo.Record{rec})
	if rErr != nil || rPrefix != rec || len(rPending) != 0 {
		t.Fatalf("rollup ProcessPartition: prefix=%v pending=%d err=%v", rPrefix, len(rPending), rErr)
	}
	items, err := rollup.QueryDaily(ctx, db, "alice", "2026-12-03")
	if err != nil || len(items) != 1 {
		t.Fatalf("QueryDaily: items=%+v err=%v", items, err)
	}
	if got := items[0]; got.Calls != 1 || got.Cost != 100 || got.InputTokens != 50 || got.OutputTokens != 20 ||
		got.CachedTokens != 0 || got.ReasoningTokens != 0 || got.ReroutedCalls != 0 ||
		got.FirstOutputMsSum != 0 || got.FirstOutputSamples != 0 {
		t.Fatalf("usage_daily mismatch: %+v", got)
	}

	// Malformed core fields (input_tokens wrong type, finished_at invalid timestamp) must be
	// rejected symmetrically by BOTH settler (poison, no debit) and rollup (skip, no usage_daily).
	badCoreRecords := []*kgo.Record{
		{
			Topic: "usage.v1", Partition: 0, Offset: 2, Key: []byte("alice"),
			Value: []byte(`{"event_id":"ev-bad-in","request_id":"req-bad-in","consumer_id":"alice","capability":"chat-default","input_tokens":"not-int","cost":100,"finished_at":"2026-12-03T11:00:00Z"}`),
		},
		{
			Topic: "usage.v1", Partition: 0, Offset: 3, Key: []byte("alice"),
			Value: []byte(`{"event_id":"ev-bad-ts","request_id":"req-bad-ts","consumer_id":"alice","capability":"chat-default","input_tokens":10,"cost":100,"finished_at":"not-a-timestamp"}`),
		},
	}
	if p, pend, err := settlerProc.ProcessPartition(ctx, badCoreRecords); err != nil || p != badCoreRecords[1] || len(pend) != 0 {
		t.Fatalf("settler bad core records: prefix=%v pending=%d err=%v", p, len(pend), err)
	}
	if p, pend, err := rollupProc.ProcessPartition(ctx, badCoreRecords); err != nil || p != badCoreRecords[1] || len(pend) != 0 {
		t.Fatalf("rollup bad core records: prefix=%v pending=%d err=%v", p, len(pend), err)
	}
	if err := db.Raw(`SELECT balance FROM capgate.wallets WHERE consumer_id = 'alice'`).Scan(&bal).Error; err != nil {
		t.Fatal(err)
	}
	if bal != 900 {
		t.Fatalf("wallet balance changed after malformed core records = %d, want 900", bal)
	}
	itemsAfter, err := rollup.QueryDaily(ctx, db, "alice", "2026-12-03")
	if err != nil || len(itemsAfter) != 1 || itemsAfter[0].Calls != 1 || itemsAfter[0].Cost != 100 {
		t.Fatalf("usage_daily changed after malformed core records: items=%+v err=%v", itemsAfter, err)
	}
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
