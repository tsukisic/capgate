package reconcile_test

import (
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/tsukisic/capgate/internal/admission"
	"github.com/tsukisic/capgate/internal/admission/redistest"
	"github.com/tsukisic/capgate/internal/call"
	"github.com/tsukisic/capgate/internal/config"
	"github.com/tsukisic/capgate/internal/identity"
	"github.com/tsukisic/capgate/internal/ledger"
	"github.com/tsukisic/capgate/internal/metrics"
	"github.com/tsukisic/capgate/internal/outbox"
	"github.com/tsukisic/capgate/internal/pg/pgtest"
	"github.com/tsukisic/capgate/internal/protocol"
	"github.com/tsukisic/capgate/internal/reconcile"
	"github.com/tsukisic/capgate/internal/wallet"
	"gorm.io/gorm"
)

func seedConsumer(t *testing.T, db *gorm.DB, consumerID string, balance int64) {
	t.Helper()
	if err := db.Exec(`INSERT INTO capgate.projects (id, name) VALUES ('p1', 'P1') ON CONFLICT DO NOTHING`).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Exec(`INSERT INTO capgate.plans (id, project_id, name, capabilities, max_concurrency, enforce_balance) VALUES ('plan1', 'p1', 'Plan1', '{}'::jsonb, 4, true) ON CONFLICT DO NOTHING`).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Exec(`INSERT INTO capgate.consumers (id, project_id, plan_id, kind, name) VALUES (?, 'p1', 'plan1', 'end_user', ?) ON CONFLICT DO NOTHING`, consumerID, consumerID).Error; err != nil {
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

func TestReconcileAdvisoryLockPreventsConcurrentScan(t *testing.T) {
	db := pgtest.Open(t)
	ctx := t.Context()
	rec := reconcile.New(db, nil, nil, reconcile.Config{}, slog.New(slog.DiscardHandler))

	sqlDB, err := db.DB()
	if err != nil {
		t.Fatal(err)
	}
	holder, err := sqlDB.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = holder.Close() }()

	var locked bool
	if err := holder.QueryRowContext(ctx, `SELECT pg_try_advisory_lock($1)`, reconcile.AdvisoryLockKey).Scan(&locked); err != nil || !locked {
		t.Fatalf("holder failed to acquire reconcile advisory lock: locked=%t err=%v", locked, err)
	}

	// RunOnce must skip while another worker holds the advisory lock.
	skippedReport, err := rec.RunOnce(ctx)
	if err != nil || !skippedReport.Skipped {
		t.Fatalf("expected skipped report while lock held, got rep=%+v err=%v", skippedReport, err)
	}

	// Read-only Check does not acquire the advisory lock and succeeds.
	checkReport, err := rec.Check(ctx)
	if err != nil || checkReport.Skipped || !checkReport.Clean {
		t.Fatalf("expected clean read-only check while lock held, got rep=%+v err=%v", checkReport, err)
	}

	// Release lock on holder; RunOnce should now execute and cleanly unlock on its own dedicated conn.
	if _, err := holder.ExecContext(ctx, `SELECT pg_advisory_unlock($1)`, reconcile.AdvisoryLockKey); err != nil {
		t.Fatal(err)
	}

	runReport, err := rec.RunOnce(ctx)
	if err != nil || runReport.Skipped || !runReport.Repaired || !runReport.Clean {
		t.Fatalf("expected clean repair run after unlock, got rep=%+v err=%v", runReport, err)
	}

	// Confirm RunOnce unlocked properly by acquiring on holder again.
	if err := holder.QueryRowContext(ctx, `SELECT pg_try_advisory_lock($1)`, reconcile.AdvisoryLockKey).Scan(&locked); err != nil || !locked {
		t.Fatalf("reconcile advisory lock leaked after RunOnce: locked=%t err=%v", locked, err)
	}
	_, _ = holder.ExecContext(ctx, `SELECT pg_advisory_unlock($1)`, reconcile.AdvisoryLockKey)
}

func TestReconcileDetectsInvariantsAndRepairsRedisViaSettleLua(t *testing.T) {
	db := pgtest.Open(t)
	rdb, _ := redistest.Start(t)
	ctx := t.Context()

	seedConsumer(t, db, "alice", 5000)
	seedConsumer(t, db, "bob", 3000)

	log := slog.New(slog.DiscardHandler)
	adm := admission.New(rdb, db, config.RedisConfig{LeaseTTL: 30 * time.Second, RenewInterval: 5 * time.Second}, metrics.New(), log)
	accounting := ledger.New(db)
	pAlice := identity.Principal{ProjectID: "p1", ConsumerID: "alice", CallerID: "alice"}

	// Load both wallets into Redis at version 1.
	if err := adm.LoadWallet(ctx, "alice"); err != nil {
		t.Fatal(err)
	}
	if err := adm.LoadWallet(ctx, "bob"); err != nil {
		t.Fatal(err)
	}

	// 1. Settled charge in PG (wallet_entries exists, wallet version=2, balance=4700),
	//    but Redis wal:{alice} still holds stale p:req-settled and old balance=5000 v1.
	if _, err := wallet.ChargeTx(db, "alice", "req-settled", 300); err != nil {
		t.Fatal(err)
	}
	// 2. Zero-cost terminal request in capgate.requests (rejected, cost=0) with leftover p:req-zero in Redis.
	if err := accounting.StartAdmitting(ctx, call.Call{ID: "req-zero", Protocol: protocol.ProtocolChat, Capability: "chat", ReservedAmount: 100, StartedAt: time.Now()}, pAlice, "", ""); err != nil {
		t.Fatal(err)
	}
	if won, err := accounting.RejectAdmitting(ctx, "req-zero", "test"); err != nil || !won {
		t.Fatalf("reject req-zero: won=%t err=%v", won, err)
	}
	// 3. Running in-flight request in capgate.requests must NOT be deleted by reconcile.
	if err := accounting.Start(ctx, call.Call{ID: "req-running", Protocol: protocol.ProtocolChat, Capability: "chat", ReservedAmount: 200, StartedAt: time.Now()}, pAlice, "", ""); err != nil {
		t.Fatal(err)
	}
	// 4. Unsettled terminal charged request (no wallet_entries row yet) must be counted and NOT deleted.
	if err := db.Exec(`
		INSERT INTO capgate.requests (id, project_id, consumer_id, caller_id, kind, capability, stream, status, reserved_amount, cost, started_at, finished_at)
		VALUES ('req-unsettled', 'p1', 'alice', 'alice', 'chat', 'chat', false, 'ok', 150, 150, now(), now())`).Error; err != nil {
		t.Fatal(err)
	}
	// 5. Put all four pending items + an orphan item into wal:{alice}.
	if err := rdb.HSet(ctx, admission.WalletKey("alice"),
		"p:req-settled", "finalized:300",
		"p:req-zero", "reserved:100",
		"p:req-running", "reserved:200",
		"p:req-unsettled", "finalized:150",
		"p:req-orphan", "reserved:50",
		"pending", "800",
	).Err(); err != nil {
		t.Fatal(err)
	}
	// 6. Top up bob in PG without refreshing Redis -> bob has outdated Redis version (v1 < v2).
	if _, err := wallet.TopUp(ctx, db, "bob", "topup-bob-2", 500); err != nil {
		t.Fatal(err)
	}
	// 7. Create a PG balance discrepancy on bob to verify detection (will fix later).
	if err := db.Exec(`UPDATE capgate.wallets SET balance = balance + 77 WHERE consumer_id = 'bob'`).Error; err != nil {
		t.Fatal(err)
	}
	// 8. Insert 1 unpublished outbox row and 2 DLQ rows (1 unreplayed, 1 replayed).
	if err := outbox.InsertTx(db, "usage.v1", "alice", map[string]any{"event_id": "e1"}); err != nil {
		t.Fatal(err)
	}
	if err := db.Exec(`
		INSERT INTO capgate.dlq_messages (dlq_topic, source_topic, source_partition, source_offset, consumer_group, message_key, payload, reason, replayed_at)
		VALUES
			('usage.v1.dlq', 'usage.v1', 0, 1, 'capgate-settler', 'alice', '{}', 'bad', NULL),
			('usage.v1.dlq', 'usage.v1', 0, 2, 'capgate-settler', 'alice', '{}', 'bad', now())`).Error; err != nil {
		t.Fatal(err)
	}

	var clockMu sync.Mutex
	fakeNow := time.Date(2026, 11, 25, 0, 0, 0, 0, time.UTC)
	nowFn := func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return fakeNow
	}
	advance := func(d time.Duration) {
		clockMu.Lock()
		fakeNow = fakeNow.Add(d)
		clockMu.Unlock()
	}

	rec := reconcile.New(db, rdb, adm, reconcile.Config{
		OrphanGrace: 10 * time.Second,
		Now:         nowFn,
	}, log)

	// Read-only Check detects all issues and does NOT modify Redis.
	checkRep, err := rec.Check(ctx)
	if err != nil {
		t.Fatalf("Check failed: %v", err)
	}
	if checkRep.Clean || checkRep.Repaired ||
		len(checkRep.BalanceDiscrepancies) != 1 ||
		checkRep.BalanceDiscrepancies[0].ConsumerID != "bob" ||
		checkRep.BalanceDiscrepancies[0].Diff != 77 ||
		checkRep.UnsettledTerminalRequests != 1 ||
		checkRep.OutboxBacklog != 1 ||
		checkRep.DLQTotal != 2 ||
		checkRep.DLQUnreplayed != 1 ||
		checkRep.RedisPendingCleaned != 0 ||
		checkRep.RedisPendingRemaining != 5 {
		t.Fatalf("unexpected Check report: %+v", checkRep)
	}

	// First RunOnce repairs req-settled and req-zero, refreshes alice & bob balances,
	// preserves req-running, req-unsettled, and req-orphan (within 10s orphan grace).
	rep1, err := rec.RunOnce(ctx)
	if err != nil {
		t.Fatalf("RunOnce #1 failed: %v", err)
	}
	if rep1.RedisPendingCleaned != 2 || rep1.RedisPendingRemaining != 3 || rep1.RedisBalancesRefreshed != 2 {
		t.Fatalf("unexpected RunOnce #1 report: %+v", rep1)
	}
	aliceWal, err := rdb.HGetAll(ctx, admission.WalletKey("alice")).Result()
	if err != nil {
		t.Fatal(err)
	}
	if aliceWal["balance"] != "4700" || aliceWal["version"] != "2" || aliceWal["pending"] != "400" {
		t.Fatalf("alice redis after RunOnce #1: %+v", aliceWal)
	}
	if _, exists := aliceWal["p:req-settled"]; exists {
		t.Fatalf("p:req-settled was not cleaned: %+v", aliceWal)
	}
	if _, exists := aliceWal["p:req-zero"]; exists {
		t.Fatalf("p:req-zero was not cleaned: %+v", aliceWal)
	}
	if aliceWal["p:req-running"] == "" || aliceWal["p:req-unsettled"] == "" || aliceWal["p:req-orphan"] == "" {
		t.Fatalf("expected active/unsettled/within-grace entries preserved: %+v", aliceWal)
	}
	bobWal, _ := rdb.HGetAll(ctx, admission.WalletKey("bob")).Result()
	if bobWal["version"] != "2" || bobWal["balance"] != "3577" {
		t.Fatalf("bob redis balance not monotonically refreshed: %+v", bobWal)
	}

	// Advance clock past OrphanGrace (10s) -> second RunOnce cleans p:req-orphan.
	advance(11 * time.Second)
	rep2, err := rec.RunOnce(ctx)
	if err != nil {
		t.Fatalf("RunOnce #2 failed: %v", err)
	}
	if rep2.RedisPendingCleaned != 1 || rep2.RedisPendingRemaining != 2 {
		t.Fatalf("expected orphan cleaned on RunOnce #2: %+v", rep2)
	}
	aliceWal, _ = rdb.HGetAll(ctx, admission.WalletKey("alice")).Result()
	if _, exists := aliceWal["p:req-orphan"]; exists || aliceWal["pending"] != "350" {
		t.Fatalf("orphan not cleaned properly: %+v", aliceWal)
	}

	// Resolve remaining discrepancies (bob wallet fix, settle req-unsettled, finish req-running with cost=0, publish outbox).
	if err := db.Exec(`UPDATE capgate.wallets SET balance = balance - 77, version = version + 1 WHERE consumer_id = 'bob'`).Error; err != nil {
		t.Fatal(err)
	}
	if _, err := wallet.ChargeTx(db, "alice", "req-unsettled", 150); err != nil {
		t.Fatal(err)
	}
	if err := db.Exec(`UPDATE capgate.requests SET status = 'ok', cost = 0, finished_at = now() WHERE id = 'req-running'`).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Exec(`UPDATE capgate.outbox SET published_at = now() WHERE published_at IS NULL`).Error; err != nil {
		t.Fatal(err)
	}

	rep3, err := rec.RunOnce(ctx)
	if err != nil {
		t.Fatalf("RunOnce #3 failed: %v", err)
	}
	if !rep3.Clean || len(rep3.BalanceDiscrepancies) != 0 || rep3.UnsettledTerminalRequests != 0 ||
		rep3.OutboxBacklog != 0 || rep3.RedisPendingCleaned != 2 || rep3.RedisPendingRemaining != 0 {
		t.Fatalf("expected completely clean report on RunOnce #3, got %+v", rep3)
	}
	aliceWal, _ = rdb.HGetAll(ctx, admission.WalletKey("alice")).Result()
	if aliceWal["balance"] != "4550" || aliceWal["version"] != "3" || aliceWal["pending"] != "0" {
		t.Fatalf("alice final redis wallet mismatch: %+v", aliceWal)
	}
}
