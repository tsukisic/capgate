package admission_test

import (
	"context"
	"errors"
	"log/slog"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/tsukisic/capgate/internal/admission"
	"github.com/tsukisic/capgate/internal/admission/redistest"
	"github.com/tsukisic/capgate/internal/call"
	"github.com/tsukisic/capgate/internal/config"
	"github.com/tsukisic/capgate/internal/identity"
	"github.com/tsukisic/capgate/internal/ledger"
	"github.com/tsukisic/capgate/internal/metrics"
	"github.com/tsukisic/capgate/internal/pg/pgtest"
	"github.com/tsukisic/capgate/internal/pricing"
	"github.com/tsukisic/capgate/internal/protocol"
	"github.com/tsukisic/capgate/internal/wallet"
	"gorm.io/gorm"
)

func TestLuaAdmitAtomicityIdempotencyAndLimits(t *testing.T) {
	rdb, _ := redistest.Start(t)
	db := pgtest.Open(t)
	ctx := t.Context()

	db.Exec(`INSERT INTO capgate.projects (id, name) VALUES ('p1', 'P1')`)
	db.Exec(`INSERT INTO capgate.plans (id, project_id, name, capabilities, max_concurrency, tpm, enforce_balance)
		VALUES ('plan1', 'p1', 'Plan', '{"chat":{}}'::jsonb, 2, 100, true)`)
	db.Exec(`INSERT INTO capgate.consumers (id, project_id, plan_id, kind, name) VALUES ('c1', 'p1', 'plan1', 'end_user', 'C1')`)
	db.Exec(`INSERT INTO capgate.wallets (consumer_id, balance, version) VALUES ('c1', 500, 1)`)

	cfg := config.RedisConfig{
		LeaseTTL:          2 * time.Second,
		RenewInterval:     500 * time.Millisecond,
		WriteTimeout:      2 * time.Second,
		PGFallbackTimeout: 2 * time.Second,
	}
	adm := admission.New(rdb, db, cfg, metrics.New(), slog.New(slog.DiscardHandler))

	// 1. Cold wallet triggers load_wallet.lua automatically and admits req-1.
	res, lease1, err := adm.Admit(ctx, admission.Request{
		RequestID:      "req-1",
		ConsumerID:     "c1",
		SlotKey:        "c1",
		SlotLimit:      2,
		TPM:            100,
		EstTokens:      60,
		ReserveAmount:  300,
		EnforceBalance: true,
	})
	if err != nil || !res.Allowed || lease1 == nil {
		t.Fatalf("req-1 admit: res=%+v err=%v", res, err)
	}
	defer lease1.Release()

	// 2. Idempotent retry with same request_id must NOT double-deduct TPM or pending.
	resDup, leaseDup, err := adm.Admit(ctx, admission.Request{
		RequestID:      "req-1",
		ConsumerID:     "c1",
		SlotKey:        "c1",
		SlotLimit:      2,
		TPM:            100,
		EstTokens:      60,
		ReserveAmount:  300,
		EnforceBalance: true,
	})
	if err != nil || !resDup.Allowed || leaseDup == nil {
		t.Fatalf("req-1 idempotent retry: res=%+v err=%v", resDup, err)
	}
	// Do not release leaseDup until end so lease1 stays active; check pending is still 300.
	pendingStr, err := rdb.HGet(ctx, admission.WalletKey("c1"), "pending").Result()
	if err != nil || pendingStr != "300" {
		t.Fatalf("pending after idempotent retry = %q, err=%v (want 300)", pendingStr, err)
	}

	// 3. Rejection at balance step leaves NO partial lease or TPM deduction!
	// Remaining balance = 500 - 300 = 200; requesting 250 must fail insufficient_balance
	// without consuming the 2nd concurrency slot or the remaining ~40 TPM tokens.
	tokensBefore, err := rdb.HGet(ctx, admission.RateLimitKey("c1"), "tokens").Result()
	if err != nil {
		t.Fatal(err)
	}
	resBal, leaseBal, err := adm.Admit(ctx, admission.Request{
		RequestID:      "req-too-expensive",
		ConsumerID:     "c1",
		SlotKey:        "c1",
		SlotLimit:      2,
		TPM:            100,
		EstTokens:      30,
		ReserveAmount:  250,
		EnforceBalance: true,
	})
	if err != nil || resBal.Allowed || resBal.Reason != admission.ReasonInsufficientBalance || leaseBal != nil {
		t.Fatalf("expected insufficient_balance, got res=%+v err=%v", resBal, err)
	}
	if card, _ := rdb.ZCard(ctx, admission.ConsumerLeaseKey("c1")).Result(); card != 1 {
		t.Fatalf("lease ZCARD after balance rejection = %d, want 1", card)
	}
	if exists, _ := rdb.HExists(ctx, admission.WalletKey("c1"), "p:req-too-expensive").Result(); exists {
		t.Fatal("rejected request left p:<rid> in wallet hash")
	}
	tokensAfter, _ := rdb.HGet(ctx, admission.RateLimitKey("c1"), "tokens").Result()
	if tokensAfter != tokensBefore {
		t.Fatalf("TPM tokens changed on balance rejection: before=%s after=%s", tokensBefore, tokensAfter)
	}

	// 4. TPM rejection returns wait_ms > 0 and RetryAfterSeconds >= 1 without leaking lease.
	resTPM, leaseTPM, err := adm.Admit(ctx, admission.Request{
		RequestID:      "req-tpm",
		ConsumerID:     "c1",
		SlotKey:        "c1",
		SlotLimit:      2,
		TPM:            100,
		EstTokens:      80,
		ReserveAmount:  100,
		EnforceBalance: true,
	})
	if err != nil || resTPM.Allowed || resTPM.Reason != admission.ReasonTPMExceeded || resTPM.RetryAfterMs <= 0 || resTPM.RetryAfterSeconds() < 1 || leaseTPM != nil {
		t.Fatalf("expected tpm_exceeded with positive retry-after, got res=%+v err=%v", resTPM, err)
	}
	if card, _ := rdb.ZCard(ctx, admission.ConsumerLeaseKey("c1")).Result(); card != 1 {
		t.Fatalf("lease ZCARD after TPM rejection = %d, want 1", card)
	}

	// 5. Second valid request succeeds and fills concurrency=2; third is rejected with consumer_concurrency.
	res2, lease2, err := adm.Admit(ctx, admission.Request{
		RequestID:      "req-2",
		ConsumerID:     "c1",
		SlotKey:        "c1",
		SlotLimit:      2,
		TPM:            100,
		EstTokens:      20,
		ReserveAmount:  150,
		EnforceBalance: true,
	})
	if err != nil || !res2.Allowed || lease2 == nil {
		t.Fatalf("req-2 admit: res=%+v err=%v", res2, err)
	}
	defer lease2.Release()

	res3, lease3, err := adm.Admit(ctx, admission.Request{
		RequestID:      "req-3",
		ConsumerID:     "c1",
		SlotKey:        "c1",
		SlotLimit:      2,
		TPM:            100,
		EstTokens:      5,
		ReserveAmount:  10,
		EnforceBalance: true,
	})
	if err != nil || res3.Allowed || res3.Reason != admission.ReasonConsumerConcurrency || lease3 != nil {
		t.Fatalf("expected consumer_concurrency, got res=%+v err=%v", res3, err)
	}

	// 6. Safe integer upper bound (> 2^53-1) rejected before Redis call.
	if _, _, err := adm.Admit(ctx, admission.Request{
		RequestID:     "req-big",
		ConsumerID:    "c1",
		SlotKey:       "c1",
		SlotLimit:     2,
		ReserveAmount: pricing.MaxSafeAmount + 1,
	}); err == nil {
		t.Fatal("expected error for reserve > MaxSafeAmount")
	}

	leaseDup.Release()
}

func TestLuaRenewNeverResurrectsExpiredAndReleaseOnlyOwnMember(t *testing.T) {
	rdb, _ := redistest.Start(t)
	ctx := t.Context()

	cfg := config.RedisConfig{
		LeaseTTL:      500 * time.Millisecond,
		RenewInterval: 150 * time.Millisecond,
		WriteTimeout:  2 * time.Second,
	}
	adm := admission.New(rdb, nil, cfg, metrics.New(), slog.New(slog.DiscardHandler))
	key := admission.UpstreamLeaseKey("up-1")

	// Acquire two leases with limit 2.
	ok, err := adm.AcquireLease(ctx, key, "lease-a", 2)
	if err != nil || !ok {
		t.Fatalf("acquire lease-a: ok=%t err=%v", ok, err)
	}
	ok, err = adm.AcquireLease(ctx, key, "lease-b", 2)
	if err != nil || !ok {
		t.Fatalf("acquire lease-b: ok=%t err=%v", ok, err)
	}
	// Third lease rejected at limit 2.
	ok, err = adm.AcquireLease(ctx, key, "lease-c", 2)
	if err != nil || ok {
		t.Fatalf("acquire lease-c should fail at capacity: ok=%t err=%v", ok, err)
	}

	// Active lease renews successfully.
	alive, err := adm.RenewLease(ctx, key, "lease-a")
	if err != nil || !alive {
		t.Fatalf("active renew failed: alive=%t err=%v", alive, err)
	}

	// Manually backdate lease-a's score into the past (expired) WITHOUT deleting it from the ZSET.
	pastMs := float64(time.Now().Add(-5 * time.Second).UnixMilli())
	if err := rdb.ZAdd(ctx, key, redis.Z{Score: pastMs, Member: "lease-a"}).Err(); err != nil {
		t.Fatal(err)
	}

	// renew.lua MUST return false (0) and MUST NOT resurrect lease-a's score!
	alive, err = adm.RenewLease(ctx, key, "lease-a")
	if err != nil || alive {
		t.Fatalf("expired lease must not be resurrected: alive=%t err=%v", alive, err)
	}
	scoreAfter, err := rdb.ZScore(ctx, key, "lease-a").Result()
	if err != nil || scoreAfter != pastMs {
		t.Fatalf("expired lease score mutated: got %f want %f err=%v", scoreAfter, pastMs, err)
	}

	// Missing lease also returns false.
	alive, err = adm.RenewLease(ctx, key, "lease-missing")
	if err != nil || alive {
		t.Fatalf("missing lease must return false: alive=%t err=%v", alive, err)
	}

	// release.lua removes only lease-a, keeping lease-b intact.
	if err := adm.ReleaseLease(ctx, key, "lease-a"); err != nil {
		t.Fatal(err)
	}
	if _, err := rdb.ZScore(ctx, key, "lease-a").Result(); !errors.Is(err, redis.Nil) {
		t.Fatalf("lease-a should be removed, err=%v", err)
	}
	if _, err := rdb.ZScore(ctx, key, "lease-b").Result(); err != nil {
		t.Fatalf("lease-b must remain untouched, err=%v", err)
	}
}

func TestLuaFinalizeUnidirectionalAndSettleMonotonic(t *testing.T) {
	rdb, _ := redistest.Start(t)
	ctx := t.Context()

	cfg := config.RedisConfig{LeaseTTL: 5 * time.Second, RenewInterval: time.Second, WriteTimeout: 2 * time.Second}
	adm := admission.New(rdb, nil, cfg, metrics.New(), slog.New(slog.DiscardHandler))
	walKey := admission.WalletKey("c-fin")
	rlKey := admission.RateLimitKey("c-fin")

	// Seed warm wallet with balance=10000, version=5, and two concurrent reservations.
	if err := rdb.HSet(ctx, walKey,
		"balance", "10000",
		"version", "5",
		"pending", "1500",
		"p:r1", "reserved:1000",
		"p:r2", "reserved:500",
	).Err(); err != nil {
		t.Fatal(err)
	}
	// Seed TPM bucket with 400 tokens remaining out of 1000 (after r1 estimated 600).
	nowMs := time.Now().UnixMilli()
	if err := rdb.HSet(ctx, rlKey, "tokens", "400", "ts", strconv.FormatInt(nowMs, 10)).Err(); err != nil {
		t.Fatal(err)
	}

	// 1. First finalize on r1: transitions reserved:1000 -> finalized:200, pending 1500 -> 700,
	// refunds TPM (actual 100 vs est 600 -> +500 tokens, ~900).
	st, err := adm.Finalize(ctx, "c-fin", "r1", 200, 1000, 600, 100, true)
	if err != nil || st != "finalized" {
		t.Fatalf("first finalize: st=%q err=%v", st, err)
	}
	if v, _ := rdb.HGet(ctx, walKey, "p:r1").Result(); v != "finalized:200" {
		t.Fatalf("p:r1 = %q, want finalized:200", v)
	}
	if v, _ := rdb.HGet(ctx, walKey, "pending").Result(); v != "700" {
		t.Fatalf("pending = %q, want 700", v)
	}
	tokensAfter1Str, _ := rdb.HGet(ctx, rlKey, "tokens").Result()
	tokensAfter1, _ := strconv.ParseFloat(tokensAfter1Str, 64)
	if tokensAfter1 < 895 || tokensAfter1 > 920 {
		t.Fatalf("tokens after first finalize = %f, want ~900", tokensAfter1)
	}

	// 2. Duplicate finalize on already-finalized r1 MUST be noop (no second TPM adjustment!).
	st, err = adm.Finalize(ctx, "c-fin", "r1", 50, 1000, 600, 100, true)
	if err != nil || st != "noop" {
		t.Fatalf("duplicate finalize: st=%q err=%v", st, err)
	}
	if v, _ := rdb.HGet(ctx, walKey, "p:r1").Result(); v != "finalized:200" {
		t.Fatalf("p:r1 mutated on duplicate finalize: %q", v)
	}
	tokensAfter2Str, _ := rdb.HGet(ctx, rlKey, "tokens").Result()
	if tokensAfter2Str != tokensAfter1Str {
		t.Fatalf("TPM adjusted twice on duplicate finalize: %s -> %s", tokensAfter1Str, tokensAfter2Str)
	}

	// 3. Settle r1 with newer version 6 -> deletes p:r1, decrements pending 700 -> 500,
	// updates balance=9800, version=6, and PRESERVES concurrent p:r2!
	if err := adm.Settle(ctx, "c-fin", []string{"r1"}, 9800, 6); err != nil {
		t.Fatal(err)
	}
	if exists, _ := rdb.HExists(ctx, walKey, "p:r1").Result(); exists {
		t.Fatal("p:r1 should be deleted after settle")
	}
	if v, _ := rdb.HGet(ctx, walKey, "p:r2").Result(); v != "reserved:500" {
		t.Fatalf("concurrent p:r2 corrupted: %q", v)
	}
	if v, _ := rdb.HGet(ctx, walKey, "pending").Result(); v != "500" {
		t.Fatalf("pending after settle r1 = %q, want 500", v)
	}
	if b, _ := rdb.HGet(ctx, walKey, "balance").Result(); b != "9800" {
		t.Fatalf("balance = %q, want 9800", b)
	}
	if ver, _ := rdb.HGet(ctx, walKey, "version").Result(); ver != "6" {
		t.Fatalf("version = %q, want 6", ver)
	}

	// 4. Late finalize on ALREADY SETTLED (deleted) r1 MUST be noop and NEVER resurrect p:r1!
	st, err = adm.Finalize(ctx, "c-fin", "r1", 200, 1000, 600, 100, true)
	if err != nil || st != "noop" {
		t.Fatalf("late finalize after settle: st=%q err=%v", st, err)
	}
	if exists, _ := rdb.HExists(ctx, walKey, "p:r1").Result(); exists {
		t.Fatal("late finalize resurrected settled p:r1!")
	}
	if v, _ := rdb.HGet(ctx, walKey, "pending").Result(); v != "500" {
		t.Fatalf("pending mutated by late finalize: %q", v)
	}

	// 5. Out-of-order settle with STALE version 4 must NOT downgrade balance/version,
	// while still clearing r2.
	if err := adm.Settle(ctx, "c-fin", []string{"r2"}, 5000, 4); err != nil {
		t.Fatal(err)
	}
	if exists, _ := rdb.HExists(ctx, walKey, "p:r2").Result(); exists {
		t.Fatal("p:r2 should be deleted")
	}
	if v, _ := rdb.HGet(ctx, walKey, "pending").Result(); v != "0" {
		t.Fatalf("pending after settle r2 = %q, want 0", v)
	}
	if b, _ := rdb.HGet(ctx, walKey, "balance").Result(); b != "9800" {
		t.Fatalf("stale version overwrote balance: %q", b)
	}
	if ver, _ := rdb.HGet(ctx, walKey, "version").Result(); ver != "6" {
		t.Fatalf("stale version overwrote version: %q", ver)
	}

	// 6. Cold-state RefreshBalance (no balance field in wal:{cold}) must NOT fabricate a snapshot.
	if err := adm.RefreshBalance(ctx, "c-cold", 50000, 2); err != nil {
		t.Fatal(err)
	}
	if exists, _ := rdb.HExists(ctx, admission.WalletKey("c-cold"), "balance").Result(); exists {
		t.Fatal("RefreshBalance should not fabricate balance in unloaded wallet")
	}
}

func TestConcurrentColdLoadSnapshotAndNonOverwrite(t *testing.T) {
	rdb, _ := redistest.Start(t)
	db := pgtest.Open(t)
	ctx := t.Context()

	db.Exec(`INSERT INTO capgate.projects (id, name) VALUES ('p1', 'P1')`)
	db.Exec(`INSERT INTO capgate.plans (id, project_id, name, capabilities, max_concurrency, enforce_balance)
		VALUES ('plan1', 'p1', 'Plan', '{"chat":{}}'::jsonb, 4, true)`)
	db.Exec(`INSERT INTO capgate.consumers (id, project_id, plan_id, kind, name) VALUES ('alice', 'p1', 'plan1', 'end_user', 'Alice')`)
	db.Exec(`INSERT INTO capgate.wallets (consumer_id, balance, version) VALUES ('alice', 0, 0)`)

	// Top up to 10000 (version=1), then record one settled charge of 800 (balance=9200, version=2).
	if _, err := wallet.TopUp(ctx, db, "alice", "seed-topup", 10000); err != nil {
		t.Fatal(err)
	}
	accounting := ledger.New(db)
	p := identity.Principal{ProjectID: "p1", ConsumerID: "alice", CallerID: "alice", Kind: identity.KindEndUser}
	now := time.Now()

	// 1. admitting row (reserved=5000) -> MUST be excluded from cold load!
	if err := accounting.StartAdmitting(ctx, call.Call{
		ID: "req-admitting", Protocol: protocol.ProtocolChat, Capability: "chat", ReservedAmount: 5000, StartedAt: now,
	}, p, "c", "t"); err != nil {
		t.Fatal(err)
	}

	// 2. running row (reserved=1200) -> MUST be included as reserved:1200!
	if err := accounting.StartAdmitting(ctx, call.Call{
		ID: "req-running", Protocol: protocol.ProtocolChat, Capability: "chat", ReservedAmount: 1200, StartedAt: now,
	}, p, "c", "t"); err != nil {
		t.Fatal(err)
	}
	if won, err := accounting.PromoteToRunning(ctx, "req-running"); err != nil || !won {
		t.Fatalf("promote req-running: won=%t err=%v", won, err)
	}

	// 3. terminal row WITH wallet_entries (cost=800) -> MUST be excluded!
	if err := accounting.Start(ctx, call.Call{
		ID: "req-settled", Protocol: protocol.ProtocolChat, Capability: "chat", ReservedAmount: 800, StartedAt: now,
	}, p, "c", "t"); err != nil {
		t.Fatal(err)
	}
	accounting.SetSettlementHook(func(tx *gorm.DB, ev ledger.SettlementEvent) error {
		_, err := wallet.ChargeTx(tx, ev.ConsumerID, ev.RequestID, ev.Cost)
		return err
	})
	if err := accounting.Finish(call.Call{ID: "req-settled", StartedAt: now}, call.Outcome{
		Status:   call.StatusSucceeded,
		EndedAt:  now.Add(time.Millisecond),
		Attempts: []call.Attempt{{Upstream: "u", Model: "m", Protocol: protocol.ProtocolChat, Status: call.StatusSucceeded, StartedAt: now, EndedAt: now.Add(time.Millisecond)}},
	}, pricing.NewSnapshot(pricing.Rates{Currency: "CNY", PerCall: 800})); err != nil {
		t.Fatal(err)
	}

	// 4. terminal row WITHOUT wallet_entries (cost=300, simulating 1.2b Kafka outage) -> MUST be included as finalized:300!
	accounting.SetSettlementHook(nil)
	if err := accounting.Start(ctx, call.Call{
		ID: "req-unsettled", Protocol: protocol.ProtocolChat, Capability: "chat", ReservedAmount: 500, StartedAt: now,
	}, p, "c", "t"); err != nil {
		t.Fatal(err)
	}
	if err := accounting.Finish(call.Call{ID: "req-unsettled", StartedAt: now}, call.Outcome{
		Status:   call.StatusSucceeded,
		EndedAt:  now.Add(time.Millisecond),
		Attempts: []call.Attempt{{Upstream: "u", Model: "m", Protocol: protocol.ProtocolChat, Status: call.StatusSucceeded, StartedAt: now, EndedAt: now.Add(time.Millisecond)}},
	}, pricing.NewSnapshot(pricing.Rates{Currency: "CNY", PerCall: 300})); err != nil {
		t.Fatal(err)
	}

	// Pre-populate a concurrent p:<rid> in Redis (without balance field) to verify load_wallet.lua
	// never overwrites existing concurrent entries AND includes them in total pending.
	walKey := admission.WalletKey("alice")
	if err := rdb.HSet(ctx, walKey, "p:req-concurrent", "reserved:400", "p:req-running", "reserved:9999").Err(); err != nil {
		t.Fatal(err)
	}

	cfg := config.RedisConfig{LeaseTTL: 5 * time.Second, RenewInterval: time.Second, WriteTimeout: 2 * time.Second, PGFallbackTimeout: 2 * time.Second}
	adm := admission.New(rdb, db, cfg, metrics.New(), slog.New(slog.DiscardHandler))

	// Concurrently fire 16 cold-load calls (coalesced via singleflight).
	const workers = 16
	start := make(chan struct{})
	errs := make([]error, workers)
	var wg sync.WaitGroup
	for i := range workers {
		wg.Go(func() {
			<-start
			errs[i] = adm.LoadWallet(ctx, "alice")
		})
	}
	close(start)
	wg.Wait()
	for i, err := range errs {
		if err != nil {
			t.Fatalf("worker %d cold load error: %v", i, err)
		}
	}

	fields, err := rdb.HGetAll(ctx, walKey).Result()
	if err != nil {
		t.Fatal(err)
	}
	if fields["balance"] != "9200" || fields["version"] != "2" {
		t.Fatalf("wallet balance/version mismatch: %+v", fields)
	}
	// Pre-existing p:req-running MUST NOT be overwritten by PG snapshot's 1200!
	if fields["p:req-running"] != "reserved:9999" {
		t.Fatalf("load_wallet overwrote existing p:req-running: %q", fields["p:req-running"])
	}
	if fields["p:req-concurrent"] != "reserved:400" {
		t.Fatalf("load_wallet lost concurrent p:req-concurrent: %q", fields["p:req-concurrent"])
	}
	if fields["p:req-unsettled"] != "finalized:300" {
		t.Fatalf("load_wallet missing unsettled terminal cost: %q", fields["p:req-unsettled"])
	}
	if _, ok := fields["p:req-admitting"]; ok {
		t.Fatal("load_wallet must exclude admitting rows")
	}
	if _, ok := fields["p:req-settled"]; ok {
		t.Fatal("load_wallet must exclude already-settled rows")
	}
	// pending = 9999 + 400 + 300 = 10699.
	if fields["pending"] != "10699" {
		t.Fatalf("pending = %q, want 10699 (fields=%+v)", fields["pending"], fields)
	}

	// Second call to LoadWallet after balance exists is a safe noop (already_loaded).
	if err := adm.LoadWallet(ctx, "alice"); err != nil {
		t.Fatalf("second cold load: %v", err)
	}
}

func TestLeaseRenewalCancelsWithErrLeaseLostOnExternalDeletion(t *testing.T) {
	rdb, _ := redistest.Start(t)
	ctx := t.Context()

	cfg := config.RedisConfig{
		LeaseTTL:      600 * time.Millisecond,
		RenewInterval: 100 * time.Millisecond,
		WriteTimeout:  2 * time.Second,
	}
	adm := admission.New(rdb, nil, cfg, metrics.New(), slog.New(slog.DiscardHandler))

	res, lease, err := adm.Admit(ctx, admission.Request{
		RequestID:  "req-lease-loss",
		ConsumerID: "c-loss",
		SlotKey:    "c-loss",
		SlotLimit:  1,
	})
	if err != nil || !res.Allowed || lease == nil {
		t.Fatalf("admit: res=%+v err=%v", res, err)
	}
	defer lease.Release()

	// Wait past one renewal cycle; lease must stay alive.
	time.Sleep(250 * time.Millisecond)
	if lease.Context().Err() != nil {
		t.Fatalf("lease canceled prematurely: %v", context.Cause(lease.Context()))
	}

	// Externally delete the lease member from Redis -> next renew detects loss and cancels with ErrLeaseLost.
	if err := rdb.ZRem(ctx, admission.ConsumerLeaseKey("c-loss"), "req-lease-loss").Err(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-lease.Context().Done():
		if !errors.Is(context.Cause(lease.Context()), call.ErrLeaseLost) {
			t.Fatalf("cause = %v, want call.ErrLeaseLost", context.Cause(lease.Context()))
		}
	case <-time.After(2 * time.Second):
		t.Fatal("lease context was not canceled after external deletion")
	}
}

func TestPlanCompletionTruthTable(t *testing.T) {
	for _, tc := range []struct {
		name   string
		params admission.CompleteParams
		want   admission.CompletionPlan
	}{
		{
			name: "positive_cost_finalize_only",
			params: admission.CompleteParams{
				RequestID: "r1", ReservedAmount: 500, ActualCost: 200,
			},
			want: admission.CompletionPlan{
				RunFinalize: true, HadReserve: true, RunSettle: false,
			},
		},
		{
			name: "zero_cost_clears_reservation",
			params: admission.CompleteParams{
				RequestID: "r2", ReservedAmount: 500, ActualCost: 0,
			},
			want: admission.CompletionPlan{
				RunFinalize: true, HadReserve: true, RunSettle: true,
				SettleRIDs: []string{"r2"},
			},
		},
		{
			name: "no_reserve_with_tpm_and_known_tokens",
			params: admission.CompleteParams{
				RequestID: "r3", ReservedAmount: 0, TPM: 1000, ActualTokens: 50,
				ActualCost: 10,
			},
			want: admission.CompletionPlan{
				RunFinalize: true, HadReserve: false, RunSettle: false,
			},
		},
		{
			name: "no_reserve_unknown_tokens_noop",
			params: admission.CompleteParams{
				RequestID: "r4", ReservedAmount: 0, TPM: 1000, ActualTokens: -1,
			},
			want: admission.CompletionPlan{},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := admission.PlanCompletion(tc.params)
			if got.RunFinalize != tc.want.RunFinalize ||
				got.HadReserve != tc.want.HadReserve ||
				got.RunSettle != tc.want.RunSettle ||
				len(got.SettleRIDs) != len(tc.want.SettleRIDs) ||
				(len(got.SettleRIDs) == 1 && got.SettleRIDs[0] != tc.want.SettleRIDs[0]) {
				t.Fatalf("PlanCompletion(%+v) = %+v, want %+v", tc.params, got, tc.want)
			}
		})
	}
}

func TestCompleteAttemptsSettleAfterFinalizeFailure(t *testing.T) {
	rdb, _ := redistest.Start(t)
	ctx := t.Context()

	adm := admission.New(rdb, nil, config.RedisConfig{WriteTimeout: 2 * time.Second}, metrics.New(), slog.New(slog.DiscardHandler))
	cid := "c-finalize-err"
	rid := "req-fin-err"

	// Seed wallet hash with a reserved entry and corrupt the rate-limit key type so finalize.lua fails
	// on its TPM adjustment while settle.lua can still clean up the reserved: entry in wal:{cid}.
	if err := rdb.HSet(ctx, admission.WalletKey(cid),
		"balance", 1000,
		"version", 1,
		"pending", 500,
		"p:"+rid, "reserved:500",
	).Err(); err != nil {
		t.Fatal(err)
	}
	if err := rdb.Set(ctx, admission.RateLimitKey(cid), "wrong-type-string", 0).Err(); err != nil {
		t.Fatal(err)
	}

	err := adm.Complete(ctx, admission.CompleteParams{
		ConsumerID:      cid,
		RequestID:       rid,
		ReservedAmount:  500,
		ActualCost:      0,
		TPM:             1000,
		EstimatedTokens: 100,
		ActualTokens:    50,
	})
	if err == nil {
		t.Fatal("expected Finalize error to be returned via errors.Join")
	}

	// Verify Settle still ran after Finalize failed: p:<rid> removed, pending=0, balance/version untouched.
	fields, hErr := rdb.HGetAll(ctx, admission.WalletKey(cid)).Result()
	if hErr != nil {
		t.Fatal(hErr)
	}
	if _, exists := fields["p:"+rid]; exists {
		t.Fatalf("expected settle.lua to remove reserved entry p:%s after finalize error, fields=%+v", rid, fields)
	}
	if fields["pending"] != "0" || fields["balance"] != "1000" || fields["version"] != "1" {
		t.Fatalf("expected wallet settled to pending=0 balance=1000 version=1, got %+v", fields)
	}
}

func TestSettledTombstoneAndIndependentTPMAdjustment(t *testing.T) {
	rdb, _ := redistest.Start(t)
	db := pgtest.Open(t)
	ctx := t.Context()

	cfg := config.RedisConfig{LeaseTTL: 5 * time.Second, RenewInterval: time.Second, WriteTimeout: 2 * time.Second, PGFallbackTimeout: 5 * time.Second}
	adm := admission.New(rdb, db, cfg, metrics.New(), slog.New(slog.DiscardHandler))

	// 1. Release-before-Admit: once settle.lua records a tombstone for rid, a delayed Admit
	//    must be rejected with ReasonAlreadySettled and leave no p:<rid> or pending.
	cid := "c-tomb"
	if err := rdb.HSet(ctx, admission.WalletKey(cid), "balance", "5000", "version", "1", "pending", "0").Err(); err != nil {
		t.Fatal(err)
	}
	if err := adm.Settle(ctx, cid, []string{"req-early-rel"}, 0, 0); err != nil {
		t.Fatal(err)
	}
	res, lease, err := adm.Admit(ctx, admission.Request{
		RequestID:      "req-early-rel",
		ConsumerID:     cid,
		SlotKey:        cid,
		SlotLimit:      4,
		ReserveAmount:  500,
		EnforceBalance: true,
	})
	if err != nil || res.Allowed || res.Reason != admission.ReasonAlreadySettled || lease != nil {
		t.Fatalf("expected ReasonAlreadySettled, got res=%+v lease=%v err=%v", res, lease, err)
	}
	if exists, _ := rdb.HExists(ctx, admission.WalletKey(cid), "p:req-early-rel").Result(); exists {
		t.Fatal("delayed Admit wrote p:req-early-rel despite settled tombstone")
	}
	if pend, _ := rdb.HGet(ctx, admission.WalletKey(cid), "pending").Result(); pend != "0" {
		t.Fatalf("pending mutated after already_settled reject: %q", pend)
	}

	// 2. Cold-load race: PG still holds stale running request r-cold-stale and older (1000, v1),
	//    while settle.lua already settled r-cold-stale to (700, v2) before wal:{cid} existed.
	//    LoadWallet must skip p:r-cold-stale and install the newer (700, v2) watermark.
	coldCID := "c-cold-race"
	for _, q := range []string{
		`INSERT INTO capgate.projects (id, name) VALUES ('p-tomb', 'P') ON CONFLICT DO NOTHING`,
		`INSERT INTO capgate.plans (id, project_id, name, capabilities, max_concurrency, enforce_balance) VALUES ('plan-tomb', 'p-tomb', 'Plan', '{}'::jsonb, 4, true) ON CONFLICT DO NOTHING`,
		`INSERT INTO capgate.consumers (id, project_id, plan_id, kind, name) VALUES ('c-cold-race', 'p-tomb', 'plan-tomb', 'end_user', 'Cold')`,
		`INSERT INTO capgate.wallets (consumer_id, balance, version) VALUES ('c-cold-race', 1000, 1)`,
		`INSERT INTO capgate.requests (id, project_id, consumer_id, caller_id, kind, capability, status, reserved_amount, started_at) VALUES ('r-cold-stale', 'p-tomb', 'c-cold-race', 'c-cold-race', 'chat', 'chat-default', 'running', 300, now())`,
	} {
		if err := db.Exec(q).Error; err != nil {
			t.Fatalf("seed cold race %q: %v", q, err)
		}
	}
	if err := adm.Settle(ctx, coldCID, []string{"r-cold-stale"}, 700, 2); err != nil {
		t.Fatal(err)
	}
	if err := adm.LoadWallet(ctx, coldCID); err != nil {
		t.Fatal(err)
	}
	coldFields, err := rdb.HGetAll(ctx, admission.WalletKey(coldCID)).Result()
	if err != nil {
		t.Fatal(err)
	}
	if _, resurrected := coldFields["p:r-cold-stale"]; resurrected {
		t.Fatalf("LoadWallet resurrected already-settled p:r-cold-stale: %+v", coldFields)
	}
	if coldFields["balance"] != "700" || coldFields["version"] != "2" || coldFields["pending"] != "0" {
		t.Fatalf("LoadWallet installed stale snapshot instead of newer watermark: %+v", coldFields)
	}

	// 3. Zero-cost settle racing ahead of first Finalize still allows at-most-once TPM adjustment
	//    without resurrecting p:<rid>.
	tpmCID := "c-tpm-race"
	walKey := admission.WalletKey(tpmCID)
	rlKey := admission.RateLimitKey(tpmCID)
	if err := rdb.HSet(ctx, walKey, "balance", "5000", "version", "1", "pending", "200", "p:r-tpm", "reserved:200").Err(); err != nil {
		t.Fatal(err)
	}
	nowMs := time.Now().UnixMilli()
	if err := rdb.HSet(ctx, rlKey, "tokens", "400", "ts", strconv.FormatInt(nowMs, 10)).Err(); err != nil {
		t.Fatal(err)
	}
	// Settler clears p:r-tpm first.
	if err := adm.Settle(ctx, tpmCID, []string{"r-tpm"}, 0, 0); err != nil {
		t.Fatal(err)
	}
	// Hot-path Finalize runs afterwards -> does not resurrect p:r-tpm, refunds TPM once.
	st, err := adm.Finalize(ctx, tpmCID, "r-tpm", 0, 1000, 600, 100, true)
	if err != nil || st != "tpm_adjusted" {
		t.Fatalf("post-settle Finalize: st=%q err=%v", st, err)
	}
	if exists, _ := rdb.HExists(ctx, walKey, "p:r-tpm").Result(); exists {
		t.Fatal("Finalize resurrected settled p:r-tpm")
	}
	tokAfter1Str, _ := rdb.HGet(ctx, rlKey, "tokens").Result()
	tokAfter1, _ := strconv.ParseFloat(tokAfter1Str, 64)
	if tokAfter1 < 895 || tokAfter1 > 920 {
		t.Fatalf("TPM not adjusted after zero-cost settle race: got %f, want ~900", tokAfter1)
	}
	// Second Finalize must be noop without adjusting TPM a second time.
	st, err = adm.Finalize(ctx, tpmCID, "r-tpm", 0, 1000, 600, 100, true)
	if err != nil || st != "noop" {
		t.Fatalf("second Finalize after tpm_adjusted: st=%q err=%v", st, err)
	}
	tokAfter2Str, _ := rdb.HGet(ctx, rlKey, "tokens").Result()
	if tokAfter2Str != tokAfter1Str {
		t.Fatalf("TPM adjusted twice: %s -> %s", tokAfter1Str, tokAfter2Str)
	}
}

func TestNewRedisClientPoolSize(t *testing.T) {
	c1, err := admission.NewRedisClient(config.RedisConfig{URL: "redis://127.0.0.1:6379/0", PoolSize: 64})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c1.Close() }()
	if c1.Options().PoolSize != 64 {
		t.Fatalf("PoolSize=%d, want 64", c1.Options().PoolSize)
	}
}
