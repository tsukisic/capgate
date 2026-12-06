package wallet

import (
	"errors"
	"strings"
	"sync"
	"testing"

	"github.com/tsukisic/capgate/internal/pg/pgtest"
	"github.com/tsukisic/capgate/internal/pricing"
	"gorm.io/gorm"
)

func TestValidIdempotencyKey(t *testing.T) {
	for _, valid := range []string{"k1", "order:2026-01-01/1", strings.Repeat("a", MaxIdempotencyKeyLength)} {
		if !ValidIdempotencyKey(valid) {
			t.Errorf("expected valid key: %q", valid)
		}
	}
	for _, invalid := range []string{"", "   ", "\t", "bad\x00key", "bad\nkey", "bad\rkey", "bad\x7fkey", strings.Repeat("a", MaxIdempotencyKeyLength+1), string([]byte{0xff})} {
		if ValidIdempotencyKey(invalid) {
			t.Errorf("expected invalid key: %q", invalid)
		}
	}
}

func TestTopUpIdempotencyConcurrencyAndBounds(t *testing.T) {
	db := pgtest.Open(t)
	ctx := t.Context()

	// Seed a tenant consumer and wallet.
	for _, stmt := range []string{
		`INSERT INTO capgate.projects (id, name) VALUES ('p1', 'P1')`,
		`INSERT INTO capgate.plans (id, project_id, name, capabilities, max_concurrency) VALUES ('plan1', 'p1', 'Plan', '{}'::jsonb, 2)`,
		`INSERT INTO capgate.consumers (id, project_id, kind, name, plan_id) VALUES ('alice', 'p1', 'end_user', 'Alice', 'plan1')`,
		`INSERT INTO capgate.wallets (consumer_id, balance) VALUES ('alice', 0)`,
	} {
		if err := db.Exec(stmt).Error; err != nil {
			t.Fatal(err)
		}
	}

	// Input validation.
	if _, err := TopUp(ctx, db, "alice", "k-zero", 0); !errors.Is(err, ErrInvalidAmount) {
		t.Fatalf("zero amount: %v", err)
	}
	if _, err := TopUp(ctx, db, "alice", "k-neg", -1); !errors.Is(err, ErrInvalidAmount) {
		t.Fatalf("negative amount: %v", err)
	}
	if _, err := TopUp(ctx, db, "alice", "k-over", pricing.MaxSafeAmount+1); !errors.Is(err, ErrInvalidAmount) {
		t.Fatalf("over max amount: %v", err)
	}
	if _, err := TopUp(ctx, db, "alice", "  ", 10); !errors.Is(err, ErrInvalidIdempotencyKey) {
		t.Fatalf("blank key: %v", err)
	}
	if _, err := TopUp(ctx, db, "missing", "k1", 10); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing consumer: %v", err)
	}
	if _, err := TopUp(ctx, db, "svc:kb", "k1", 10); !errors.Is(err, ErrNotFound) {
		t.Fatalf("service consumer should not be topped up: %v", err)
	}

	// Concurrent top-up with the same idempotency key credits exactly once.
	const workers = 10
	start := make(chan struct{})
	results := make([]TopUpResult, workers)
	errs := make([]error, workers)
	var wg sync.WaitGroup
	for i := range workers {
		wg.Go(func() {
			<-start
			results[i], errs[i] = TopUp(ctx, db, "alice", "idem-concurrent", 2500)
		})
	}
	close(start)
	wg.Wait()

	freshCount := 0
	var entryID int64
	for i := range workers {
		if errs[i] != nil {
			t.Fatalf("worker %d failed: %v", i, errs[i])
		}
		if entryID == 0 {
			entryID = results[i].EntryID
		}
		if results[i].EntryID != entryID || results[i].Amount != 2500 || results[i].Balance != 2500 || results[i].Version != 1 {
			t.Fatalf("worker %d mismatch: %+v", i, results[i])
		}
		if !results[i].Replayed {
			freshCount++
		}
	}
	if freshCount != 1 {
		t.Fatalf("expected exactly 1 fresh topup, got %d", freshCount)
	}

	// Reusing the same idempotency key with a different amount returns conflict.
	if _, err := TopUp(ctx, db, "alice", "idem-concurrent", 3000); !errors.Is(err, ErrIdempotencyConflict) {
		t.Fatalf("expected conflict, got %v", err)
	}

	// Credit up to MaxSafeAmount, then verify idempotent replay still succeeds while a new topup overflows.
	remaining := int64(pricing.MaxSafeAmount - 2500)
	top, err := TopUp(ctx, db, "alice", "idem-fill-max", remaining)
	if err != nil || top.Replayed || top.Balance != pricing.MaxSafeAmount || top.Version != 2 {
		t.Fatalf("fill max: %+v, %v", top, err)
	}
	replay, err := TopUp(ctx, db, "alice", "idem-fill-max", remaining)
	if err != nil || !replay.Replayed || replay.EntryID != top.EntryID || replay.Balance != pricing.MaxSafeAmount {
		t.Fatalf("replay at max balance: %+v, %v", replay, err)
	}
	if _, err := TopUp(ctx, db, "alice", "idem-overflow", 1); !errors.Is(err, ErrBalanceOverflow) {
		t.Fatalf("expected overflow, got %v", err)
	}

	bal, sum, ok, err := VerifyInvariant(ctx, db, "alice")
	if err != nil || !ok || bal != pricing.MaxSafeAmount || sum != pricing.MaxSafeAmount {
		t.Fatalf("invariant: bal=%d sum=%d ok=%t err=%v", bal, sum, ok, err)
	}
}

func TestChargeTxIdempotencyAndRollback(t *testing.T) {
	db := pgtest.Open(t)
	ctx := t.Context()

	if _, err := TopUp(ctx, db, "me", "seed", 1000); err != nil {
		t.Fatal(err)
	}

	// Zero cost is a no-op.
	if err := db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		res, err := ChargeTx(tx, "me", "req-zero", 0)
		if err != nil || res.Applied {
			t.Fatalf("zero cost: %+v, %v", res, err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	// First charge succeeds; second charge with same request_id is deduplicated.
	if err := db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		res, err := ChargeTx(tx, "me", "req-1", 350)
		if err != nil || !res.Applied || res.Balance != 650 || res.Version != 2 {
			t.Fatalf("first charge: %+v, %v", res, err)
		}
		dup, err := ChargeTx(tx, "me", "req-1", 350)
		if err != nil || dup.Applied {
			t.Fatalf("duplicate charge: %+v, %v", dup, err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	// Missing wallet triggers error and rolls back any entry written in the transaction.
	if err := db.Exec(`INSERT INTO capgate.consumers (id, project_id, kind, name, plan_id) VALUES ('no-wallet', 'default', 'client', 'NoWallet', 'default')`).Error; err != nil {
		t.Fatal(err)
	}
	err := db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		_, err := ChargeTx(tx, "no-wallet", "req-missing-wallet", 50)
		return err
	})
	if !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing wallet charge: got %v, want ErrNotFound", err)
	}
	var entryCount int64
	if err := db.Raw(`SELECT count(*) FROM capgate.wallet_entries WHERE request_id = 'req-missing-wallet'`).Scan(&entryCount).Error; err != nil || entryCount != 0 {
		t.Fatalf("expected rolled-back entry count=0, got %d, err=%v", entryCount, err)
	}

	bal, sum, ok, err := VerifyInvariant(ctx, db, "me")
	if err != nil || !ok || bal != 650 || sum != 650 {
		t.Fatalf("invariant: bal=%d sum=%d ok=%t err=%v", bal, sum, ok, err)
	}
}
