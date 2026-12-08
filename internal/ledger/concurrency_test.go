package ledger

import (
	"database/sql"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/tsukisic/capgate/internal/call"
	"github.com/tsukisic/capgate/internal/identity"
	"github.com/tsukisic/capgate/internal/pg/pgtest"
	"github.com/tsukisic/capgate/internal/pricing"
	"github.com/tsukisic/capgate/internal/protocol"
	"github.com/tsukisic/capgate/internal/wallet"
	"gorm.io/gorm"
)

func attachWalletCharge(l *Ledger) *Ledger {
	return l.WithSettlementHook(func(tx *gorm.DB, event SettlementEvent) error {
		if event.ReleaseOnly {
			return nil
		}
		_, err := wallet.ChargeTx(tx, event.ConsumerID, event.RequestID, event.Cost)
		return err
	})
}

func waitForRowLockWaiters(t *testing.T, db *gorm.DB, querySubstring string, want int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		var waiting int
		err := db.Raw(`
			SELECT count(*)
			FROM pg_stat_activity
			WHERE datname = current_database()
			  AND pid <> pg_backend_pid()
			  AND wait_event_type = 'Lock'
			  AND query LIKE ?`, "%"+querySubstring+"%").Row().Scan(&waiting)
		if err == nil && waiting >= want {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %d lock waiters matching %q", want, querySubstring)
}

func TestFinishVsSweepDeterministic(t *testing.T) {
	db := pgtest.Open(t)
	ctx := t.Context()

	if _, err := wallet.TopUp(ctx, db, "me", "init-balance", 10000); err != nil {
		t.Fatal(err)
	}

	price := pricing.NewSnapshot(pricing.Rates{Currency: "CNY", PerCall: 300})
	principal := identity.Principal{ProjectID: "default", ConsumerID: "me"}
	oldStart := time.Now().Add(-time.Hour)

	t.Run("sweep wins while holding row lock prevents finish attempts and double charge", func(t *testing.T) {
		l := attachWalletCharge(New(db))
		reqID := "race-sweep-wins"
		c := call.Call{
			ID: reqID, Protocol: protocol.ProtocolChat, Capability: "chat-default",
			ReservedAmount: 500, StartedAt: oldStart,
		}
		if err := l.Start(ctx, c, principal, "test", "trace"); err != nil {
			t.Fatal(err)
		}

		sweepLocked := make(chan struct{})
		releaseSweep := make(chan struct{})
		l.onSweepRunningLocked = func(id string) {
			if id == reqID {
				close(sweepLocked)
				<-releaseSweep
			}
		}

		var sweepRes SweepResult
		var sweepErr error
		var wg sync.WaitGroup
		wg.Go(func() {
			sweepRes, sweepErr = l.SweepWithCutoffs(ctx, time.Time{}, time.Now().Add(-time.Minute))
		})

		<-sweepLocked

		var finishRes FinishResult
		var finishErr error
		wg.Go(func() {
			out := call.Outcome{
				Status:  call.StatusSucceeded,
				EndedAt: oldStart.Add(time.Second),
				Attempts: []call.Attempt{{
					Upstream: "up", Model: "m", Protocol: protocol.ProtocolChat,
					Status: call.StatusSucceeded, HTTPStatus: 200,
					StartedAt: oldStart, EndedAt: oldStart.Add(time.Second),
				}},
			}
			finishRes, finishErr = l.FinishWithResult(c, out, price)
		})

		// Confirm Finish's conditional UPDATE is blocked on the row lock held by Sweep.
		waitForRowLockWaiters(t, db, "RETURNING consumer_id, reserved_amount", 1)
		close(releaseSweep)
		wg.Wait()

		if sweepErr != nil || sweepRes.RunningAbandoned != 1 {
			t.Fatalf("sweep: res=%+v err=%v", sweepRes, sweepErr)
		}
		if finishErr != nil || finishRes.Won {
			t.Fatalf("finish should lose cleanly: res=%+v err=%v", finishRes, finishErr)
		}

		var status call.RequestStatus
		var cost sql.NullInt64
		if err := db.Raw(`SELECT status, cost FROM capgate.requests WHERE id = ?`, reqID).Row().Scan(&status, &cost); err != nil {
			t.Fatal(err)
		}
		if status != call.RequestAbandoned || !cost.Valid || cost.Int64 != 500 {
			t.Fatalf("request row: status=%s cost=%+v", status, cost)
		}

		var attempts int64
		if err := db.Raw(`SELECT count(*) FROM capgate.attempts WHERE request_id = ?`, reqID).Scan(&attempts).Error; err != nil || attempts != 0 {
			t.Fatalf("attempts=%d (want 0), err=%v", attempts, err)
		}
		var entries int64
		if err := db.Raw(`SELECT count(*) FROM capgate.wallet_entries WHERE request_id = ?`, reqID).Scan(&entries).Error; err != nil || entries != 1 {
			t.Fatalf("wallet_entries=%d (want 1), err=%v", entries, err)
		}

		snap, err := wallet.Balance(ctx, db, "me")
		if err != nil || snap.Balance != 9500 {
			t.Fatalf("balance after sweep win: %+v, %v", snap, err)
		}
		if bal, sum, ok, err := wallet.VerifyInvariant(ctx, db, "me"); err != nil || !ok {
			t.Fatalf("invariant broken: bal=%d sum=%d ok=%t err=%v", bal, sum, ok, err)
		}
	})

	t.Run("finish wins while holding row lock prevents sweep double charge", func(t *testing.T) {
		l := attachWalletCharge(New(db))
		reqID := "race-finish-wins"
		c := call.Call{
			ID: reqID, Protocol: protocol.ProtocolChat, Capability: "chat-default",
			ReservedAmount: 500, StartedAt: oldStart,
		}
		if err := l.Start(ctx, c, principal, "test", "trace"); err != nil {
			t.Fatal(err)
		}

		finishLocked := make(chan struct{})
		releaseFinish := make(chan struct{})
		l.onFinishLocked = func() {
			close(finishLocked)
			<-releaseFinish
		}

		var finishRes FinishResult
		var finishErr error
		var wg sync.WaitGroup
		wg.Go(func() {
			out := call.Outcome{
				Status:  call.StatusSucceeded,
				EndedAt: oldStart.Add(time.Second),
				Attempts: []call.Attempt{{
					Upstream: "up", Model: "m", Protocol: protocol.ProtocolChat,
					Status: call.StatusSucceeded, HTTPStatus: 200,
					StartedAt: oldStart, EndedAt: oldStart.Add(time.Second),
				}},
			}
			finishRes, finishErr = l.FinishWithResult(c, out, price)
		})

		<-finishLocked

		var sweepRes SweepResult
		var sweepErr error
		wg.Go(func() {
			sweepRes, sweepErr = l.SweepWithCutoffs(ctx, time.Time{}, time.Now().Add(-time.Minute))
		})

		// Confirm Sweep's conditional UPDATE is blocked on the row lock held by Finish.
		waitForRowLockWaiters(t, db, "CASE WHEN reserved_amount > 0", 1)
		close(releaseFinish)
		wg.Wait()

		if finishErr != nil || !finishRes.Won {
			t.Fatalf("finish should win: res=%+v err=%v", finishRes, finishErr)
		}
		if sweepErr != nil || sweepRes.RunningAbandoned != 0 {
			t.Fatalf("sweep should lose cleanly: res=%+v err=%v", sweepRes, sweepErr)
		}

		var status call.RequestStatus
		var cost sql.NullInt64
		if err := db.Raw(`SELECT status, cost FROM capgate.requests WHERE id = ?`, reqID).Row().Scan(&status, &cost); err != nil {
			t.Fatal(err)
		}
		if status != call.RequestOK || !cost.Valid || cost.Int64 != 300 {
			t.Fatalf("request row: status=%s cost=%+v", status, cost)
		}

		var attempts int64
		if err := db.Raw(`SELECT count(*) FROM capgate.attempts WHERE request_id = ?`, reqID).Scan(&attempts).Error; err != nil || attempts != 1 {
			t.Fatalf("attempts=%d (want 1), err=%v", attempts, err)
		}
		var entries int64
		if err := db.Raw(`SELECT count(*) FROM capgate.wallet_entries WHERE request_id = ?`, reqID).Scan(&entries).Error; err != nil || entries != 1 {
			t.Fatalf("wallet_entries=%d (want 1), err=%v", entries, err)
		}

		snap, err := wallet.Balance(ctx, db, "me")
		if err != nil || snap.Balance != 9200 {
			t.Fatalf("balance after finish win: %+v, %v", snap, err)
		}
		if bal, sum, ok, err := wallet.VerifyInvariant(ctx, db, "me"); err != nil || !ok {
			t.Fatalf("invariant broken: bal=%d sum=%d ok=%t err=%v", bal, sum, ok, err)
		}
	})

	t.Run("simultaneous contention releases exactly one winner per round", func(t *testing.T) {
		l := attachWalletCharge(New(db))
		expectedBalance := int64(9200)
		for i := range 5 {
			reqID := fmt.Sprintf("race-simultaneous-%d", i)
			c := call.Call{
				ID: reqID, Protocol: protocol.ProtocolChat, Capability: "chat-default",
				ReservedAmount: 400, StartedAt: oldStart,
			}
			if err := l.Start(ctx, c, principal, "test", "trace"); err != nil {
				t.Fatal(err)
			}

			// Hold a row lock in an external transaction until both racers are queued in PG.
			barrierTx := db.WithContext(ctx).Begin()
			var lockedID string
			if err := barrierTx.Raw(`SELECT id FROM capgate.requests WHERE id = ? FOR UPDATE`, reqID).Row().Scan(&lockedID); err != nil {
				barrierTx.Rollback()
				t.Fatal(err)
			}

			var finishRes FinishResult
			var finishErr error
			var sweepRes SweepResult
			var sweepErr error
			var wg sync.WaitGroup
			wg.Go(func() {
				out := call.Outcome{
					Status:  call.StatusSucceeded,
					EndedAt: oldStart.Add(time.Second),
					Attempts: []call.Attempt{{
						Upstream: "up", Model: "m", Protocol: protocol.ProtocolChat,
						Status: call.StatusSucceeded, HTTPStatus: 200,
						StartedAt: oldStart, EndedAt: oldStart.Add(time.Second),
					}},
				}
				finishRes, finishErr = l.FinishWithResult(c, out, price)
			})
			wg.Go(func() {
				sweepRes, sweepErr = l.SweepWithCutoffs(ctx, time.Time{}, time.Now().Add(-time.Minute))
			})

			waitForRowLockWaiters(t, db, "UPDATE capgate.requests", 2)
			if err := barrierTx.Commit().Error; err != nil {
				t.Fatal(err)
			}
			wg.Wait()

			if finishErr != nil || sweepErr != nil {
				t.Fatalf("round %d errors: finish=%v sweep=%v", i, finishErr, sweepErr)
			}
			winners := sweepRes.RunningAbandoned
			if finishRes.Won {
				winners++
			}
			if winners != 1 {
				t.Fatalf("round %d expected 1 winner, got finish=%t sweep=%d", i, finishRes.Won, sweepRes.RunningAbandoned)
			}

			var attempts int64
			if err := db.Raw(`SELECT count(*) FROM capgate.attempts WHERE request_id = ?`, reqID).Scan(&attempts).Error; err != nil {
				t.Fatal(err)
			}
			if finishRes.Won {
				expectedBalance -= 300
				if attempts != 1 {
					t.Fatalf("round %d finish won but attempts=%d", i, attempts)
				}
			} else {
				expectedBalance -= 400
				if attempts != 0 {
					t.Fatalf("round %d sweep won but attempts=%d", i, attempts)
				}
			}
		}

		snap, err := wallet.Balance(ctx, db, "me")
		if err != nil || snap.Balance != expectedBalance {
			t.Fatalf("balance=%+v want %d, err=%v", snap, expectedBalance, err)
		}
		if bal, sum, ok, err := wallet.VerifyInvariant(ctx, db, "me"); err != nil || !ok {
			t.Fatalf("invariant broken: bal=%d sum=%d ok=%t err=%v", bal, sum, ok, err)
		}
	})
}

func TestPromoteToRunningVsSweepDeterministic(t *testing.T) {
	db := pgtest.Open(t)
	ctx := t.Context()

	if _, err := wallet.TopUp(ctx, db, "me", "init-admit", 5000); err != nil {
		t.Fatal(err)
	}

	l := attachWalletCharge(New(db))
	principal := identity.Principal{ProjectID: "default", ConsumerID: "me"}
	oldStart := time.Now().Add(-10 * time.Minute)

	t.Run("sweep overdue admitting charges zero", func(t *testing.T) {
		reqID := "admit-overdue-only"
		c := call.Call{
			ID: reqID, Protocol: protocol.ProtocolChat, Capability: "chat-default",
			ReservedAmount: 777, StartedAt: oldStart,
		}
		if err := l.StartAdmitting(ctx, c, principal, "test", "trace"); err != nil {
			t.Fatal(err)
		}

		res, err := l.SweepWithCutoffs(ctx, time.Now().Add(-2*time.Minute), time.Time{})
		if err != nil || res.AdmittingAbandoned != 1 || res.RunningAbandoned != 0 {
			t.Fatalf("sweep admitting: %+v, %v", res, err)
		}
		won, err := l.PromoteToRunning(ctx, reqID)
		if err != nil || won {
			t.Fatalf("promote after sweep should lose: won=%t err=%v", won, err)
		}

		var status call.RequestStatus
		var cost sql.NullInt64
		var reserved int64
		if err := db.Raw(`SELECT status, cost, reserved_amount FROM capgate.requests WHERE id = ?`, reqID).Row().Scan(&status, &cost, &reserved); err != nil {
			t.Fatal(err)
		}
		if status != call.RequestAbandoned || !cost.Valid || cost.Int64 != 0 || reserved != 777 {
			t.Fatalf("row: status=%s cost=%+v reserved=%d", status, cost, reserved)
		}
		snap, err := wallet.Balance(ctx, db, "me")
		if err != nil || snap.Balance != 5000 {
			t.Fatalf("admitting sweep must not charge wallet: %+v, %v", snap, err)
		}
	})

	t.Run("promote and sweep race mutually exclusively", func(t *testing.T) {
		for i := range 5 {
			reqID := fmt.Sprintf("admit-race-%d", i)
			c := call.Call{
				ID: reqID, Protocol: protocol.ProtocolChat, Capability: "chat-default",
				ReservedAmount: 600, StartedAt: oldStart,
			}
			if err := l.StartAdmitting(ctx, c, principal, "test", "trace"); err != nil {
				t.Fatal(err)
			}

			barrierTx := db.WithContext(ctx).Begin()
			var lockedID string
			if err := barrierTx.Raw(`SELECT id FROM capgate.requests WHERE id = ? FOR UPDATE`, reqID).Row().Scan(&lockedID); err != nil {
				barrierTx.Rollback()
				t.Fatal(err)
			}

			var promoted bool
			var promoteErr error
			var sweepRes SweepResult
			var sweepErr error
			var wg sync.WaitGroup
			wg.Go(func() {
				promoted, promoteErr = l.PromoteToRunning(ctx, reqID)
			})
			wg.Go(func() {
				sweepRes, sweepErr = l.SweepWithCutoffs(ctx, time.Now().Add(-2*time.Minute), time.Time{})
			})

			waitForRowLockWaiters(t, db, "UPDATE capgate.requests", 2)
			if err := barrierTx.Commit().Error; err != nil {
				t.Fatal(err)
			}
			wg.Wait()

			if promoteErr != nil || sweepErr != nil {
				t.Fatalf("round %d errors: promote=%v sweep=%v", i, promoteErr, sweepErr)
			}
			winners := sweepRes.AdmittingAbandoned
			if promoted {
				winners++
			}
			if winners != 1 {
				t.Fatalf("round %d expected mutual exclusion, got promoted=%t swept=%d", i, promoted, sweepRes.AdmittingAbandoned)
			}

			var status call.RequestStatus
			var cost sql.NullInt64
			if err := db.Raw(`SELECT status, cost FROM capgate.requests WHERE id = ?`, reqID).Row().Scan(&status, &cost); err != nil {
				t.Fatal(err)
			}
			if promoted {
				if status != call.RequestRunning || cost.Valid {
					t.Fatalf("round %d promoted row: status=%s cost=%+v", i, status, cost)
				}
			} else {
				if status != call.RequestAbandoned || !cost.Valid || cost.Int64 != 0 {
					t.Fatalf("round %d swept admitting row: status=%s cost=%+v", i, status, cost)
				}
			}
		}

		snap, err := wallet.Balance(ctx, db, "me")
		if err != nil || snap.Balance != 5000 {
			t.Fatalf("wallet balance changed during admitting race: %+v, %v", snap, err)
		}
		if bal, sum, ok, err := wallet.VerifyInvariant(ctx, db, "me"); err != nil || !ok {
			t.Fatalf("invariant broken: bal=%d sum=%d ok=%t err=%v", bal, sum, ok, err)
		}
	})
}

func TestRejectAdmittingDuplicateFinishAndHookRollback(t *testing.T) {
	db := pgtest.Open(t)
	ctx := t.Context()

	if _, err := wallet.TopUp(ctx, db, "me", "init-reject", 3000); err != nil {
		t.Fatal(err)
	}
	principal := identity.Principal{ProjectID: "default", ConsumerID: "me"}
	now := time.Now()

	t.Run("reject admitting records zero cost and blocks later transitions", func(t *testing.T) {
		l := attachWalletCharge(New(db))
		c := call.Call{
			ID: "admit-rejected", Protocol: protocol.ProtocolChat, Capability: "chat-default",
			ReservedAmount: 999, StartedAt: now.Add(-10 * time.Minute),
		}
		if err := l.StartAdmitting(ctx, c, principal, "test", "trace"); err != nil {
			t.Fatal(err)
		}
		won, err := l.RejectAdmitting(ctx, c.ID, "insufficient_balance")
		if err != nil || !won {
			t.Fatalf("reject admitting: won=%t err=%v", won, err)
		}
		if won2, err := l.RejectAdmitting(ctx, c.ID, "again"); err != nil || won2 {
			t.Fatalf("second reject should lose: won=%t err=%v", won2, err)
		}
		if promoted, err := l.PromoteToRunning(ctx, c.ID); err != nil || promoted {
			t.Fatalf("promote after reject should lose: won=%t err=%v", promoted, err)
		}
		if res, err := l.SweepWithCutoffs(ctx, now, now); err != nil || res.AdmittingAbandoned != 0 || res.RunningAbandoned != 0 {
			t.Fatalf("sweep after reject should skip: %+v, %v", res, err)
		}

		var status call.RequestStatus
		var reason sql.NullString
		var cost sql.NullInt64
		if err := db.Raw(`SELECT status, reject_reason, cost FROM capgate.requests WHERE id = ?`, c.ID).Row().Scan(&status, &reason, &cost); err != nil {
			t.Fatal(err)
		}
		if status != call.RequestRejected || !reason.Valid || reason.String != "insufficient_balance" || !cost.Valid || cost.Int64 != 0 {
			t.Fatalf("rejected row: status=%s reason=%+v cost=%+v", status, reason, cost)
		}
		snap, err := wallet.Balance(ctx, db, "me")
		if err != nil || snap.Balance != 3000 {
			t.Fatalf("balance changed on reject: %+v, %v", snap, err)
		}
	})

	t.Run("duplicate finish loses cleanly without duplicate attempts or charge", func(t *testing.T) {
		l := attachWalletCharge(New(db))
		price := pricing.NewSnapshot(pricing.Rates{Currency: "CNY", PerCall: 250})
		c := call.Call{ID: "dup-finish", Protocol: protocol.ProtocolChat, Capability: "chat-default", StartedAt: now}
		if err := l.Start(ctx, c, principal, "test", "trace"); err != nil {
			t.Fatal(err)
		}
		out := call.Outcome{
			Status:  call.StatusSucceeded,
			EndedAt: now.Add(time.Second),
			Attempts: []call.Attempt{{
				Upstream: "up", Model: "m", Protocol: protocol.ProtocolChat,
				Status: call.StatusSucceeded, HTTPStatus: 200,
				StartedAt: now, EndedAt: now.Add(time.Second),
			}},
		}
		first, err := l.FinishWithResult(c, out, price)
		if err != nil || !first.Won {
			t.Fatalf("first finish: %+v, %v", first, err)
		}
		second, err := l.FinishWithResult(c, out, price)
		if err != nil || second.Won {
			t.Fatalf("second finish should lose: %+v, %v", second, err)
		}
		var attempts int64
		if err := db.Raw(`SELECT count(*) FROM capgate.attempts WHERE request_id = ?`, c.ID).Scan(&attempts).Error; err != nil || attempts != 1 {
			t.Fatalf("attempts=%d (want 1), err=%v", attempts, err)
		}
		snap, err := wallet.Balance(ctx, db, "me")
		if err != nil || snap.Balance != 2750 {
			t.Fatalf("balance=%+v want 2750, err=%v", snap, err)
		}
	})

	t.Run("settlement hook error rolls back request status and attempts", func(t *testing.T) {
		boom := errors.New("settlement failure")
		l := New(db).WithSettlementHook(func(_ *gorm.DB, _ SettlementEvent) error {
			return boom
		})
		price := pricing.NewSnapshot(pricing.Rates{Currency: "CNY", PerCall: 100})
		c := call.Call{ID: "hook-rollback", Protocol: protocol.ProtocolChat, Capability: "chat-default", StartedAt: now}
		if err := l.Start(ctx, c, principal, "test", "trace"); err != nil {
			t.Fatal(err)
		}
		out := call.Outcome{
			Status:  call.StatusSucceeded,
			EndedAt: now.Add(time.Second),
			Attempts: []call.Attempt{{
				Upstream: "up", Model: "m", Protocol: protocol.ProtocolChat,
				Status: call.StatusSucceeded, HTTPStatus: 200,
				StartedAt: now, EndedAt: now.Add(time.Second),
			}},
		}
		res, err := l.FinishWithResult(c, out, price)
		if !errors.Is(err, boom) || res.Won {
			t.Fatalf("expected boom rollback: res=%+v err=%v", res, err)
		}
		var status call.RequestStatus
		if err := db.Raw(`SELECT status FROM capgate.requests WHERE id = ?`, c.ID).Row().Scan(&status); err != nil || status != call.RequestRunning {
			t.Fatalf("status after rollback = %s, err=%v", status, err)
		}
		var attempts int64
		if err := db.Raw(`SELECT count(*) FROM capgate.attempts WHERE request_id = ?`, c.ID).Scan(&attempts).Error; err != nil || attempts != 0 {
			t.Fatalf("attempts after rollback = %d, err=%v", attempts, err)
		}
	})

	t.Run("zero-cost failure, admitting timeout, and promote abort emit release-only events in same tx", func(t *testing.T) {
		var recorded []SettlementEvent
		l := New(db).WithSettlementHook(func(_ *gorm.DB, ev SettlementEvent) error {
			recorded = append(recorded, ev)
			return nil
		})

		// 1. Zero-cost upstream failure with positive reserve emits ReleaseOnly.
		cFail := call.Call{ID: "rel-fail", Protocol: protocol.ProtocolChat, Capability: "chat-default", ReservedAmount: 500, StartedAt: now}
		if err := l.Start(ctx, cFail, principal, "test", "trace"); err != nil {
			t.Fatal(err)
		}
		res, err := l.FinishWithResult(cFail, call.Outcome{
			Status:  call.StatusUpstreamError,
			EndedAt: now.Add(time.Second),
		}, pricing.NewSnapshot(pricing.Rates{Currency: "CNY", PerCall: 500}))
		if err != nil || !res.Won {
			t.Fatalf("finish failed call: res=%+v err=%v", res, err)
		}

		// 2. Overdue admitting sweep with positive reserve emits ReleaseOnly.
		cSweep := call.Call{ID: "rel-sweep-adm", Protocol: protocol.ProtocolChat, Capability: "chat-default", ReservedAmount: 300, StartedAt: now.Add(-time.Hour)}
		if err := l.StartAdmitting(ctx, cSweep, principal, "test", "trace"); err != nil {
			t.Fatal(err)
		}
		sweepRes, err := l.SweepWithCutoffs(ctx, now.Add(-time.Minute), time.Time{})
		if err != nil || sweepRes.AdmittingAbandoned != 1 {
			t.Fatalf("sweep admitting: res=%+v err=%v", sweepRes, err)
		}

		// 3. RejectAdmittingWithRelease with positive reserve emits ReleaseOnly; RejectAdmitting does not.
		cAbort := call.Call{ID: "rel-promote-abort", Protocol: protocol.ProtocolChat, Capability: "chat-default", ReservedAmount: 400, StartedAt: now}
		if err := l.StartAdmitting(ctx, cAbort, principal, "test", "trace"); err != nil {
			t.Fatal(err)
		}
		if won, err := l.RejectAdmittingWithRelease(ctx, cAbort.ID, "promote_failed"); err != nil || !won {
			t.Fatalf("RejectAdmittingWithRelease: won=%t err=%v", won, err)
		}

		cPlainRej := call.Call{ID: "rel-plain-reject", Protocol: protocol.ProtocolChat, Capability: "chat-default", ReservedAmount: 400, StartedAt: now}
		if err := l.StartAdmitting(ctx, cPlainRej, principal, "test", "trace"); err != nil {
			t.Fatal(err)
		}
		if won, err := l.RejectAdmitting(ctx, cPlainRej.ID, "insufficient_balance"); err != nil || !won {
			t.Fatalf("RejectAdmitting: won=%t err=%v", won, err)
		}

		if len(recorded) != 3 {
			t.Fatalf("expected 3 release events, got %d: %+v", len(recorded), recorded)
		}
		wantIDs := []string{"rel-fail", "rel-sweep-adm", "rel-promote-abort"}
		for i, wantID := range wantIDs {
			ev := recorded[i]
			if ev.RequestID != wantID || !ev.ReleaseOnly || ev.Cost != 0 || ev.ConsumerID != "me" {
				t.Fatalf("event[%d] = %+v, want request_id=%s ReleaseOnly=true Cost=0", i, ev, wantID)
			}
		}
	})
}
