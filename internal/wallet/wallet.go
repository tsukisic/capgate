// Package wallet manages consumer balances, immutable wallet entries, and
// idempotent top-ups and charges in integer micro-units.
package wallet

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/tsukisic/capgate/internal/pg"
	"github.com/tsukisic/capgate/internal/pricing"
	"gorm.io/gorm"
)

const MaxIdempotencyKeyLength = 256

var (
	ErrNotFound              = errors.New("wallet not found")
	ErrInvalidAmount         = errors.New("amount must be a positive integer within the safe limit")
	ErrInvalidIdempotencyKey = errors.New("idempotency key must be non-empty without control characters")
	ErrIdempotencyConflict   = errors.New("idempotency key already used with a different amount")
	ErrBalanceOverflow       = errors.New("wallet balance exceeds safe amount")
)

type TopUpResult struct {
	EntryID        int64     `json:"entry_id"`
	ConsumerID     string    `json:"consumer_id"`
	Amount         int64     `json:"amount"`
	Balance        int64     `json:"balance"`
	Version        int64     `json:"version"`
	IdempotencyKey string    `json:"idempotency_key"`
	CreatedAt      time.Time `json:"created_at"`
	Replayed       bool      `json:"replayed"`
}

type ChargeResult struct {
	EntryID int64
	Balance int64
	Version int64
	Applied bool
}

type BalanceSnapshot struct {
	ConsumerID string
	Balance    int64
	Version    int64
	UpdatedAt  time.Time
}

// ValidIdempotencyKey rejects empty, whitespace-only, overlong, invalid UTF-8,
// and control-character keys.
func ValidIdempotencyKey(key string) bool {
	if key == "" || strings.TrimSpace(key) == "" || len(key) > MaxIdempotencyKeyLength || !utf8.ValidString(key) {
		return false
	}
	return !strings.ContainsFunc(key, unicode.IsControl)
}

// TopUp credits a non-service consumer's wallet idempotently by (consumerID, idempotencyKey).
func TopUp(ctx context.Context, db *gorm.DB, consumerID, idempotencyKey string, amount int64) (TopUpResult, error) {
	return TopUpWithHook(ctx, db, consumerID, idempotencyKey, amount, nil)
}

// TopUpWithHook credits a non-service consumer's wallet idempotently by (consumerID, idempotencyKey)
// and, for non-replayed credits, invokes txHook inside the same PostgreSQL transaction before commit
// (for example to write a durable wallet_sync intent to capgate.outbox).
func TopUpWithHook(ctx context.Context, db *gorm.DB, consumerID, idempotencyKey string, amount int64, txHook func(tx *gorm.DB, res TopUpResult) error) (TopUpResult, error) {
	if amount <= 0 || amount > pricing.MaxSafeAmount {
		return TopUpResult{}, ErrInvalidAmount
	}
	if !ValidIdempotencyKey(idempotencyKey) {
		return TopUpResult{}, ErrInvalidIdempotencyKey
	}

	var result TopUpResult
	err := db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var balance, version int64
		// Lock the wallet row first so concurrent retries on the same consumer
		// serialize cleanly and see committed idempotency entries.
		err := tx.Raw(`
			SELECT w.balance, w.version
			FROM capgate.wallets w
			JOIN capgate.consumers c ON c.id = w.consumer_id
			WHERE w.consumer_id = ? AND c.kind IN ('client', 'end_user')
			FOR UPDATE OF w`, consumerID).Row().Scan(&balance, &version)
		if errors.Is(err, sql.ErrNoRows) {
			return ErrNotFound
		}
		if err != nil {
			return err
		}

		var entryID int64
		var createdAt time.Time
		err = tx.Raw(`
			INSERT INTO capgate.wallet_entries (consumer_id, kind, amount, idempotency_key)
			VALUES (?, 'topup', ?, ?)
			ON CONFLICT (consumer_id, idempotency_key) DO NOTHING
			RETURNING id, created_at`, consumerID, amount, idempotencyKey).Row().Scan(&entryID, &createdAt)
		if errors.Is(err, sql.ErrNoRows) {
			var existingAmount int64
			err = tx.Raw(`
				SELECT id, amount, created_at
				FROM capgate.wallet_entries
				WHERE consumer_id = ? AND idempotency_key = ?`, consumerID, idempotencyKey).
				Row().Scan(&entryID, &existingAmount, &createdAt)
			if err != nil {
				return err
			}
			if existingAmount != amount {
				return ErrIdempotencyConflict
			}
			result = TopUpResult{
				EntryID:        entryID,
				ConsumerID:     consumerID,
				Amount:         existingAmount,
				Balance:        balance,
				Version:        version,
				IdempotencyKey: idempotencyKey,
				CreatedAt:      createdAt.UTC(),
				Replayed:       true,
			}
			return nil
		}
		if err != nil {
			return err
		}

		if balance > pricing.MaxSafeAmount-amount {
			return ErrBalanceOverflow
		}

		var newBalance, newVersion int64
		if err := tx.Raw(`
			UPDATE capgate.wallets
			SET balance = balance + ?, version = version + 1, updated_at = now()
			WHERE consumer_id = ?
			RETURNING balance, version`, amount, consumerID).Row().Scan(&newBalance, &newVersion); err != nil {
			return err
		}

		result = TopUpResult{
			EntryID:        entryID,
			ConsumerID:     consumerID,
			Amount:         amount,
			Balance:        newBalance,
			Version:        newVersion,
			IdempotencyKey: idempotencyKey,
			CreatedAt:      createdAt.UTC(),
			Replayed:       false,
		}
		if txHook != nil {
			if err := txHook(tx, result); err != nil {
				return err
			}
		}
		return nil
	})
	return result, err
}

// ChargeTx debits a consumer's wallet inside an existing PostgreSQL transaction,
// deduplicated by requestID. A missing wallet returns ErrNotFound so the caller's
// transaction rolls back.
func ChargeTx(tx *gorm.DB, consumerID, requestID string, cost int64) (ChargeResult, error) {
	if cost <= 0 {
		return ChargeResult{}, nil
	}
	if cost > pricing.MaxSafeAmount {
		return ChargeResult{}, ErrInvalidAmount
	}

	var entryID int64
	err := tx.Raw(`
		INSERT INTO capgate.wallet_entries (consumer_id, kind, amount, request_id)
		VALUES (?, 'charge', ?, ?)
		ON CONFLICT (request_id) DO NOTHING
		RETURNING id`, consumerID, -cost, requestID).Row().Scan(&entryID)
	if errors.Is(err, sql.ErrNoRows) {
		return ChargeResult{Applied: false}, nil
	}
	if err != nil {
		return ChargeResult{}, err
	}

	var balance, version int64
	err = tx.Raw(`
		UPDATE capgate.wallets
		SET balance = balance - ?, version = version + 1, updated_at = now()
		WHERE consumer_id = ?
		RETURNING balance, version`, cost, consumerID).Row().Scan(&balance, &version)
	if errors.Is(err, sql.ErrNoRows) {
		return ChargeResult{}, ErrNotFound
	}
	if err != nil {
		return ChargeResult{}, err
	}

	return ChargeResult{
		EntryID: entryID,
		Balance: balance,
		Version: version,
		Applied: true,
	}, nil
}

// Balance returns the current wallet snapshot for consumerID.
func Balance(ctx context.Context, db *gorm.DB, consumerID string) (BalanceSnapshot, error) {
	var snap BalanceSnapshot
	err := db.WithContext(ctx).Raw(`
		SELECT consumer_id, balance, version, updated_at
		FROM capgate.wallets
		WHERE consumer_id = ?`, consumerID).Row().Scan(&snap.ConsumerID, &snap.Balance, &snap.Version, &snap.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return BalanceSnapshot{}, ErrNotFound
	}
	if err != nil {
		return BalanceSnapshot{}, err
	}
	snap.UpdatedAt = snap.UpdatedAt.UTC()
	return snap, nil
}

// VerifyInvariant checks balance == COALESCE(SUM(amount), 0) within a single
// repeatable-read snapshot for consumerID.
func VerifyInvariant(ctx context.Context, db *gorm.DB, consumerID string) (balance, entriesSum int64, ok bool, err error) {
	err = pg.ReadOnlySnapshotTx(ctx, db, func(tx *gorm.DB) error {
		if err := tx.Raw(`SELECT balance FROM capgate.wallets WHERE consumer_id = ?`, consumerID).Row().Scan(&balance); err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				return ErrNotFound
			}
			return err
		}
		if err := tx.Raw(`SELECT COALESCE(SUM(amount), 0) FROM capgate.wallet_entries WHERE consumer_id = ?`, consumerID).Row().Scan(&entriesSum); err != nil {
			return err
		}
		ok = balance == entriesSum
		return nil
	})
	return balance, entriesSum, ok, err
}
