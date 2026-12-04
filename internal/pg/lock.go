package pg

import (
	"context"
	"database/sql"
	"time"

	"gorm.io/gorm"
)

const (
	tryAdvisoryLockSQL   = `SELECT pg_try_advisory_lock($1)`
	advisoryUnlockSQL    = `SELECT pg_advisory_unlock($1)`
	defaultUnlockTimeout = 5 * time.Second
)

// DetachedTimeout derives a bounded context detached from parent cancellation,
// used for post-request accounting writes, lease releases, and advisory unlocks.
func DetachedTimeout(ctx context.Context, timeout time.Duration) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(ctx), timeout)
}

// WithAdvisoryLock attempts to acquire a session-level PostgreSQL advisory lock
// on a single dedicated *sql.Conn borrowed from db, runs fn while holding it, and
// unlocks on the exact same *sql.Conn before returning it to the pool.
//
// When another session holds key, it returns (false, nil) without invoking fn.
// Unlock uses a detached bounded context so cancellation of ctx still releases the lock.
func WithAdvisoryLock(ctx context.Context, db *gorm.DB, key int64, unlockTimeout time.Duration, fn func(context.Context) error) (bool, error) {
	sqlDB, err := db.DB()
	if err != nil {
		return false, err
	}
	conn, err := sqlDB.Conn(ctx)
	if err != nil {
		return false, err
	}
	defer func() { _ = conn.Close() }()

	var locked bool
	if err := conn.QueryRowContext(ctx, tryAdvisoryLockSQL, key).Scan(&locked); err != nil {
		return false, err
	}
	if !locked {
		return false, nil
	}
	if unlockTimeout <= 0 {
		unlockTimeout = defaultUnlockTimeout
	}
	defer func() {
		unlockCtx, cancel := DetachedTimeout(ctx, unlockTimeout)
		defer cancel()
		_, _ = conn.ExecContext(unlockCtx, advisoryUnlockSQL, key)
	}()

	return true, fn(ctx)
}

// ReadOnlySnapshotTx executes fn inside a REPEATABLE READ READ ONLY transaction.
func ReadOnlySnapshotTx(ctx context.Context, db *gorm.DB, fn func(tx *gorm.DB) error) error {
	return db.WithContext(ctx).Transaction(fn, &sql.TxOptions{
		Isolation: sql.LevelRepeatableRead,
		ReadOnly:  true,
	})
}
