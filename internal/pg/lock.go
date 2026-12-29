package pg

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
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
// If unlock fails, the dedicated connection is marked bad and closed instead of being
// returned to the pool while possibly still holding the session-level lock; the unlock
// error is joined with fn's error and returned to the caller.
func WithAdvisoryLock(ctx context.Context, db *gorm.DB, key int64, unlockTimeout time.Duration, fn func(context.Context) error) (locked bool, err error) {
	sqlDB, err := db.DB()
	if err != nil {
		return false, err
	}
	conn, err := sqlDB.Conn(ctx)
	if err != nil {
		return false, err
	}
	defer func() { _ = conn.Close() }()

	var acquired bool
	if queryErr := conn.QueryRowContext(ctx, tryAdvisoryLockSQL, key).Scan(&acquired); queryErr != nil {
		return false, queryErr
	}
	if !acquired {
		return false, nil
	}
	if unlockTimeout <= 0 {
		unlockTimeout = defaultUnlockTimeout
	}
	defer func() {
		unlockCtx, cancel := DetachedTimeout(ctx, unlockTimeout)
		defer cancel()
		var unlocked bool
		unlockErr := conn.QueryRowContext(unlockCtx, advisoryUnlockSQL, key).Scan(&unlocked)
		if unlockErr == nil && !unlocked {
			unlockErr = fmt.Errorf("advisory lock %d was not held at unlock time", key)
		}
		if unlockErr == nil {
			return
		}
		// Per database/sql, returning driver.ErrBadConn from Conn.Raw discards
		// the underlying driver connection when conn.Close runs.
		_ = conn.Raw(func(any) error { return driver.ErrBadConn })
		err = errors.Join(err, fmt.Errorf("advisory unlock %d: %w", key, unlockErr))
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
