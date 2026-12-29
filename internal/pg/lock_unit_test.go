package pg_test

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/tsukisic/capgate/internal/pg"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

type lockDriverState struct {
	mu           sync.Mutex
	opened       int
	closed       int
	unlockCalls  int
	unlockErr    error
	unlockResult bool
	usedConnIDs  []int
}

func (s *lockDriverState) unlock() (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.unlockCalls++
	if s.unlockErr != nil {
		return false, s.unlockErr
	}
	return s.unlockResult, nil
}

func (s *lockDriverState) recordQuery(connID int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.usedConnIDs = append(s.usedConnIDs, connID)
}

func (s *lockDriverState) snapshot() (opened, closed, unlocks int, ids []int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.opened, s.closed, s.unlockCalls, append([]int(nil), s.usedConnIDs...)
}

type lockConnector struct{ state *lockDriverState }

func (c *lockConnector) Connect(context.Context) (driver.Conn, error) {
	c.state.mu.Lock()
	defer c.state.mu.Unlock()
	c.state.opened++
	return &lockConn{state: c.state, id: c.state.opened}, nil
}

func (c *lockConnector) Driver() driver.Driver { return lockDriver{} }

type lockDriver struct{}

func (lockDriver) Open(string) (driver.Conn, error) {
	return nil, errors.New("unexpected driver.Open")
}

type lockConn struct {
	state *lockDriverState
	id    int
	once  sync.Once
}

func (c *lockConn) Prepare(string) (driver.Stmt, error) {
	return nil, errors.New("prepare unsupported")
}

func (c *lockConn) Close() error {
	c.once.Do(func() {
		c.state.mu.Lock()
		defer c.state.mu.Unlock()
		c.state.closed++
	})
	return nil
}

func (c *lockConn) Begin() (driver.Tx, error) {
	return nil, errors.New("transactions unsupported")
}

func (c *lockConn) Ping(context.Context) error { return nil }

func (c *lockConn) QueryContext(_ context.Context, query string, _ []driver.NamedValue) (driver.Rows, error) {
	c.state.recordQuery(c.id)
	switch {
	case strings.Contains(query, "pg_try_advisory_lock"):
		return &singleValueRows{value: true}, nil
	case strings.Contains(query, "pg_advisory_unlock"):
		unlocked, err := c.state.unlock()
		if err != nil {
			return nil, err
		}
		return &singleValueRows{value: unlocked}, nil
	default:
		return nil, fmt.Errorf("unexpected query %q", query)
	}
}

type singleValueRows struct {
	value driver.Value
	done  bool
}

func (r *singleValueRows) Columns() []string { return []string{"value"} }
func (r *singleValueRows) Close() error      { return nil }
func (r *singleValueRows) Next(dest []driver.Value) error {
	if r.done {
		return io.EOF
	}
	r.done = true
	dest[0] = r.value
	return nil
}

func openLockTestDB(t *testing.T, state *lockDriverState) *gorm.DB {
	t.Helper()
	sqlDB := sql.OpenDB(&lockConnector{state: state})
	t.Cleanup(func() { _ = sqlDB.Close() })
	db, err := gorm.Open(postgres.New(postgres.Config{Conn: sqlDB}), &gorm.Config{
		Logger: logger.Default.LogMode(logger.Silent),
	})
	if err != nil {
		t.Fatalf("open fake gorm db: %v", err)
	}
	return db
}

func TestWithAdvisoryLockReusesConnAfterSuccessfulUnlock(t *testing.T) {
	state := &lockDriverState{unlockResult: true}
	db := openLockTestDB(t, state)

	for range 2 {
		locked, err := pg.WithAdvisoryLock(t.Context(), db, 7, time.Second, func(context.Context) error {
			return nil
		})
		if err != nil || !locked {
			t.Fatalf("WithAdvisoryLock: locked=%v err=%v", locked, err)
		}
	}

	opened, closed, unlocks, ids := state.snapshot()
	if opened != 1 || closed != 0 || unlocks != 2 {
		t.Fatalf("opened=%d closed=%d unlocks=%d, want 1/0/2", opened, closed, unlocks)
	}
	for _, id := range ids {
		if id != 1 {
			t.Fatalf("connection ids used = %v, want all 1 (reused from pool)", ids)
		}
	}
}

func TestWithAdvisoryLockDiscardsConnWhenUnlockFails(t *testing.T) {
	unlockErr := errors.New("unlock failed")
	fnErr := errors.New("fn failed")

	t.Run("fn succeeds", func(t *testing.T) {
		state := &lockDriverState{unlockResult: true, unlockErr: unlockErr}
		db := openLockTestDB(t, state)

		locked, err := pg.WithAdvisoryLock(t.Context(), db, 7, time.Second, func(context.Context) error {
			return nil
		})
		if !locked {
			t.Fatal("expected lock to be acquired")
		}
		if !errors.Is(err, unlockErr) {
			t.Fatalf("err = %v, want unlock error", err)
		}
		opened, closed, _, ids := state.snapshot()
		if opened != 1 || closed != 1 || len(ids) != 2 || ids[0] != 1 || ids[1] != 1 {
			t.Fatalf("after unlock failure: opened=%d closed=%d ids=%v, want discarded conn 1", opened, closed, ids)
		}

		// Clear the fault and verify the next borrow opens a fresh driver connection.
		state.mu.Lock()
		state.unlockErr = nil
		state.unlockResult = true
		state.mu.Unlock()

		locked, err = pg.WithAdvisoryLock(t.Context(), db, 7, time.Second, func(context.Context) error {
			return nil
		})
		if err != nil || !locked {
			t.Fatalf("second WithAdvisoryLock: locked=%v err=%v", locked, err)
		}
		opened, closed, _, ids = state.snapshot()
		if opened != 2 || closed != 1 {
			t.Fatalf("after retry: opened=%d closed=%d, want 2/1", opened, closed)
		}
		wantIDs := []int{1, 1, 2, 2}
		if len(ids) != len(wantIDs) {
			t.Fatalf("connection ids used = %v, want %v", ids, wantIDs)
		}
		for i := range wantIDs {
			if ids[i] != wantIDs[i] {
				t.Fatalf("connection ids used = %v, want %v (fresh conn 2 after discard)", ids, wantIDs)
			}
		}
	})

	t.Run("fn and unlock both fail", func(t *testing.T) {
		state := &lockDriverState{unlockResult: true, unlockErr: unlockErr}
		db := openLockTestDB(t, state)

		locked, err := pg.WithAdvisoryLock(t.Context(), db, 7, time.Second, func(context.Context) error {
			return fnErr
		})
		if !locked {
			t.Fatal("expected lock to be acquired")
		}
		if !errors.Is(err, fnErr) || !errors.Is(err, unlockErr) {
			t.Fatalf("err = %v, want both fn and unlock errors", err)
		}
		opened, closed, _, _ := state.snapshot()
		if opened != 1 || closed != 1 {
			t.Fatalf("opened=%d closed=%d, want 1/1 (connection discarded)", opened, closed)
		}
	})

	t.Run("unlock reports false", func(t *testing.T) {
		state := &lockDriverState{unlockResult: false}
		db := openLockTestDB(t, state)

		locked, err := pg.WithAdvisoryLock(t.Context(), db, 7, time.Second, func(context.Context) error {
			return nil
		})
		if !locked {
			t.Fatal("expected lock to be acquired")
		}
		if err == nil || !strings.Contains(err.Error(), "was not held") {
			t.Fatalf("err = %v, want unlock-not-held error", err)
		}
		opened, closed, _, _ := state.snapshot()
		if opened != 1 || closed != 1 {
			t.Fatalf("opened=%d closed=%d, want 1/1 (connection discarded)", opened, closed)
		}
	})
}
