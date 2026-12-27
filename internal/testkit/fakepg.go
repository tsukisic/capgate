package testkit

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"sync"
	"testing"

	"gorm.io/driver/postgres"
	"gorm.io/gorm"
)

// PGResult is one scripted response to a PostgreSQL query.
type PGResult struct {
	Columns []string
	Rows    [][]driver.Value
	Err     error
}

// PGQuery records a query and its bound arguments.
type PGQuery struct {
	SQL  string
	Args []driver.NamedValue
}

// PGHandler produces the result for a query. It may block to synchronize
// concurrent lookups without holding FakePG's lock.
type PGHandler func(query string, args []driver.NamedValue) (PGResult, error)

// FakePG is an in-process GORM/PostgreSQL fake backed by a minimal database/sql driver.
type FakePG struct {
	mu      sync.Mutex
	db      *gorm.DB
	queue   []PGResult
	handler PGHandler
	queries []PGQuery
}

// NewFakePG returns a GORM handle backed by the fake. When handler is nil,
// responses are popped from the queue supplied with Push.
func NewFakePG(t *testing.T, handler PGHandler) *FakePG {
	t.Helper()
	p := &FakePG{handler: handler}
	sqlDB := sql.OpenDB(&fakePGConnector{pg: p})
	t.Cleanup(func() { _ = sqlDB.Close() })
	db, err := gorm.Open(postgres.New(postgres.Config{Conn: sqlDB}), &gorm.Config{})
	if err != nil {
		t.Fatalf("open fake gorm db: %v", err)
	}
	p.db = db
	return p
}

// DB returns the GORM handle.
func (p *FakePG) DB() *gorm.DB { return p.db }

// Push appends a scripted result for queue-based handlers.
func (p *FakePG) Push(result PGResult) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.queue = append(p.queue, result)
}

// QueryCount reports how many queries have been received.
func (p *FakePG) QueryCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.queries)
}

// Queries returns a copy of all recorded queries.
func (p *FakePG) Queries() []PGQuery {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]PGQuery, len(p.queries))
	copy(out, p.queries)
	return out
}

func (p *FakePG) query(query string, args []driver.NamedValue) (PGResult, error) {
	argCopy := make([]driver.NamedValue, len(args))
	copy(argCopy, args)

	p.mu.Lock()
	p.queries = append(p.queries, PGQuery{SQL: query, Args: argCopy})
	handler := p.handler
	var queued PGResult
	hasQueued := false
	if handler == nil {
		if len(p.queue) == 0 {
			p.mu.Unlock()
			return PGResult{}, fmt.Errorf("fakepg: unexpected query %q", query)
		}
		queued = p.queue[0]
		p.queue = p.queue[1:]
		hasQueued = true
	}
	p.mu.Unlock()

	if handler != nil {
		return handler(query, argCopy)
	}
	if hasQueued {
		return queued, nil
	}
	return PGResult{}, errors.New("fakepg: unreachable")
}

type fakePGConnector struct{ pg *FakePG }

func (c *fakePGConnector) Connect(context.Context) (driver.Conn, error) {
	return &fakePGConn{pg: c.pg}, nil
}

func (c *fakePGConnector) Driver() driver.Driver { return fakePGDriver{pg: c.pg} }

type fakePGDriver struct{ pg *FakePG }

func (d fakePGDriver) Open(string) (driver.Conn, error) { return &fakePGConn{pg: d.pg}, nil }

type fakePGConn struct{ pg *FakePG }

func (c *fakePGConn) Prepare(string) (driver.Stmt, error) {
	return nil, errors.New("fakepg: prepare unsupported")
}

func (c *fakePGConn) Close() error { return nil }

func (c *fakePGConn) Begin() (driver.Tx, error) {
	return nil, errors.New("fakepg: transactions unsupported")
}

func (c *fakePGConn) Ping(context.Context) error { return nil }

func (c *fakePGConn) QueryContext(_ context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	result, err := c.pg.query(query, args)
	if err != nil {
		return nil, err
	}
	if result.Err != nil {
		return nil, result.Err
	}
	return &fakePGRows{columns: result.Columns, rows: result.Rows}, nil
}

type fakePGRows struct {
	columns []string
	rows    [][]driver.Value
	next    int
}

func (r *fakePGRows) Columns() []string { return r.columns }

func (r *fakePGRows) Close() error { return nil }

func (r *fakePGRows) Next(dest []driver.Value) error {
	if r.next >= len(r.rows) {
		return io.EOF
	}
	copy(dest, r.rows[r.next])
	r.next++
	return nil
}
