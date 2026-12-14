package metrics

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

type noopConnector struct{}

func (noopConnector) Connect(context.Context) (driver.Conn, error) { return nil, driver.ErrBadConn }
func (noopConnector) Driver() driver.Driver                        { return nil }

func TestCollectorsAndDBStats(t *testing.T) {
	m := New()
	sqlDB := sql.OpenDB(noopConnector{})
	defer func() { _ = sqlDB.Close() }()
	m.RegisterDBStats(sqlDB, "capgate")

	rec := httptest.NewRecorder()
	m.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("status=%d, want 200", rec.Code)
	}
	body := rec.Body.String()
	for _, want := range []string{"go_goroutines", `go_sql_open_connections{db_name="capgate"}`} {
		if !strings.Contains(body, want) {
			t.Fatalf("/metrics missing %q", want)
		}
	}
}
