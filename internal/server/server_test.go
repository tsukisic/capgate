package server

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/tsukisic/capgate/internal/pg/pgtest"
	"github.com/tsukisic/capgate/internal/requestid"
)

func TestMigrationDefaults(t *testing.T) {
	db := pgtest.Open(t)
	var count int64
	if err := db.Table("capgate.projects").Where("id = ?", "default").Count(&count).Error; err != nil || count != 1 {
		t.Fatalf("default project: count=%d err=%v", count, err)
	}
	if err := db.Table("capgate.consumers").Where("project_id = ?", "default").Count(&count).Error; err != nil || count != 2 {
		t.Fatalf("consumers: count=%d err=%v", count, err)
	}
}

func TestHealthAndRequestID(t *testing.T) {
	db := pgtest.Open(t)
	pool, err := db.DB()
	if err != nil {
		t.Fatal(err)
	}
	var logs bytes.Buffer
	r := New(slog.New(slog.NewJSONHandler(&logs, nil)), pool.PingContext)
	r.GET("/context", func(c *gin.Context) { c.String(200, requestid.FromContext(c.Request.Context())) })
	check := func(path string, status int) string {
		t.Helper()
		logs.Reset()
		w := httptest.NewRecorder()
		req := httptest.NewRequest("GET", path, nil).WithContext(t.Context())
		req.Header.Set("X-Request-Id", "untrusted")
		r.ServeHTTP(w, req)
		id := w.Header().Get("X-Request-Id")
		if w.Code != status || id == "" || id == "untrusted" {
			t.Fatalf("%s: status=%d id=%s", path, w.Code, id)
		}
		var event map[string]any
		if err := json.Unmarshal(logs.Bytes(), &event); err != nil {
			t.Fatal(err)
		}
		if event["request_id"] != id {
			t.Fatal("log request_id mismatch")
		}
		if path == "/context" && w.Body.String() != id {
			t.Fatal("context request_id mismatch")
		}
		return id
	}
	first := check("/healthz", 200)
	if first == check("/healthz", 200) {
		t.Fatal("request IDs reused")
	}
	check("/context", 200)
	check("/readyz", 200)
	if err := pool.Close(); err != nil {
		t.Fatal(err)
	}
	check("/readyz", 503)
	check("/healthz", 200)
}
