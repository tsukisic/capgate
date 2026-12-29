package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/tsukisic/capgate/internal/requestid"
)

func TestHealthAndRequestID(t *testing.T) {
	t.Parallel()
	var healthy atomic.Bool
	healthy.Store(true)
	ping := func(context.Context) error {
		if !healthy.Load() {
			return errors.New("database unavailable")
		}
		return nil
	}
	var logs bytes.Buffer
	r := New(slog.New(slog.NewJSONHandler(&logs, nil)), ping)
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
	healthy.Store(false)
	check("/readyz", 503)
	check("/healthz", 200)
}
