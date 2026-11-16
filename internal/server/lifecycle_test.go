package server

import (
	"context"
	"io"
	"log/slog"
	"net/http/httptest"
	"testing"
	"time"
)

func TestReadinessDuringDrain(t *testing.T) {
	l := NewLifecycle(time.Minute)
	defer l.CancelRequests()
	r := New(slog.New(slog.NewTextHandler(io.Discard, nil)), l.Readiness(func(context.Context) error { return nil }))
	for _, code := range []int{200, 503} {
		w := httptest.NewRecorder()
		r.ServeHTTP(w, httptest.NewRequest("GET", "/readyz", nil))
		if w.Code != code {
			t.Fatalf("ready: %d", w.Code)
		}
		l.StartDrain()
	}
	w := httptest.NewRecorder()
	r.ServeHTTP(w, httptest.NewRequest("GET", "/healthz", nil))
	if w.Code != 200 {
		t.Fatal(w.Code)
	}
}
