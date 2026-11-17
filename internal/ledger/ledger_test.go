package ledger

import (
	"context"
	"encoding/json"
	"github.com/tsukisic/gateway/internal/protocol"
	"github.com/tsukisic/gateway/internal/protocol/ir"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/tsukisic/gateway/internal/call"
	"github.com/tsukisic/gateway/internal/config"
	"github.com/tsukisic/gateway/internal/identity"
	"github.com/tsukisic/gateway/internal/pg/pgtest"
	"github.com/tsukisic/gateway/internal/proxy"
	"github.com/tsukisic/gateway/internal/route"
)

func TestPersistenceAndSweep(t *testing.T) {
	db := pgtest.Open(t)
	l := New(db)
	now := time.Now()
	p := identity.Principal{ProjectID: "default", ConsumerID: "me"}
	c := call.Call{ID: "completed", Capability: "chat", StartedAt: now}
	if err := l.Start(context.Background(), c, p, "pi", "trace"); err != nil {
		t.Fatal(err)
	}
	firstByte := now.Add(10 * time.Millisecond)
	firstOutput := now.Add(50 * time.Millisecond)
	out := call.Outcome{Usage: &call.Usage{PromptTokens: 3, CompletionTokens: 7}, FirstOutputAt: &firstOutput, EndedAt: now.Add(time.Second), Attempts: []call.Attempt{{Status: call.StatusSucceeded, StartedAt: now, EndedAt: now.Add(time.Second), FirstByteAt: &firstByte, Upstream: "test"}}}
	if err := l.Finish(c, out); err != nil {
		t.Fatal(err)
	}
	var row struct {
		Status, Client, UsageStatus string
		InputTokens, OutputTokens   int64
		FirstOutputMs               *int
	}
	db.Raw("SELECT * FROM gw.requests WHERE id='completed'").Scan(&row)
	if row.Status != "ok" || row.Client != "pi" || row.UsageStatus != "reported" || row.InputTokens != 3 || row.OutputTokens != 7 || row.FirstOutputMs == nil || *row.FirstOutputMs != 50 {
		t.Fatalf("%+v", row)
	}
	var attempt struct{ FirstByteMs *int }
	db.Raw("SELECT first_byte_ms FROM gw.attempts WHERE request_id='completed'").Scan(&attempt)
	if attempt.FirstByteMs == nil || *attempt.FirstByteMs != 10 {
		t.Fatalf("attempt timing: %+v", attempt)
	}
	var n int64
	db.Table("gw.attempts").Count(&n)
	if n != 1 {
		t.Fatal(n)
	}
	for _, id := range []string{"old", "fresh", "cancel"} {
		c.ID = id
		c.StartedAt = now
		if id == "old" {
			c.StartedAt = now.Add(-time.Hour)
		}
		if err := l.Start(context.Background(), c, p, "", ""); err != nil {
			t.Fatal(err)
		}
	}
	c.ID = "cancel"
	out.Attempts[0].Status = call.StatusClientCanceled
	if err := l.Finish(c, out); err != nil {
		t.Fatal(err)
	}
	if err := l.Sweep(context.Background(), now.Add(-time.Minute)); err != nil {
		t.Fatal(err)
	}
	for id, want := range map[string]string{"old": "abandoned", "fresh": "running", "cancel": "client_canceled", "completed": "ok"} {
		var got string
		db.Raw("SELECT status FROM gw.requests WHERE id=?", id).Scan(&got)
		if got != want {
			t.Fatalf("%s: %s", id, got)
		}
	}
}

func TestRoleFrameTiming(t *testing.T) {
	t.Setenv("TEST_TIMING_KEY", "fixture")
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"role\":\"assistant\",\"content\":\"\"}}]}\n\ndata: [DONE]\n\n")
	}))
	defer upstream.Close()
	ledger := New(pgtest.Open(t))
	invocation := call.Call{ID: "role-only", Capability: "chat", Stream: true, StartedAt: time.Now()}
	principal := identity.Principal{ProjectID: "default", ConsumerID: "me"}
	if err := ledger.Start(context.Background(), invocation, principal, "test", ""); err != nil {
		t.Fatal(err)
	}
	candidate := route.Candidate{Upstream: config.Upstream{BaseURL: upstream.URL, APIKeyEnv: "TEST_TIMING_KEY"}}
	outcome := proxy.New().Forward(httptest.NewRecorder(), httptest.NewRequest("POST", "/", nil), invocation, candidate, []byte(`{}`))
	if outcome.Status != call.StatusSucceeded || outcome.FirstOutputAt != nil || outcome.Attempts[0].FirstByteAt == nil {
		t.Fatalf("observation: %+v %+v", outcome, outcome.Attempts[0])
	}
	if err := ledger.Finish(invocation, outcome); err != nil {
		t.Fatal(err)
	}
	var timing struct {
		FirstByteMs   *int64
		FirstOutputMs *int64
	}
	ledger.db.Raw("SELECT a.first_byte_ms, r.first_output_ms FROM gw.requests r JOIN gw.attempts a ON a.request_id=r.id WHERE r.id=?", invocation.ID).Scan(&timing)
	if timing.FirstByteMs == nil || timing.FirstOutputMs != nil {
		t.Fatalf("stored timings: %+v", timing)
	}
}

func TestBuildRejectionPersistence(t *testing.T) {
	db := pgtest.Open(t)
	ledger := New(db)
	invocation := call.Call{ID: "build-rejected", Protocol: protocol.ProtocolChat, Capability: "test", StartedAt: time.Now()}
	if err := ledger.Start(context.Background(), invocation, identity.Principal{ProjectID: "default", ConsumerID: "me"}, "test", ""); err != nil {
		t.Fatal(err)
	}
	// Exercise construction failure at the typed request boundary with an invalid schema.
	request := proxy.Request{Protocol: protocol.ProtocolChat, IR: ir.Request{Tools: []ir.Tool{{Name: "bad", Parameters: json.RawMessage(`{`)}}}}
	candidate := route.Candidate{Upstream: config.Upstream{Protocol: protocol.ProtocolResponses}, Model: "m"}
	writer := httptest.NewRecorder()
	outcome := proxy.New().Dispatch(writer, httptest.NewRequest("POST", "/", nil), invocation, candidate, request)
	if writer.Code != 400 || outcome.Status != call.StatusRejected || len(outcome.Attempts) != 0 || outcome.EndedAt.Before(invocation.StartedAt) {
		t.Fatalf("%d %+v", writer.Code, outcome)
	}
	if err := ledger.Finish(invocation, outcome); err != nil {
		t.Fatal(err)
	}
	var row struct {
		Status     string
		DurationMs int64
		FinishedAt *time.Time
	}
	if err := db.Raw("select status,duration_ms,finished_at from gw.requests where id=?", invocation.ID).Scan(&row).Error; err != nil {
		t.Fatal(err)
	}
	if row.Status != "rejected" || row.DurationMs < 0 || row.FinishedAt == nil {
		t.Fatalf("%+v", row)
	}
	var count int64
	db.Table("gw.attempts").Where("request_id = ?", invocation.ID).Count(&count)
	if count != 0 {
		t.Fatalf("attempts %d", count)
	}
}
