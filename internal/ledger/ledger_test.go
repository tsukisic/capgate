package ledger

import (
	"context"
	"github.com/tsukisic/gateway/internal/call"
	"github.com/tsukisic/gateway/internal/identity"
	"github.com/tsukisic/gateway/internal/pg/pgtest"
	"testing"
	"time"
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
	out := call.Outcome{Usage: &call.Usage{PromptTokens: 3, CompletionTokens: 7}, FirstByteAt: &now, EndedAt: now.Add(time.Second), Attempts: []call.Attempt{{Status: call.StatusSucceeded, StartedAt: now, EndedAt: now.Add(time.Second), FirstByteAt: &now, Upstream: "test"}}}
	if err := l.Finish(c, out); err != nil {
		t.Fatal(err)
	}
	var row struct {
		Status, Client, UsageStatus string
		InputTokens, OutputTokens   int64
		FirstOutputMs               *int
	}
	db.Raw("SELECT * FROM gw.requests WHERE id='completed'").Scan(&row)
	if row.Status != "ok" || row.Client != "pi" || row.UsageStatus != "reported" || row.InputTokens != 3 || row.OutputTokens != 7 || row.FirstOutputMs == nil {
		t.Fatalf("%+v", row)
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
