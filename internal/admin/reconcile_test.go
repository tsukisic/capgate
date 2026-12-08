package admin_test

import (
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/tsukisic/capgate/internal/admin"
	"github.com/tsukisic/capgate/internal/config"
	"github.com/tsukisic/capgate/internal/pg/pgtest"
	"github.com/tsukisic/capgate/internal/wallet"
)

func TestGetReconcileRejectsQueryParamsAndNilDB(t *testing.T) {
	h := admin.New(nil, config.Config{}, slog.New(slog.DiscardHandler))

	for _, path := range []string{
		"/admin/reconcile?repair=true",
		"/admin/reconcile?repair=false",
		"/admin/reconcile?unknown=1",
	} {
		rec := httptest.NewRecorder()
		h.GetReconcile(rec, httptest.NewRequest(http.MethodGet, path, nil))
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("%s: status=%d, want 400 (body=%s)", path, rec.Code, rec.Body.String())
		}
	}

	rec := httptest.NewRecorder()
	h.GetReconcile(rec, httptest.NewRequest(http.MethodGet, "/admin/reconcile", nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("nil db status=%d, want 503 (body=%s)", rec.Code, rec.Body.String())
	}
}

func TestReconcileThreePGInvariants(t *testing.T) {
	db := pgtest.Open(t)
	ctx := t.Context()

	exec := func(q string, args ...any) {
		t.Helper()
		if err := db.Exec(q, args...).Error; err != nil {
			t.Fatal(err)
		}
	}
	exec(`INSERT INTO capgate.projects (id, name) VALUES ('p1', 'P1')`)
	exec(`INSERT INTO capgate.plans (id, project_id, name, capabilities, max_concurrency) VALUES ('plan1', 'p1', 'Plan', '{}'::jsonb, 4)`)
	exec(`INSERT INTO capgate.consumers (id, project_id, plan_id, kind, name) VALUES ('alice', 'p1', 'plan1', 'end_user', 'Alice')`)
	exec(`INSERT INTO capgate.consumers (id, project_id, plan_id, kind, name) VALUES ('bob', 'p1', 'plan1', 'end_user', 'Bob')`)
	exec(`INSERT INTO capgate.wallets (consumer_id, balance) VALUES ('alice', 0), ('bob', 0)`)

	if _, err := wallet.TopUp(ctx, db, "alice", "tu-1", 5000); err != nil {
		t.Fatal(err)
	}
	if _, err := wallet.TopUp(ctx, db, "bob", "tu-bob", 5000); err != nil {
		t.Fatal(err)
	}

	now := time.Now().UTC()

	// 1. Clean baseline: settled terminal request + active running/admitting + zero-cost terminal.
	exec(`INSERT INTO capgate.requests (id, project_id, consumer_id, caller_id, kind, capability, status, cost, started_at, finished_at)
	      VALUES ('req-ok', 'p1', 'alice', 'alice', 'chat', 'chat-default', 'ok', 300, ?, ?)`, now, now)
	if _, err := wallet.ChargeTx(db, "alice", "req-ok", 300); err != nil {
		t.Fatal(err)
	}
	exec(`INSERT INTO capgate.requests (id, project_id, consumer_id, caller_id, kind, capability, status, cost, started_at, finished_at)
	      VALUES ('req-zero', 'p1', 'alice', 'alice', 'chat', 'chat-default', 'upstream_failed', 0, ?, ?)`, now, now)
	exec(`INSERT INTO capgate.requests (id, project_id, consumer_id, caller_id, kind, capability, status, reserved_amount, started_at)
	      VALUES ('req-run', 'p1', 'alice', 'alice', 'chat', 'chat-default', 'running', 200, ?)`, now)

	rep, err := admin.Reconcile(ctx, db)
	if err != nil {
		t.Fatalf("clean reconcile: %v", err)
	}
	if !rep.Clean || len(rep.WalletMismatches) != 0 || rep.UnsettledTerminalRequests != 0 || rep.OutboxBacklog != 0 {
		t.Fatalf("expected clean report, got %+v", rep)
	}

	// 2. Unsettled terminal requests:
	// (a) missing wallet_entries row
	exec(`INSERT INTO capgate.requests (id, project_id, consumer_id, caller_id, kind, capability, status, cost, started_at, finished_at)
	      VALUES ('req-missing-entry', 'p1', 'alice', 'alice', 'chat', 'chat-default', 'ok', 150, ?, ?)`, now, now)
	// (b) wallet_entries exists for request_id, but amount != -cost
	exec(`INSERT INTO capgate.requests (id, project_id, consumer_id, caller_id, kind, capability, status, cost, started_at, finished_at)
	      VALUES ('req-wrong-amount', 'p1', 'alice', 'alice', 'chat', 'chat-default', 'ok', 400, ?, ?)`, now, now)
	if _, err := wallet.ChargeTx(db, "alice", "req-wrong-amount", 399); err != nil {
		t.Fatal(err)
	}
	// (c) wallet_entries exists for request_id and amount == -cost, but wrong consumer_id
	exec(`INSERT INTO capgate.requests (id, project_id, consumer_id, caller_id, kind, capability, status, cost, started_at, finished_at)
	      VALUES ('req-wrong-consumer', 'p1', 'alice', 'alice', 'chat', 'chat-default', 'ok', 250, ?, ?)`, now, now)
	if _, err := wallet.ChargeTx(db, "bob", "req-wrong-consumer", 250); err != nil {
		t.Fatal(err)
	}

	// 3. Wallet mismatch: corrupt bob's cached wallet balance.
	exec(`UPDATE capgate.wallets SET balance = balance + 77 WHERE consumer_id = 'bob'`)

	// 4. Outbox backlog: 2 unpublished rows + 1 published row.
	exec(`INSERT INTO capgate.outbox (topic, key, payload) VALUES ('usage.v1', 'alice', '{"event_id":"e1"}'::jsonb)`)
	exec(`INSERT INTO capgate.outbox (topic, key, payload) VALUES ('usage.v1', 'alice', '{"event_id":"e2"}'::jsonb)`)
	exec(`INSERT INTO capgate.outbox (topic, key, payload, published_at) VALUES ('usage.v1', 'alice', '{"event_id":"e3"}'::jsonb, now())`)

	h := admin.New(nil, config.Config{}, slog.New(slog.DiscardHandler)).WithDB(db)
	rec := httptest.NewRecorder()
	h.GetReconcile(rec, httptest.NewRequest(http.MethodGet, "/admin/reconcile", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GetReconcile status=%d body=%s", rec.Code, rec.Body.String())
	}
	var dirty admin.ReconcileReport
	if err := json.Unmarshal(rec.Body.Bytes(), &dirty); err != nil {
		t.Fatal(err)
	}
	if dirty.Clean {
		t.Fatalf("expected dirty report, got %+v", dirty)
	}
	if len(dirty.WalletMismatches) != 1 || dirty.WalletMismatches[0].ConsumerID != "bob" || dirty.WalletMismatches[0].Diff != 77 {
		t.Fatalf("unexpected wallet_mismatches: %+v", dirty.WalletMismatches)
	}
	if dirty.UnsettledTerminalRequests != 3 {
		t.Fatalf("unsettled_terminal_requests=%d, want 3 (missing + wrong amount + wrong consumer)", dirty.UnsettledTerminalRequests)
	}
	if dirty.OutboxBacklog != 2 {
		t.Fatalf("outbox_backlog=%d, want 2", dirty.OutboxBacklog)
	}
}
