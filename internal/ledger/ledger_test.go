package ledger

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/tsukisic/capgate/internal/call"
	"github.com/tsukisic/capgate/internal/config"
	"github.com/tsukisic/capgate/internal/identity"
	"github.com/tsukisic/capgate/internal/pg/pgtest"
	"github.com/tsukisic/capgate/internal/pricing"
	"github.com/tsukisic/capgate/internal/protocol"
	"github.com/tsukisic/capgate/internal/protocol/chat"
	"github.com/tsukisic/capgate/internal/protocol/ir"
	"github.com/tsukisic/capgate/internal/proxy"
	"github.com/tsukisic/capgate/internal/route"
	"github.com/tsukisic/capgate/internal/upstreamslots"
	"gorm.io/gorm"
)

func TestPersistenceAndSweep(t *testing.T) {
	db := pgtest.Open(t)
	l := New(db)
	now := time.Now()
	p := identity.Principal{ProjectID: "default", ConsumerID: "me"}
	c := call.Call{ID: "completed", Protocol: protocol.ProtocolChat, Capability: "chat", StartedAt: now}
	if err := l.Start(t.Context(), c, p, "pi", "trace"); err != nil {
		t.Fatal(err)
	}
	firstByte := now.Add(10 * time.Millisecond)
	firstOutput := now.Add(50 * time.Millisecond)
	out := call.Outcome{Usage: &call.Usage{PromptTokens: 3, CompletionTokens: 7}, FirstOutputAt: &firstOutput, EndedAt: now.Add(time.Second), Attempts: []call.Attempt{{Status: call.StatusSucceeded, StartedAt: now, EndedAt: now.Add(time.Second), FirstByteAt: &firstByte, Upstream: "test"}}}
	if err := l.Finish(c, out, pricing.Snapshot{}); err != nil {
		t.Fatal(err)
	}
	var row struct {
		Status, Client, UsageStatus string
		InputTokens, OutputTokens   int64
		FirstOutputMs               *int
	}
	db.Raw("SELECT * FROM capgate.requests WHERE id='completed'").Scan(&row)
	if row.Status != "ok" || row.Client != "pi" || row.UsageStatus != "reported" || row.InputTokens != 3 || row.OutputTokens != 7 || row.FirstOutputMs == nil || *row.FirstOutputMs != 50 {
		t.Fatalf("%+v", row)
	}
	var attempt struct{ FirstByteMs *int }
	db.Raw("SELECT first_byte_ms FROM capgate.attempts WHERE request_id='completed'").Scan(&attempt)
	if attempt.FirstByteMs == nil || *attempt.FirstByteMs != 10 {
		t.Fatalf("attempt timing: %+v", attempt)
	}
	var n int64
	db.Table("capgate.attempts").Count(&n)
	if n != 1 {
		t.Fatal(n)
	}
	for _, id := range []string{"old", "fresh", "cancel"} {
		c.ID = id
		c.StartedAt = now
		if id == "old" {
			c.StartedAt = now.Add(-time.Hour)
		}
		if err := l.Start(t.Context(), c, p, "", ""); err != nil {
			t.Fatal(err)
		}
	}
	c.ID = "cancel"
	out.Attempts[0].Status = call.StatusClientCanceled
	if err := l.Finish(c, out, pricing.Snapshot{}); err != nil {
		t.Fatal(err)
	}
	if err := l.Sweep(t.Context(), now.Add(-time.Minute)); err != nil {
		t.Fatal(err)
	}
	for id, want := range map[string]string{"old": "abandoned", "fresh": "running", "cancel": "client_canceled", "completed": "ok"} {
		var got string
		db.Raw("SELECT status FROM capgate.requests WHERE id=?", id).Scan(&got)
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
	invocation := call.Call{ID: "role-only", Protocol: protocol.ProtocolChat, Capability: "chat", Stream: true, StartedAt: time.Now()}
	principal := identity.Principal{ProjectID: "default", ConsumerID: "me"}
	if err := ledger.Start(t.Context(), invocation, principal, "test", ""); err != nil {
		t.Fatal(err)
	}
	candidate := route.Candidate{Upstream: config.Upstream{BaseURL: upstream.URL, APIKeyEnv: "TEST_TIMING_KEY", Protocol: protocol.ProtocolChat}, Model: "m"}
	request := proxy.Request{Protocol: protocol.ProtocolChat, Raw: []byte(`{"model":"m","stream":true}`)}
	outcome := testProxy([]route.Candidate{candidate}).DispatchCandidates(httptest.NewRecorder(), httptest.NewRequest("POST", "/", nil), invocation, []route.Candidate{candidate}, request)
	if outcome.Status != call.StatusSucceeded || outcome.FirstOutputAt != nil || outcome.Attempts[0].FirstByteAt == nil {
		t.Fatalf("observation: %+v %+v", outcome, outcome.Attempts[0])
	}
	if err := ledger.Finish(invocation, outcome, pricing.Snapshot{}); err != nil {
		t.Fatal(err)
	}
	var timing struct {
		FirstByteMs   *int64
		FirstOutputMs *int64
	}
	ledger.db.Raw("SELECT a.first_byte_ms, r.first_output_ms FROM capgate.requests r JOIN capgate.attempts a ON a.request_id=r.id WHERE r.id=?", invocation.ID).Scan(&timing)
	if timing.FirstByteMs == nil || timing.FirstOutputMs != nil {
		t.Fatalf("stored timings: %+v", timing)
	}
}

func TestBuildRejectionPersistence(t *testing.T) {
	db := pgtest.Open(t)
	ledger := New(db)
	invocation := call.Call{ID: "build-rejected", Protocol: protocol.ProtocolChat, Capability: "test", StartedAt: time.Now()}
	if err := ledger.Start(t.Context(), invocation, identity.Principal{ProjectID: "default", ConsumerID: "me"}, "test", ""); err != nil {
		t.Fatal(err)
	}
	// Exercise construction failure at the typed request boundary with an invalid schema.
	request := proxy.Request{Protocol: protocol.ProtocolChat, IR: ir.Request{Tools: []ir.Tool{{Name: "bad", Parameters: json.RawMessage(`{`)}}}}
	candidate := route.Candidate{Upstream: config.Upstream{Protocol: protocol.ProtocolResponses}, Model: "m"}
	writer := httptest.NewRecorder()
	outcome := testProxy([]route.Candidate{candidate}).DispatchCandidates(writer, httptest.NewRequest("POST", "/", nil), invocation, []route.Candidate{candidate}, request)
	if writer.Code != 400 || outcome.Status != call.StatusRejected || len(outcome.Attempts) != 0 || outcome.EndedAt.Before(invocation.StartedAt) {
		t.Fatalf("%d %+v", writer.Code, outcome)
	}
	if err := ledger.Finish(invocation, outcome, pricing.Snapshot{}); err != nil {
		t.Fatal(err)
	}
	var row struct {
		Status     string
		DurationMs int64
		FinishedAt *time.Time
	}
	if err := db.Raw("select status,duration_ms,finished_at from capgate.requests where id=?", invocation.ID).Scan(&row).Error; err != nil {
		t.Fatal(err)
	}
	if row.Status != "rejected" || row.DurationMs < 0 || row.FinishedAt == nil {
		t.Fatalf("%+v", row)
	}
	var count int64
	db.Table("capgate.attempts").Where("request_id = ?", invocation.ID).Count(&count)
	if count != 0 {
		t.Fatalf("attempts %d", count)
	}
}

func TestCancellationBeforeFirstAttemptPersistence(t *testing.T) {
	db := pgtest.Open(t)
	accounting := New(db)
	principal := identity.Principal{ProjectID: "default", ConsumerID: "me"}
	raw := []byte(`{"model":"cap","messages":[{"role":"user","content":"hello"}]}`)
	parsed, err := chat.Parse(raw)
	if err != nil {
		t.Fatal(err)
	}
	request := proxy.Request{Protocol: protocol.ProtocolChat, Raw: raw, IR: parsed}
	candidates := []route.Candidate{{Upstream: config.Upstream{Protocol: protocol.ProtocolChat}, Model: "fixture"}}
	for _, tc := range []struct {
		name   string
		cause  error
		status call.RequestStatus
	}{
		{"client", context.Canceled, call.RequestClientCanceled},
		{"deadline", context.DeadlineExceeded, call.RequestUpstreamFailed},
		{"shutdown", call.ErrShutdown, call.RequestUpstreamFailed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			invocation := call.Call{ID: tc.name, Protocol: protocol.ProtocolChat, Capability: "cap", StartedAt: time.Now()}
			if err := accounting.Start(t.Context(), invocation, principal, "test", ""); err != nil {
				t.Fatal(err)
			}
			var ctx context.Context
			if errors.Is(tc.cause, context.DeadlineExceeded) {
				deadlineCtx, stop := context.WithDeadline(t.Context(), invocation.StartedAt)
				defer stop()
				ctx = deadlineCtx
			} else {
				canceledCtx, cancel := context.WithCancelCause(t.Context())
				cancel(tc.cause)
				ctx = canceledCtx
			}
			r := httptest.NewRequest(http.MethodPost, "/", nil).WithContext(ctx)
			out := testProxy(candidates).DispatchCandidates(httptest.NewRecorder(), r, invocation, candidates, request)
			if err := accounting.Finish(invocation, out, pricing.Snapshot{}); err != nil {
				t.Fatal(err)
			}
			var row struct {
				Status     call.RequestStatus
				DurationMs *int64
				FinishedAt *time.Time
			}
			if err := db.Raw("SELECT status, duration_ms, finished_at FROM capgate.requests WHERE id = ?", invocation.ID).Scan(&row).Error; err != nil {
				t.Fatal(err)
			}
			if row.Status != tc.status || row.DurationMs == nil || *row.DurationMs < 0 || row.FinishedAt == nil {
				t.Fatalf("request row: %+v", row)
			}
			var attempts int64
			if err := db.Table("capgate.attempts").Where("request_id = ?", invocation.ID).Count(&attempts).Error; err != nil {
				t.Fatal(err)
			}
			if attempts != 0 {
				t.Fatalf("stored %d attempts, want 0", attempts)
			}
		})
	}
}

func TestFallbackAttemptsPersistence(t *testing.T) {
	t.Setenv("TEST_FALLBACK_KEY", "fixture")
	db := pgtest.Open(t)
	accounting := New(db)
	bad := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(500) }))
	defer bad.Close()
	good := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = fmt.Fprint(w, `{"choices":[{"message":{"content":"hello"},"finish_reason":"stop"}]}`)
	}))
	defer good.Close()
	invocation := call.Call{ID: "fallback", Protocol: protocol.ProtocolChat, StartedAt: time.Now()}
	if err := accounting.Start(t.Context(), invocation, identity.Principal{ProjectID: "default", ConsumerID: "me"}, "test", ""); err != nil {
		t.Fatal(err)
	}
	raw := []byte(`{"model":"cap","messages":[{"role":"user","content":"hello"}]}`)
	parsed, err := chat.Parse(raw)
	if err != nil {
		t.Fatal(err)
	}
	candidates := []route.Candidate{}
	for _, url := range []string{bad.URL, good.URL} {
		candidates = append(candidates, route.Candidate{Model: "m", Upstream: config.Upstream{ID: "fixture", BaseURL: url, Protocol: protocol.ProtocolChat, APIKeyEnv: "TEST_FALLBACK_KEY"}})
	}
	out := testProxy(candidates).DispatchCandidates(httptest.NewRecorder(), httptest.NewRequest("POST", "/", nil), invocation, candidates, proxy.Request{Protocol: protocol.ProtocolChat, Raw: raw, IR: parsed})
	if err := accounting.Finish(invocation, out, pricing.Snapshot{}); err != nil {
		t.Fatal(err)
	}
	var rows []struct {
		Seq     int
		Outcome string
	}
	if err := db.Raw("SELECT seq,outcome FROM capgate.attempts WHERE request_id=? ORDER BY seq", invocation.ID).Scan(&rows).Error; err != nil {
		t.Fatal(err)
	}
	if len(rows) != 2 || rows[0].Seq != 1 || rows[0].Outcome != "retryable_error" || rows[1].Seq != 2 || rows[1].Outcome != "ok" {
		t.Fatalf("%+v", rows)
	}
	var status string
	db.Raw("SELECT status FROM capgate.requests WHERE id=?", invocation.ID).Scan(&status)
	if status != "ok" {
		t.Fatal(status)
	}
}

func testProxy(candidates []route.Candidate) *proxy.Proxy {
	upstreams := make([]config.Upstream, 0, len(candidates))
	for _, candidate := range candidates {
		upstream := candidate.Upstream
		upstream.MaxConcurrency = 1
		upstreams = append(upstreams, upstream)
	}
	return proxy.New(upstreamslots.New(upstreams))
}

func TestSweepWithAdvisoryLockSkipsConcurrentWorker(t *testing.T) {
	db := pgtest.Open(t)
	ctx := t.Context()
	l := New(db)

	old := time.Now().Add(-time.Hour)
	p := identity.Principal{ProjectID: "default", ConsumerID: "me"}
	if err := l.StartAdmitting(ctx, call.Call{ID: "adv-adm-1", Protocol: protocol.ProtocolChat, Capability: "chat", StartedAt: old}, p, "", ""); err != nil {
		t.Fatal(err)
	}

	// Hold the sweep advisory lock on a separate dedicated connection.
	sqlDB, err := db.DB()
	if err != nil {
		t.Fatal(err)
	}
	holder, err := sqlDB.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = holder.Close() }()

	const (
		tryLockSQL = `SELECT pg_try_advisory_lock($1)`
		unlockSQL  = `SELECT pg_advisory_unlock($1)`
	)

	var locked bool
	if err := holder.QueryRowContext(ctx, tryLockSQL, sweepAdvisoryLockKey).Scan(&locked); err != nil || !locked {
		t.Fatalf("holder failed to acquire sweep advisory lock: locked=%t err=%v", locked, err)
	}

	// While held, SweepWithAdvisoryLock must skip without sweeping.
	res, err := l.SweepWithAdvisoryLock(ctx, time.Now().Add(-time.Minute), time.Now().Add(-time.Minute))
	if err != nil || !res.Skipped || res.AdmittingAbandoned != 0 || res.RunningAbandoned != 0 {
		t.Fatalf("expected skipped sweep while lock held, got res=%+v err=%v", res, err)
	}

	// Release lock on the same dedicated connection.
	if _, err := holder.ExecContext(ctx, unlockSQL, sweepAdvisoryLockKey); err != nil {
		t.Fatal(err)
	}

	// Now SweepWithAdvisoryLock must acquire, sweep the overdue admitting row, and release.
	res, err = l.SweepWithAdvisoryLock(ctx, time.Now().Add(-time.Minute), time.Now().Add(-time.Minute))
	if err != nil || res.Skipped || res.AdmittingAbandoned != 1 {
		t.Fatalf("expected sweep to abandon 1 admitting row, got res=%+v err=%v", res, err)
	}

	// Verify lock was released by acquiring it again on holder.
	if err := holder.QueryRowContext(ctx, tryLockSQL, sweepAdvisoryLockKey).Scan(&locked); err != nil || !locked {
		t.Fatalf("sweep advisory lock was not released: locked=%t err=%v", locked, err)
	}
	_, _ = holder.ExecContext(ctx, unlockSQL, sweepAdvisoryLockKey)
}

func TestSweepWithAdvisoryLockPreservesPartialResultOnError(t *testing.T) {
	db := pgtest.Open(t)
	ctx := t.Context()
	boom := errors.New("settlement hook failed")
	l := New(db).WithSettlementHook(func(_ *gorm.DB, _ SettlementEvent) error {
		return boom
	})

	old := time.Now().Add(-time.Hour)
	p := identity.Principal{ProjectID: "default", ConsumerID: "me"}
	if err := l.StartAdmitting(ctx, call.Call{ID: "adv-partial-adm", Protocol: protocol.ProtocolChat, Capability: "chat", StartedAt: old}, p, "", ""); err != nil {
		t.Fatal(err)
	}
	if err := l.StartAdmitting(ctx, call.Call{ID: "adv-partial-run", Protocol: protocol.ProtocolChat, Capability: "chat", StartedAt: old, ReservedAmount: 100}, p, "", ""); err != nil {
		t.Fatal(err)
	}
	if won, err := l.PromoteToRunning(ctx, "adv-partial-run"); err != nil || !won {
		t.Fatalf("PromoteToRunning: won=%t err=%v", won, err)
	}

	res, err := l.SweepWithAdvisoryLock(ctx, time.Now().Add(-time.Minute), time.Now().Add(-time.Minute))
	if !errors.Is(err, boom) {
		t.Fatalf("expected boom error, got %v", err)
	}
	if res.Skipped || res.AdmittingAbandoned != 1 || res.RunningAbandoned != 0 {
		t.Fatalf("expected partial result with AdmittingAbandoned=1 preserved on error, got %+v", res)
	}
}

func TestFinishSanitizesNegativeUsageWithoutRollingBack(t *testing.T) {
	db := pgtest.Open(t)
	ctx := t.Context()

	var events []SettlementEvent
	l := New(db).WithSettlementHook(func(_ *gorm.DB, ev SettlementEvent) error {
		if ev.InputTokens < 0 || ev.OutputTokens < 0 || ev.CachedTokens < 0 || ev.ReasoningTokens < 0 {
			return errors.New("negative tokens rejected by outbox")
		}
		events = append(events, ev)
		return nil
	})
	p := identity.Principal{ProjectID: "default", ConsumerID: "me"}
	now := time.Now()

	// 1. Token-priced capability with negative prompt_tokens: pricing returns error (NULL cost),
	//    yet terminal status commits and emits valid non-negative zero-cost event (never left running for Sweep).
	c1 := call.Call{ID: "neg-token-1", Protocol: protocol.ProtocolEmbedding, Capability: "embed", ReservedAmount: 300, StartedAt: now}
	if err := l.Start(ctx, c1, p, "", ""); err != nil {
		t.Fatal(err)
	}
	out1 := call.Outcome{
		Status:  call.StatusSucceeded,
		EndedAt: now.Add(10 * time.Millisecond),
		Usage:   &call.Usage{PromptTokens: -5, TotalTokens: -5},
		Attempts: []call.Attempt{{
			Upstream: "u1", Model: "m1", Protocol: protocol.ProtocolEmbedding,
			Status: call.StatusSucceeded, StartedAt: now, EndedAt: now.Add(10 * time.Millisecond),
			Usage: &call.Usage{PromptTokens: -5, TotalTokens: -5},
		}},
	}
	res1, err1 := l.FinishWithResult(c1, out1, pricing.NewSnapshot(pricing.Rates{Currency: "CNY", InputPerMTok: 1000}))
	if err1 == nil {
		t.Fatal("expected pricing error for negative token count")
	}
	if !res1.Won || res1.Cost != nil {
		t.Fatalf("expected terminal commit with NULL cost, got res=%+v", res1)
	}
	var st1, usageSt1 string
	var cost1 *int64
	if err := db.Raw(`SELECT status, usage_status, cost FROM capgate.requests WHERE id = ?`, c1.ID).Row().Scan(&st1, &usageSt1, &cost1); err != nil {
		t.Fatal(err)
	}
	if st1 != string(call.RequestOK) || usageSt1 != "unknown" || cost1 != nil {
		t.Fatalf("request row after negative token finish: status=%q usage_status=%q cost=%v", st1, usageSt1, cost1)
	}

	// 1b. Only total_tokens is negative (prompt/completion non-negative): pricing must STILL reject
	//     with NULL cost so usage_status="unknown" never coexists with a positive token charge.
	c1b := call.Call{ID: "neg-total-only", Protocol: protocol.ProtocolChat, Capability: "chat", ReservedAmount: 300, StartedAt: now}
	if err := l.Start(ctx, c1b, p, "", ""); err != nil {
		t.Fatal(err)
	}
	out1b := call.Outcome{
		Status:  call.StatusSucceeded,
		EndedAt: now.Add(10 * time.Millisecond),
		Usage:   &call.Usage{PromptTokens: 10, CompletionTokens: 5, TotalTokens: -1},
		Attempts: []call.Attempt{{
			Upstream: "u1", Model: "m1", Protocol: protocol.ProtocolChat,
			Status: call.StatusSucceeded, StartedAt: now, EndedAt: now.Add(10 * time.Millisecond),
			Usage: &call.Usage{PromptTokens: 10, CompletionTokens: 5, TotalTokens: -1},
		}},
	}
	res1b, err1b := l.FinishWithResult(c1b, out1b, pricing.NewSnapshot(pricing.Rates{Currency: "CNY", InputPerMTok: 1000, OutputPerMTok: 2000}))
	if err1b == nil {
		t.Fatal("expected pricing error when only total_tokens is negative")
	}
	if !res1b.Won || res1b.Cost != nil {
		t.Fatalf("expected terminal commit with NULL cost when total_tokens<0, got res=%+v", res1b)
	}

	// 2. Per-call priced capability with negative usage still charges fixed per_call and commits cleanly.
	c2 := call.Call{ID: "neg-percall-1", Protocol: protocol.ProtocolChat, Capability: "fixed", ReservedAmount: 500, StartedAt: now}
	if err := l.Start(ctx, c2, p, "", ""); err != nil {
		t.Fatal(err)
	}
	out2 := out1
	out2.Attempts = []call.Attempt{{
		Upstream: "u1", Model: "m1", Protocol: protocol.ProtocolChat,
		Status: call.StatusSucceeded, StartedAt: now, EndedAt: now.Add(10 * time.Millisecond),
		Usage: &call.Usage{PromptTokens: -2},
	}}
	res2, err2 := l.FinishWithResult(c2, out2, pricing.NewSnapshot(pricing.Rates{Currency: "CNY", PerCall: 500}))
	if err2 != nil || !res2.Won || res2.Cost == nil || *res2.Cost != 500 {
		t.Fatalf("per-call finish with negative usage: res=%+v err=%v", res2, err2)
	}
	if len(events) != 3 || events[0].Cost != 0 || events[1].Cost != 0 || events[2].Cost != 500 {
		t.Fatalf("unexpected settlement events: %+v", events)
	}
}

func TestAbortBeforeDispatchWithReleaseCoversAdmittingAndRunning(t *testing.T) {
	db := pgtest.Open(t)
	ctx := t.Context()

	var events []SettlementEvent
	l := New(db).WithSettlementHook(func(_ *gorm.DB, ev SettlementEvent) error {
		events = append(events, ev)
		return nil
	})
	p := identity.Principal{ProjectID: "default", ConsumerID: "me"}
	now := time.Now()

	// Case 1: still admitting.
	if err := l.StartAdmitting(ctx, call.Call{ID: "abort-adm", Protocol: protocol.ProtocolChat, Capability: "chat", ReservedAmount: 200, StartedAt: now}, p, "", ""); err != nil {
		t.Fatal(err)
	}
	if won, err := l.AbortBeforeDispatchWithRelease(ctx, "abort-adm", "promote_failed"); err != nil || !won {
		t.Fatalf("AbortBeforeDispatchWithRelease(admitting): won=%t err=%v", won, err)
	}

	// Case 2: PromoteToRunning already committed running before connection dropped.
	if err := l.StartAdmitting(ctx, call.Call{ID: "abort-run", Protocol: protocol.ProtocolChat, Capability: "chat", ReservedAmount: 300, StartedAt: now}, p, "", ""); err != nil {
		t.Fatal(err)
	}
	if won, err := l.PromoteToRunning(ctx, "abort-run"); err != nil || !won {
		t.Fatalf("PromoteToRunning: won=%t err=%v", won, err)
	}
	if won, err := l.AbortBeforeDispatchWithRelease(ctx, "abort-run", "promote_failed"); err != nil || !won {
		t.Fatalf("AbortBeforeDispatchWithRelease(running): won=%t err=%v", won, err)
	}
	if len(events) != 2 || !events[0].ReleaseOnly || !events[1].ReleaseOnly || events[0].Cost != 0 || events[1].Cost != 0 {
		t.Fatalf("expected 2 zero-cost release events, got %+v", events)
	}
	for _, id := range []string{"abort-adm", "abort-run"} {
		var status string
		var cost int64
		if err := db.Raw(`SELECT status, cost FROM capgate.requests WHERE id = ?`, id).Row().Scan(&status, &cost); err != nil {
			t.Fatal(err)
		}
		if status != string(call.RequestRejected) || cost != 0 {
			t.Fatalf("row %s: status=%q cost=%d, want rejected/0", id, status, cost)
		}
	}
}

func TestFinishSettlementEventAIMetrics(t *testing.T) {
	db := pgtest.Open(t)
	ctx := t.Context()

	var events []SettlementEvent
	l := New(db).WithSettlementHook(func(_ *gorm.DB, ev SettlementEvent) error {
		events = append(events, ev)
		return nil
	})
	p := identity.Principal{ProjectID: "default", ConsumerID: "me"}
	base := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)

	// 1. Positive TTFT + rerouted + cached/reasoning tokens.
	c1 := call.Call{ID: "ai-pos", Protocol: protocol.ProtocolChat, Capability: "chat-default", StartedAt: base}
	if err := l.Start(ctx, c1, p, "c", "t"); err != nil {
		t.Fatal(err)
	}
	firstOut1 := base.Add(25 * time.Millisecond)
	okAttempt := func(firstOut *time.Time, endedAt time.Time) []call.Attempt {
		return []call.Attempt{{
			Upstream: "u1", Model: "m1", Status: call.StatusSucceeded, HTTPStatus: 200,
			FirstOutputAt: firstOut, StartedAt: base, EndedAt: endedAt,
		}}
	}
	if _, err := l.FinishWithResult(c1, call.Outcome{
		Status:        call.StatusSucceeded,
		Rerouted:      true,
		FirstOutputAt: &firstOut1,
		EndedAt:       base.Add(100 * time.Millisecond),
		Attempts:      okAttempt(&firstOut1, base.Add(100*time.Millisecond)),
		Usage: &call.Usage{
			PromptTokens:     100,
			CompletionTokens: 30,
			TotalTokens:      130,
			CachedTokens:     new(int64(40)),
			ReasoningTokens:  new(int64(15)),
		},
	}, pricing.Snapshot{}); err != nil {
		t.Fatal(err)
	}

	// 2. Explicit 0ms TTFT (FirstOutputAt == StartedAt) -> non-nil *0.
	c2 := call.Call{ID: "ai-zero", Protocol: protocol.ProtocolChat, Capability: "chat-default", StartedAt: base}
	if err := l.Start(ctx, c2, p, "c", "t"); err != nil {
		t.Fatal(err)
	}
	if _, err := l.FinishWithResult(c2, call.Outcome{
		Status:        call.StatusSucceeded,
		FirstOutputAt: &base,
		EndedAt:       base.Add(10 * time.Millisecond),
		Attempts:      okAttempt(&base, base.Add(10*time.Millisecond)),
	}, pricing.Snapshot{}); err != nil {
		t.Fatal(err)
	}

	// 3. Clock-skew negative FirstOutputAt (both -5ms and sub-millisecond -500µs) -> NULL in DB and nil on SettlementEvent.
	c3 := call.Call{ID: "ai-skew", Protocol: protocol.ProtocolChat, Capability: "chat-default", StartedAt: base}
	if err := l.Start(ctx, c3, p, "c", "t"); err != nil {
		t.Fatal(err)
	}
	skewOut := base.Add(-5 * time.Millisecond)
	if _, err := l.FinishWithResult(c3, call.Outcome{
		Status:        call.StatusSucceeded,
		FirstOutputAt: &skewOut,
		EndedAt:       base.Add(10 * time.Millisecond),
		Attempts:      okAttempt(&skewOut, base.Add(10*time.Millisecond)),
	}, pricing.Snapshot{}); err != nil {
		t.Fatal(err)
	}

	c3Sub := call.Call{ID: "ai-skew-subms", Protocol: protocol.ProtocolChat, Capability: "chat-default", StartedAt: base}
	if err := l.Start(ctx, c3Sub, p, "c", "t"); err != nil {
		t.Fatal(err)
	}
	subSkewOut := base.Add(-500 * time.Microsecond)
	if _, err := l.FinishWithResult(c3Sub, call.Outcome{
		Status:        call.StatusSucceeded,
		FirstOutputAt: &subSkewOut,
		EndedAt:       base.Add(10 * time.Millisecond),
		Attempts:      okAttempt(&subSkewOut, base.Add(10*time.Millisecond)),
	}, pricing.Snapshot{}); err != nil {
		t.Fatal(err)
	}

	// 4. ReleaseOnly undelivered failed call -> ReleaseOnly=true, Rerouted=false, FirstOutputMs=nil.
	c4 := call.Call{ID: "ai-rel", Protocol: protocol.ProtocolChat, Capability: "chat-default", ReservedAmount: 100, StartedAt: base}
	if err := l.Start(ctx, c4, p, "c", "t"); err != nil {
		t.Fatal(err)
	}
	if _, err := l.FinishWithResult(c4, call.Outcome{
		Status:   call.StatusUpstreamError,
		Rerouted: true, // even if set on a non-usage outcome, release-only clears it
		EndedAt:  base.Add(10 * time.Millisecond),
	}, pricing.Snapshot{}); err != nil {
		t.Fatal(err)
	}

	// 5. Partial delivered stream without usage (broken_after_output) -> zero-cost usage observation preserving Rerouted & FirstOutputMs.
	c5 := call.Call{ID: "ai-partial", Protocol: protocol.ProtocolChat, Capability: "chat-default", ReservedAmount: 100, StartedAt: base}
	if err := l.Start(ctx, c5, p, "c", "t"); err != nil {
		t.Fatal(err)
	}
	partialOut := base.Add(35 * time.Millisecond)
	if _, err := l.FinishWithResult(c5, call.Outcome{
		Status:        call.StatusBrokenStream,
		Rerouted:      true,
		FirstOutputAt: &partialOut,
		EndedAt:       base.Add(80 * time.Millisecond),
		Attempts: []call.Attempt{
			{Upstream: "u1", Model: "m1", Status: call.StatusUpstreamError, HTTPStatus: 503, StartedAt: base, EndedAt: base.Add(10 * time.Millisecond)},
			{Upstream: "u2", Model: "m2", Status: call.StatusBrokenStream, HTTPStatus: 200, FirstOutputAt: &partialOut, StartedAt: base.Add(10 * time.Millisecond), EndedAt: base.Add(80 * time.Millisecond)},
		},
	}, pricing.Snapshot{}); err != nil {
		t.Fatal(err)
	}

	if len(events) != 6 {
		t.Fatalf("events len = %d, want 6", len(events))
	}
	if !events[0].Rerouted || events[0].CachedTokens != 40 || events[0].ReasoningTokens != 15 ||
		events[0].FirstOutputMs == nil || *events[0].FirstOutputMs != 25 {
		t.Fatalf("event 0 mismatch: %+v", events[0])
	}
	if events[1].Rerouted || events[1].FirstOutputMs == nil || *events[1].FirstOutputMs != 0 {
		t.Fatalf("event 1 (0ms) mismatch: %+v", events[1])
	}
	if events[2].FirstOutputMs != nil {
		t.Fatalf("event 2 (negative clock skew) should have nil FirstOutputMs: %+v", events[2])
	}
	if events[3].FirstOutputMs != nil {
		t.Fatalf("event 3 (sub-ms negative clock skew) should have nil FirstOutputMs: %+v", events[3])
	}
	for _, reqID := range []string{"ai-skew", "ai-skew-subms"} {
		var row struct{ FirstOutputMs *int64 }
		if err := db.Raw(`SELECT first_output_ms FROM capgate.requests WHERE id = ?`, reqID).Scan(&row).Error; err != nil {
			t.Fatal(err)
		}
		if row.FirstOutputMs != nil {
			t.Fatalf("request %s stored non-nil negative first_output_ms: %d", reqID, *row.FirstOutputMs)
		}
	}
	if !events[4].ReleaseOnly || events[4].Rerouted || events[4].FirstOutputMs != nil {
		t.Fatalf("event 4 (release-only) mismatch: %+v", events[4])
	}
	if events[5].ReleaseOnly || events[5].Cost != 0 || !events[5].Rerouted || events[5].FirstOutputMs == nil || *events[5].FirstOutputMs != 35 {
		t.Fatalf("event 5 (partial delivered stream without usage) mismatch: %+v", events[5])
	}
}
