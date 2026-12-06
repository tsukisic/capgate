package ledger

import (
	"database/sql"
	"encoding/json"
	"maps"
	"testing"
	"time"

	"github.com/tsukisic/capgate/internal/call"
	"github.com/tsukisic/capgate/internal/identity"
	"github.com/tsukisic/capgate/internal/pg/pgtest"
	"github.com/tsukisic/capgate/internal/pricing"
	"github.com/tsukisic/capgate/internal/protocol"
)

func TestPersistenceColumns(t *testing.T) {
	db := pgtest.Open(t)
	pool, err := db.DB()
	if err != nil {
		t.Fatal(err)
	}
	l := New(db)
	ctx := t.Context()
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	principal := identity.Principal{ProjectID: "project", ConsumerID: "consumer"}

	const requestSQL = "SELECT to_jsonb(r) FROM capgate.requests r WHERE id = $1"
	const attemptSQL = "SELECT to_jsonb(a) FROM capgate.attempts a WHERE request_id = $1 AND seq = $2"

	// Compare whole database rows independently of the ledger's read mapping.
	t.Run("chat protocol and reported zero usage", func(t *testing.T) {
		c := call.Call{ID: "reported", Protocol: protocol.ProtocolChat, Capability: "chat-default", StartedAt: start}
		if err := l.Start(ctx, c, principal, "", ""); err != nil {
			t.Fatal(err)
		}
		request := databaseJSON(t, `{
			"id":"reported", "parent_request_id":null, "trace_id":"",
			"project_id":"project", "consumer_id":"consumer", "caller_id":"consumer", "client":"",
			"kind":"chat", "capability":"chat-default", "protocol_in":"chat", "stream":false,
			"status":"running", "reject_reason":null, "reserved_amount":0,
			"input_tokens":null, "output_tokens":null, "usage_status":"unknown", "cost":null,
			"cached_tokens":null, "reasoning_tokens":null, "tool_call_id":null,
			"first_output_ms":null, "duration_ms":null, "started_at":"2026-01-01T00:00:00+00:00",
			"finished_at":null
		}`)
		assertDatabaseRow(t, pool.QueryRowContext(ctx, requestSQL, c.ID), request)

		later := start.Add(time.Second)
		out := call.Outcome{
			Usage: &call.Usage{}, FirstOutputAt: &start, EndedAt: later,
			Attempts: []call.Attempt{
				{Upstream: "first", Status: call.StatusUpstreamError, StartedAt: start, EndedAt: start},
				{
					Upstream: "second", Model: "fixture", Protocol: protocol.ProtocolResponses, HTTPStatus: 200,
					Status: call.StatusSucceeded, StartedAt: start, EndedAt: later, FirstByteAt: &start,
				},
			},
		}
		if err := l.Finish(c, out, pricing.Snapshot{}); err != nil {
			t.Fatal(err)
		}
		maps.Copy(request, databaseJSON(t, `{
			"status":"ok", "input_tokens":0, "output_tokens":0, "usage_status":"reported",
			"first_output_ms":0, "duration_ms":1000, "finished_at":"2026-01-01T00:00:01+00:00"
		}`))
		assertDatabaseRow(t, pool.QueryRowContext(ctx, requestSQL, c.ID), request)
		assertDatabaseRow(t, pool.QueryRowContext(ctx, attemptSQL, c.ID, 1), databaseJSON(t, `{
			"request_id":"reported", "seq":1, "upstream_id":"first", "upstream_model":"",
			"protocol_out":"", "outcome":"retryable_error", "http_status":0, "error":"upstream_error",
			"first_byte_ms":null, "duration_ms":0, "started_at":"2026-01-01T00:00:00+00:00"
		}`))
		assertDatabaseRow(t, pool.QueryRowContext(ctx, attemptSQL, c.ID, 2), databaseJSON(t, `{
			"request_id":"reported", "seq":2, "upstream_id":"second", "upstream_model":"fixture",
			"protocol_out":"responses", "outcome":"ok", "http_status":200, "error":"",
			"first_byte_ms":0, "duration_ms":1000, "started_at":"2026-01-01T00:00:00+00:00"
		}`))
	})

	t.Run("unknown usage clears stored values", func(t *testing.T) {
		c := call.Call{ID: "unknown", Capability: "chat-default", Protocol: protocol.ProtocolResponses, Stream: true, StartedAt: start}
		if err := l.Start(ctx, c, principal, "pi", "trace"); err != nil {
			t.Fatal(err)
		}
		// Seed values so the assertions detect a skipped NULL or zero update.
		if _, err := pool.ExecContext(ctx, `
			UPDATE capgate.requests SET input_tokens = 3, output_tokens = 7, cached_tokens = 2, reasoning_tokens = 5,
			  usage_status = 'reported', first_output_ms = 12, duration_ms = 50
			WHERE id = $1
		`, c.ID); err != nil {
			t.Fatal(err)
		}
		if err := l.Finish(c, call.Outcome{Status: call.StatusRejected, EndedAt: start}, pricing.Snapshot{}); err != nil {
			t.Fatal(err)
		}
		assertDatabaseRow(t, pool.QueryRowContext(ctx, requestSQL, c.ID), databaseJSON(t, `{
			"id":"unknown", "parent_request_id":null, "trace_id":"trace",
			"project_id":"project", "consumer_id":"consumer", "caller_id":"consumer", "client":"pi",
			"kind":"chat", "capability":"chat-default", "protocol_in":"responses", "stream":true,
			"status":"rejected", "reject_reason":null, "reserved_amount":0,
			"input_tokens":null, "output_tokens":null, "usage_status":"unknown", "cost":0,
			"cached_tokens":null, "reasoning_tokens":null, "tool_call_id":null,
			"first_output_ms":null, "duration_ms":0, "started_at":"2026-01-01T00:00:00+00:00",
			"finished_at":"2026-01-01T00:00:00+00:00"
		}`))
	})

	t.Run("tool_call_id persists and reads back", func(t *testing.T) {
		c := call.Call{ID: "tool-1", ToolCallID: "call-abc", Capability: "search_knowledge", StartedAt: start}
		if err := l.StartTool(ctx, c, principal, "mcp", "trace-tool"); err != nil {
			t.Fatal(err)
		}
		if err := l.FinishWithoutAttempts(c, call.RequestOK, start.Add(time.Second)); err != nil {
			t.Fatal(err)
		}
		got, _, _, err := l.Request(ctx, c.ID)
		if err != nil || got.ToolCallID == nil || *got.ToolCallID != "call-abc" {
			t.Fatalf("tool_call_id read back: %+v, %v", got, err)
		}
	})
}

func databaseJSON(t *testing.T, data string) map[string]any {
	t.Helper()
	var fields map[string]any
	if err := json.Unmarshal([]byte(data), &fields); err != nil {
		t.Fatal(err)
	}
	return fields
}

func assertDatabaseRow(t *testing.T, row *sql.Row, want map[string]any) {
	t.Helper()
	var raw string
	if err := row.Scan(&raw); err != nil {
		t.Fatal(err)
	}
	if got := databaseJSON(t, raw); !maps.Equal(got, want) {
		t.Errorf("database row: got %s, want %v", raw, want)
	}
}
