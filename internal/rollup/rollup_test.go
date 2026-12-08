package rollup_test

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"testing"
	"time"

	"github.com/tsukisic/capgate/internal/outbox"
	"github.com/tsukisic/capgate/internal/pg/pgtest"
	"github.com/tsukisic/capgate/internal/rollup"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestRollupProcessPartitionSkipsReleaseEventsWithoutWarning(t *testing.T) {
	var logs bytes.Buffer
	proc := rollup.NewProcessor(nil, rollup.Config{}, slog.New(slog.NewJSONHandler(&logs, nil)))

	rawRel, err := json.Marshal(outbox.UsageEvent{
		EventID:    "ev-rel",
		EventType:  outbox.UsageEventTypeRelease,
		RequestID:  "req-rel",
		ConsumerID: "alice",
		Capability: "chat-default",
		Cost:       0,
		FinishedAt: time.Now().UTC(),
	})
	if err != nil {
		t.Fatal(err)
	}
	rawSync, err := json.Marshal(outbox.UsageEvent{
		EventID:    "ev-sync",
		EventType:  outbox.UsageEventTypeWalletSync,
		RequestID:  "topup:1",
		ConsumerID: "alice",
		Cost:       0,
		FinishedAt: time.Now().UTC(),
	})
	if err != nil {
		t.Fatal(err)
	}
	rec := &kgo.Record{Topic: "usage.v1", Partition: 0, Offset: 5, Key: []byte("alice"), Value: rawRel}
	recSync := &kgo.Record{Topic: "usage.v1", Partition: 0, Offset: 6, Key: []byte("alice"), Value: rawSync}
	prefix, pending, err := proc.ProcessPartition(t.Context(), []*kgo.Record{rec, recSync})
	if err != nil || prefix != recSync || len(pending) != 0 {
		t.Fatalf("ProcessPartition release+wallet_sync: prefix=%v pending=%d err=%v", prefix, len(pending), err)
	}
	if logs.Len() != 0 {
		t.Fatalf("release event should be skipped silently without warning logs, got: %s", logs.String())
	}

	// Normal usage events missing cost or with null cost must be skipped as malformed
	// (matching settler poison classification) instead of incrementing usage_daily.
	badMissingCost := &kgo.Record{
		Topic: "usage.v1", Partition: 0, Offset: 7, Key: []byte("alice"),
		Value: []byte(`{"event_id":"ev-miss-cost","request_id":"req-1","consumer_id":"alice","capability":"chat-default","finished_at":"2026-11-25T10:00:00Z"}`),
	}
	badNullCost := &kgo.Record{
		Topic: "usage.v1", Partition: 0, Offset: 8, Key: []byte("alice"),
		Value: []byte(`{"event_id":"ev-null-cost","request_id":"req-2","consumer_id":"alice","capability":"chat-default","cost":null,"finished_at":"2026-11-25T10:00:00Z"}`),
	}
	prefix, pending, err = proc.ProcessPartition(t.Context(), []*kgo.Record{badMissingCost, badNullCost})
	if err != nil || prefix != badNullCost || len(pending) != 0 {
		t.Fatalf("ProcessPartition missing/null cost: prefix=%v pending=%d err=%v", prefix, len(pending), err)
	}
	if !bytes.Contains(logs.Bytes(), []byte("missing_required_field")) {
		t.Fatalf("expected malformed warning log for missing/null cost, got: %s", logs.String())
	}
}

func TestRollupApplyBatchDeduplicationReleaseSkipAndQuery(t *testing.T) {
	db := pgtest.Open(t)
	ctx := t.Context()

	day1 := time.Date(2026, 11, 25, 10, 0, 0, 0, time.UTC)
	day2 := time.Date(2026, 11, 26, 1, 0, 0, 0, time.UTC)

	batch := []outbox.UsageEvent{
		{EventID: "ev-1", RequestID: "req-1", ConsumerID: "alice", Capability: "chat-default", InputTokens: 100, OutputTokens: 50, Cost: 300, FinishedAt: day1},
		{EventID: "ev-1", RequestID: "req-1", ConsumerID: "alice", Capability: "chat-default", InputTokens: 100, OutputTokens: 50, Cost: 300, FinishedAt: day1},                                     // intra-batch dup
		{EventID: "ev-2", EventType: outbox.UsageEventTypeUsage, RequestID: "req-2", ConsumerID: "alice", Capability: "chat-default", InputTokens: 40, OutputTokens: 10, Cost: 0, FinishedAt: day1}, // zero-cost call
		{EventID: "ev-rel-1", EventType: outbox.UsageEventTypeRelease, RequestID: "req-rel-1", ConsumerID: "alice", Capability: "chat-default", Cost: 0, FinishedAt: day1},                          // pure release intent -> must be skipped!
		{EventID: "ev-3", RequestID: "req-3", ConsumerID: "alice", Capability: "embed-default", InputTokens: 20, OutputTokens: 0, Cost: 10, FinishedAt: day2},
	}

	applied, err := rollup.ApplyBatch(ctx, db, "capgate-rollup", batch)
	if err != nil || applied != 3 {
		t.Fatalf("first ApplyBatch: applied=%d (want 3, excluding release) err=%v", applied, err)
	}

	// Batch containing ONLY non-usage (release + wallet_sync) events must apply 0 rows and touch nothing.
	appliedRel, err := rollup.ApplyBatch(ctx, db, "capgate-rollup", []outbox.UsageEvent{
		{EventID: "ev-rel-2", EventType: outbox.UsageEventTypeRelease, RequestID: "req-rel-2", ConsumerID: "alice", Capability: "chat-default", Cost: 0, FinishedAt: day1},
		{EventID: "ev-sync-1", EventType: outbox.UsageEventTypeWalletSync, RequestID: "topup:2", ConsumerID: "alice", Cost: 0, FinishedAt: day1},
	})
	if err != nil || appliedRel != 0 {
		t.Fatalf("release-only ApplyBatch: applied=%d (want 0) err=%v", appliedRel, err)
	}

	// Replaying the same batch must deduplicate via capgate.processed_events and apply 0 new rows.
	applied2, err := rollup.ApplyBatch(ctx, db, "capgate-rollup", batch)
	if err != nil || applied2 != 0 {
		t.Fatalf("duplicate ApplyBatch: applied=%d (want 0) err=%v", applied2, err)
	}

	items, err := rollup.QueryDaily(ctx, db, "alice", "2026-11-25")
	if err != nil || len(items) != 1 {
		t.Fatalf("QueryDaily day1: items=%+v err=%v", items, err)
	}
	got := items[0]
	if got.ConsumerID != "alice" || got.Day != "2026-11-25" || got.Capability != "chat-default" ||
		got.Calls != 2 || got.InputTokens != 140 || got.OutputTokens != 60 || got.Cost != 300 {
		t.Fatalf("unexpected day1 usage: %+v", got)
	}

	allItems, err := rollup.QueryDaily(ctx, db, "alice", "")
	if err != nil || len(allItems) != 2 {
		t.Fatalf("QueryDaily all days: items=%+v err=%v", allItems, err)
	}
}
