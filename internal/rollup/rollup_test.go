package rollup_test

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"math"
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
	zeroMs := int64(0)
	ttft120 := int64(120)
	negMs := int64(-25)

	batch := []outbox.UsageEvent{
		{
			EventID: "ev-1", RequestID: "req-1", ConsumerID: "alice", Capability: "chat-default",
			InputTokens: 100, OutputTokens: 50, CachedTokens: 40, ReasoningTokens: 15,
			Cost: 300, Rerouted: true, FirstOutputMs: &ttft120, FinishedAt: day1,
		},
		{
			EventID: "ev-1", RequestID: "req-1", ConsumerID: "alice", Capability: "chat-default",
			InputTokens: 100, OutputTokens: 50, CachedTokens: 40, ReasoningTokens: 15,
			Cost: 300, Rerouted: true, FirstOutputMs: &ttft120, FinishedAt: day1,
		}, // intra-batch dup
		{
			EventID: "ev-2", EventType: outbox.UsageEventTypeUsage, RequestID: "req-2", ConsumerID: "alice", Capability: "chat-default",
			InputTokens: 40, OutputTokens: 10, Cost: 0, FirstOutputMs: &zeroMs, FinishedAt: day1,
		}, // zero-cost call with explicit 0ms TTFT -> counts as 1 sample
		{
			EventID: "ev-2b", RequestID: "req-2b", ConsumerID: "alice", Capability: "chat-default",
			InputTokens: 20, OutputTokens: 5, CachedTokens: -7, ReasoningTokens: -3,
			Cost: 50, FirstOutputMs: &negMs, FinishedAt: day1,
		}, // invalid optional AI fields clamped/ignored without dropping billed event
		{
			EventID: "ev-rel-1", EventType: outbox.UsageEventTypeRelease, RequestID: "req-rel-1", ConsumerID: "alice", Capability: "chat-default",
			CachedTokens: 99, ReasoningTokens: 99, Cost: 0, Rerouted: true, FirstOutputMs: &ttft120, FinishedAt: day1,
		}, // pure release intent -> must be skipped completely!
		{
			EventID: "ev-3", RequestID: "req-3", ConsumerID: "alice", Capability: "embed-default",
			InputTokens: 20, OutputTokens: 0, Cost: 10, FinishedAt: day2,
		}, // nil first_output_ms -> 0 samples
	}

	applied, err := rollup.ApplyBatch(ctx, db, "capgate-rollup", batch)
	if err != nil || applied != 4 {
		t.Fatalf("first ApplyBatch: applied=%d (want 4, excluding release & dup) err=%v", applied, err)
	}

	// Batch containing ONLY non-usage (release + wallet_sync) events must apply 0 rows and touch nothing.
	appliedRel, err := rollup.ApplyBatch(ctx, db, "capgate-rollup", []outbox.UsageEvent{
		{EventID: "ev-rel-2", EventType: outbox.UsageEventTypeRelease, RequestID: "req-rel-2", ConsumerID: "alice", Capability: "chat-default", Cost: 0, Rerouted: true, FirstOutputMs: &zeroMs, FinishedAt: day1},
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
		got.Calls != 3 || got.InputTokens != 160 || got.OutputTokens != 65 || got.Cost != 350 ||
		got.CachedTokens != 40 || got.ReasoningTokens != 15 || got.ReroutedCalls != 1 ||
		got.FirstOutputMsSum != 120 || got.FirstOutputSamples != 2 {
		t.Fatalf("unexpected day1 usage: %+v", got)
	}

	day2Items, err := rollup.QueryDaily(ctx, db, "alice", "2026-11-26")
	if err != nil || len(day2Items) != 1 {
		t.Fatalf("QueryDaily day2: items=%+v err=%v", day2Items, err)
	}
	if d2 := day2Items[0]; d2.Calls != 1 || d2.FirstOutputMsSum != 0 || d2.FirstOutputSamples != 0 || d2.ReroutedCalls != 0 {
		t.Fatalf("unexpected day2 usage: %+v", d2)
	}

	allItems, err := rollup.QueryDaily(ctx, db, "alice", "")
	if err != nil || len(allItems) != 2 {
		t.Fatalf("QueryDaily all days: items=%+v err=%v", allItems, err)
	}
}

func TestRollupProcessPartitionMixedOldNewAndDefensiveClamping(t *testing.T) {
	db := pgtest.Open(t)
	ctx := t.Context()

	var logs bytes.Buffer
	proc := rollup.NewProcessor(db, rollup.Config{Group: "capgate-rollup-mixed"}, slog.New(slog.NewJSONHandler(&logs, nil)))

	records := []*kgo.Record{
		// 1. Legacy JSON without cached_tokens/reasoning_tokens/rerouted/first_output_ms.
		{
			Topic: "usage.v1", Partition: 0, Offset: 1, Key: []byte("bob"),
			Value: []byte(`{"event_id":"mix-old","request_id":"r1","consumer_id":"bob","capability":"chat-default","input_tokens":30,"output_tokens":10,"cost":100,"finished_at":"2026-12-01T10:00:00Z"}`),
		},
		// 2. New JSON with explicit 0ms first_output_ms and rerouted=true.
		{
			Topic: "usage.v1", Partition: 0, Offset: 2, Key: []byte("bob"),
			Value: []byte(`{"event_id":"mix-zero","event_type":"usage","request_id":"r2","consumer_id":"bob","capability":"chat-default","input_tokens":40,"output_tokens":20,"cached_tokens":25,"reasoning_tokens":12,"cost":150,"rerouted":true,"first_output_ms":0,"finished_at":"2026-12-01T11:00:00Z"}`),
		},
		// 3. New JSON with negative optional AI metrics -> billed fields applied, invalid optional fields clamped/ignored with WARN.
		{
			Topic: "usage.v1", Partition: 0, Offset: 3, Key: []byte("bob"),
			Value: []byte(`{"event_id":"mix-neg","request_id":"r3","consumer_id":"bob","capability":"chat-default","input_tokens":50,"output_tokens":15,"cached_tokens":-8,"reasoning_tokens":-4,"cost":200,"rerouted":false,"first_output_ms":-99,"finished_at":"2026-12-01T12:00:00Z"}`),
		},
		// 4. New JSON with positive TTFT.
		{
			Topic: "usage.v1", Partition: 0, Offset: 4, Key: []byte("bob"),
			Value: []byte(`{"event_id":"mix-pos","request_id":"r4","consumer_id":"bob","capability":"chat-default","input_tokens":10,"output_tokens":5,"cached_tokens":5,"reasoning_tokens":3,"cost":25,"rerouted":true,"first_output_ms":85,"finished_at":"2026-12-01T13:00:00Z"}`),
		},
		// 5. Release event -> skipped silently without touching any column.
		{
			Topic: "usage.v1", Partition: 0, Offset: 5, Key: []byte("bob"),
			Value: []byte(`{"event_id":"mix-rel","event_type":"release","request_id":"r5","consumer_id":"bob","capability":"chat-default","cost":0,"rerouted":true,"first_output_ms":10,"finished_at":"2026-12-01T14:00:00Z"}`),
		},
	}

	prefix, pending, err := proc.ProcessPartition(ctx, records)
	if err != nil || prefix != records[len(records)-1] || len(pending) != 0 {
		t.Fatalf("first ProcessPartition: prefix=%v pending=%d err=%v", prefix, len(pending), err)
	}
	if !bytes.Contains(logs.Bytes(), []byte("cached_tokens")) ||
		!bytes.Contains(logs.Bytes(), []byte("reasoning_tokens")) ||
		!bytes.Contains(logs.Bytes(), []byte("first_output_ms")) {
		t.Fatalf("expected structured warnings for negative optional AI metrics, got: %s", logs.String())
	}

	// Replay the exact same records -> idempotent, zero change.
	prefix2, pending2, err := proc.ProcessPartition(ctx, records)
	if err != nil || prefix2 != records[len(records)-1] || len(pending2) != 0 {
		t.Fatalf("replay ProcessPartition: prefix=%v pending=%d err=%v", prefix2, len(pending2), err)
	}

	items, err := rollup.QueryDaily(ctx, db, "bob", "2026-12-01")
	if err != nil || len(items) != 1 {
		t.Fatalf("QueryDaily bob: items=%+v err=%v", items, err)
	}
	got := items[0]
	if got.Calls != 4 || got.InputTokens != 130 || got.OutputTokens != 50 || got.Cost != 475 ||
		got.CachedTokens != 30 || got.ReasoningTokens != 15 || got.ReroutedCalls != 2 ||
		got.FirstOutputMsSum != 85 || got.FirstOutputSamples != 2 {
		t.Fatalf("unexpected mixed rollup daily usage: %+v", got)
	}
}

func TestRollupOptionalAIMetricsOverflowGuardedSameBatchAndCrossBatch(t *testing.T) {
	db := pgtest.Open(t)
	ctx := t.Context()

	var logs bytes.Buffer
	proc := rollup.NewProcessor(db, rollup.Config{Group: "capgate-rollup-overflow"}, slog.New(slog.NewJSONHandler(&logs, nil)))
	day := time.Date(2026, 12, 2, 10, 0, 0, 0, time.UTC)
	maxI64 := int64(math.MaxInt64)
	one := int64(1)

	makeRec := func(offset int64, ev outbox.UsageEvent) *kgo.Record {
		raw, err := json.Marshal(ev)
		if err != nil {
			t.Fatal(err)
		}
		return &kgo.Record{Topic: "usage.v1", Partition: 0, Offset: offset, Key: []byte(ev.ConsumerID), Value: raw}
	}

	// 1. Same-batch overflow on input_tokens, output_tokens, cached_tokens, reasoning_tokens, and first_output_ms_sum:
	// second event's overflowing fields are dropped with WARN while calls, cost, and rerouted_calls
	// are all preserved and committed cleanly.
	sameBatch := []*kgo.Record{
		makeRec(1, outbox.UsageEvent{
			EventID: "ov-same-1", RequestID: "r-ov-1", ConsumerID: "same-user", Capability: "chat-default",
			InputTokens: maxI64, OutputTokens: maxI64, CachedTokens: maxI64, ReasoningTokens: maxI64,
			Cost: 100, Rerouted: true, FirstOutputMs: &maxI64, FinishedAt: day,
		}),
		makeRec(2, outbox.UsageEvent{
			EventID: "ov-same-2", RequestID: "r-ov-2", ConsumerID: "same-user", Capability: "chat-default",
			InputTokens: 1, OutputTokens: 1, CachedTokens: 1, ReasoningTokens: 1,
			Cost: 200, Rerouted: true, FirstOutputMs: &one, FinishedAt: day,
		}),
	}
	prefix, pending, err := proc.ProcessPartition(ctx, sameBatch)
	if err != nil || prefix != sameBatch[1] || len(pending) != 0 {
		t.Fatalf("same-batch overflow ProcessPartition: prefix=%v pending=%d err=%v", prefix, len(pending), err)
	}
	sameItems, err := rollup.QueryDaily(ctx, db, "same-user", "2026-12-02")
	if err != nil || len(sameItems) != 1 {
		t.Fatalf("QueryDaily same-user: items=%+v err=%v", sameItems, err)
	}
	if got := sameItems[0]; got.Calls != 2 || got.InputTokens != maxI64 || got.OutputTokens != maxI64 || got.Cost != 300 ||
		got.CachedTokens != maxI64 || got.ReasoningTokens != maxI64 || got.ReroutedCalls != 2 ||
		got.FirstOutputMsSum != maxI64 || got.FirstOutputSamples != 1 {
		t.Fatalf("same-batch overflow mismatch: %+v", got)
	}

	// 2. Cross-batch overflow: batch 1 fills token/TTFT columns to MaxInt64; batch 2 adds +1
	// and must commit cleanly without PostgreSQL BIGINT out-of-range rollback or partition stall.
	batch1 := []*kgo.Record{
		makeRec(3, outbox.UsageEvent{
			EventID: "ov-cross-1", RequestID: "r-ov-3", ConsumerID: "cross-user", Capability: "chat-default",
			InputTokens: maxI64, OutputTokens: maxI64, CachedTokens: maxI64, ReasoningTokens: maxI64,
			Cost: 150, Rerouted: false, FirstOutputMs: &maxI64, FinishedAt: day,
		}),
	}
	if p1, pend1, err := proc.ProcessPartition(ctx, batch1); err != nil || p1 != batch1[0] || len(pend1) != 0 {
		t.Fatalf("cross-batch 1: prefix=%v pending=%d err=%v", p1, len(pend1), err)
	}
	batch2 := []*kgo.Record{
		makeRec(4, outbox.UsageEvent{
			EventID: "ov-cross-2", RequestID: "r-ov-4", ConsumerID: "cross-user", Capability: "chat-default",
			InputTokens: 1, OutputTokens: 1, CachedTokens: 1, ReasoningTokens: 1,
			Cost: 250, Rerouted: true, FirstOutputMs: &one, FinishedAt: day,
		}),
	}
	if p2, pend2, err := proc.ProcessPartition(ctx, batch2); err != nil || p2 != batch2[0] || len(pend2) != 0 {
		t.Fatalf("cross-batch 2: prefix=%v pending=%d err=%v", p2, len(pend2), err)
	}
	crossItems, err := rollup.QueryDaily(ctx, db, "cross-user", "2026-12-02")
	if err != nil || len(crossItems) != 1 {
		t.Fatalf("QueryDaily cross-user: items=%+v err=%v", crossItems, err)
	}
	if got := crossItems[0]; got.Calls != 2 || got.InputTokens != maxI64 || got.OutputTokens != maxI64 || got.Cost != 400 ||
		got.CachedTokens != maxI64 || got.ReasoningTokens != maxI64 || got.ReroutedCalls != 1 ||
		got.FirstOutputMsSum != maxI64 || got.FirstOutputSamples != 1 {
		t.Fatalf("cross-batch overflow mismatch: %+v", got)
	}
	if !bytes.Contains(logs.Bytes(), []byte("rollup dropping overflowing optional ai metric")) {
		t.Fatalf("expected structured overflow warnings in logs, got: %s", logs.String())
	}
}
