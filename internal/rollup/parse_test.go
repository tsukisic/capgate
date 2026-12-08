package rollup

import (
	"bytes"
	"log/slog"
	"strings"
	"testing"
)

func TestParseRollupEventLegacyNewAndDefensiveClamping(t *testing.T) {
	t.Run("legacy json without optional ai fields parses without warning", func(t *testing.T) {
		var logs bytes.Buffer
		log := slog.New(slog.NewJSONHandler(&logs, nil))
		raw := []byte(`{"event_id":"e-old","request_id":"r1","consumer_id":"alice","capability":"chat-default","input_tokens":50,"output_tokens":20,"cost":100,"finished_at":"2026-12-01T08:00:00Z"}`)
		ev, nonUsage, badReason := parseRollupEvent(raw, log)
		if nonUsage || badReason != "" {
			t.Fatalf("unexpected parse result: nonUsage=%t badReason=%q", nonUsage, badReason)
		}
		if ev.Cost != 100 || ev.CachedTokens != 0 || ev.ReasoningTokens != 0 || ev.Rerouted || ev.FirstOutputMs != nil {
			t.Fatalf("unexpected legacy event: %+v", ev)
		}
		if logs.Len() != 0 {
			t.Fatalf("legacy json should not emit warnings, got: %s", logs.String())
		}
	})

	t.Run("explicit zero first_output_ms is preserved as non-nil sample", func(t *testing.T) {
		var logs bytes.Buffer
		log := slog.New(slog.NewJSONHandler(&logs, nil))
		raw := []byte(`{"event_id":"e-zero","request_id":"r2","consumer_id":"alice","capability":"chat-default","input_tokens":10,"output_tokens":5,"cached_tokens":4,"reasoning_tokens":2,"cost":15,"rerouted":true,"first_output_ms":0,"finished_at":"2026-12-01T08:00:00Z"}`)
		ev, nonUsage, badReason := parseRollupEvent(raw, log)
		if nonUsage || badReason != "" {
			t.Fatalf("unexpected parse result: nonUsage=%t badReason=%q", nonUsage, badReason)
		}
		if ev.CachedTokens != 4 || ev.ReasoningTokens != 2 || !ev.Rerouted || ev.FirstOutputMs == nil || *ev.FirstOutputMs != 0 {
			t.Fatalf("unexpected new event: %+v", ev)
		}
		if logs.Len() != 0 {
			t.Fatalf("valid new event should not emit warnings, got: %s", logs.String())
		}
	})

	t.Run("negative and wrong-type optional ai fields are clamped/ignored with warning without dropping billed event", func(t *testing.T) {
		var logs bytes.Buffer
		log := slog.New(slog.NewJSONHandler(&logs, nil))
		rawNeg := []byte(`{"event_id":"e-neg","request_id":"r3","consumer_id":"alice","capability":"chat-default","input_tokens":80,"output_tokens":20,"cached_tokens":-5,"reasoning_tokens":-3,"cost":250,"rerouted":true,"first_output_ms":-12,"finished_at":"2026-12-01T08:00:00Z"}`)
		ev, nonUsage, badReason := parseRollupEvent(rawNeg, log)
		if nonUsage || badReason != "" {
			t.Fatalf("valid billed event must not be dropped: nonUsage=%t badReason=%q", nonUsage, badReason)
		}
		if ev.Cost != 250 || ev.InputTokens != 80 || ev.OutputTokens != 20 || !ev.Rerouted ||
			ev.CachedTokens != 0 || ev.ReasoningTokens != 0 || ev.FirstOutputMs != nil {
			t.Fatalf("unexpected sanitized event: %+v", ev)
		}
		for _, field := range []string{`"field":"cached_tokens"`, `"field":"reasoning_tokens"`, `"field":"first_output_ms"`} {
			if !strings.Contains(logs.String(), field) {
				t.Fatalf("expected warning for %s, got logs: %s", field, logs.String())
			}
		}

		logs.Reset()
		rawType := []byte(`{"event_id":"e-type","request_id":"r4","consumer_id":"alice","capability":"chat-default","input_tokens":10,"output_tokens":5,"cached_tokens":"oops","reasoning_tokens":{},"rerouted":"yes","first_output_ms":"bad","cost":50,"finished_at":"2026-12-01T08:00:00Z"}`)
		ev2, nonUsage2, badReason2 := parseRollupEvent(rawType, log)
		if nonUsage2 || badReason2 != "" {
			t.Fatalf("wrong-type optional fields must not drop billed event: nonUsage=%t badReason=%q", nonUsage2, badReason2)
		}
		if ev2.Cost != 50 || ev2.CachedTokens != 0 || ev2.ReasoningTokens != 0 || ev2.Rerouted || ev2.FirstOutputMs != nil {
			t.Fatalf("unexpected wrong-type sanitized event: %+v", ev2)
		}
		for _, field := range []string{`"field":"cached_tokens"`, `"field":"reasoning_tokens"`, `"field":"rerouted"`, `"field":"first_output_ms"`} {
			if !strings.Contains(logs.String(), field) {
				t.Fatalf("expected warning for %s, got logs: %s", field, logs.String())
			}
		}
	})

	t.Run("null optional ai fields default cleanly without warning", func(t *testing.T) {
		var logs bytes.Buffer
		log := slog.New(slog.NewJSONHandler(&logs, nil))
		raw := []byte(`{"event_id":"e-null","request_id":"r5","consumer_id":"alice","capability":"chat-default","input_tokens":10,"output_tokens":5,"cached_tokens":null,"reasoning_tokens":null,"rerouted":null,"first_output_ms":null,"cost":50,"finished_at":"2026-12-01T08:00:00Z"}`)
		ev, nonUsage, badReason := parseRollupEvent(raw, log)
		if nonUsage || badReason != "" {
			t.Fatalf("unexpected parse result: nonUsage=%t badReason=%q", nonUsage, badReason)
		}
		if ev.CachedTokens != 0 || ev.ReasoningTokens != 0 || ev.Rerouted || ev.FirstOutputMs != nil || logs.Len() != 0 {
			t.Fatalf("unexpected null-fields result: ev=%+v logs=%s", ev, logs.String())
		}
	})
}
