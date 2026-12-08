package outbox_test

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/tsukisic/capgate/internal/outbox"
	"github.com/tsukisic/capgate/internal/pricing"
)

func TestUsageEventValidationAndLegacyCompatibility(t *testing.T) {
	now := time.Now().UTC()

	// Legacy JSON without event_type, rerouted, or first_output_ms unmarshals cleanly and passes validation.
	legacyRaw := `{"event_id":"e1","request_id":"r1","consumer_id":"alice","capability":"chat","kind":"chat","cost":100,"finished_at":"2026-11-25T10:00:00Z"}`
	var legacy outbox.UsageEvent
	if err := json.Unmarshal([]byte(legacyRaw), &legacy); err != nil {
		t.Fatalf("unmarshal legacy: %v", err)
	}
	if legacy.IsRelease() || legacy.Rerouted || legacy.FirstOutputMs != nil {
		t.Fatalf("legacy event unexpected defaults: %+v", legacy)
	}
	if err := legacy.Validate(); err != nil {
		t.Fatalf("legacy validate: %v", err)
	}

	// Explicit 0ms first_output_ms marshals as 0 (not omitted) and round-trips as non-nil *0.
	zeroMs := int64(0)
	zeroEv := outbox.UsageEvent{
		EventID: "e-zero-ttft", EventType: outbox.UsageEventTypeUsage,
		RequestID: "r-zero", ConsumerID: "alice", Capability: "chat", Cost: 10,
		Rerouted: true, FirstOutputMs: &zeroMs, FinishedAt: now,
	}
	if err := zeroEv.Validate(); err != nil {
		t.Fatalf("zero first_output_ms validate: %v", err)
	}
	encodedZero, err := json.Marshal(zeroEv)
	if err != nil {
		t.Fatalf("marshal zeroEv: %v", err)
	}
	var decodedZero outbox.UsageEvent
	if err := json.Unmarshal(encodedZero, &decodedZero); err != nil {
		t.Fatalf("unmarshal zeroEv: %v", err)
	}
	if !decodedZero.Rerouted || decodedZero.FirstOutputMs == nil || *decodedZero.FirstOutputMs != 0 {
		t.Fatalf("zeroEv round-trip lost fields: raw=%s decoded=%+v", encodedZero, decodedZero)
	}

	// Explicit usage and release events validate cleanly.
	usageEv := outbox.UsageEvent{
		EventID: "e2", EventType: outbox.UsageEventTypeUsage,
		RequestID: "r2", ConsumerID: "alice", Capability: "chat", Cost: 50, FinishedAt: now,
	}
	if usageEv.IsRelease() || usageEv.Validate() != nil {
		t.Fatalf("usage event validation failed: %+v", usageEv)
	}
	encodedNoTTFT, err := json.Marshal(usageEv)
	if err != nil {
		t.Fatalf("marshal usageEv: %v", err)
	}
	var fields map[string]any
	if err := json.Unmarshal(encodedNoTTFT, &fields); err != nil {
		t.Fatal(err)
	}
	if _, hasTTFT := fields["first_output_ms"]; hasTTFT {
		t.Fatalf("nil first_output_ms should be omitted: %s", encodedNoTTFT)
	}
	if _, hasRerouted := fields["rerouted"]; hasRerouted {
		t.Fatalf("false rerouted should be omitted: %s", encodedNoTTFT)
	}

	relEv := outbox.UsageEvent{
		EventID: "e3", EventType: outbox.UsageEventTypeRelease,
		RequestID: "r3", ConsumerID: "alice", Capability: "chat", Cost: 0, FinishedAt: now,
	}
	if !relEv.IsRelease() || !relEv.IsNonUsage() || relEv.Validate() != nil {
		t.Fatalf("release event validation failed: %+v", relEv)
	}

	syncEv := outbox.UsageEvent{
		EventID: "e4", EventType: outbox.UsageEventTypeWalletSync,
		RequestID: "topup:1", ConsumerID: "alice", Cost: 0, FinishedAt: now,
	}
	if !syncEv.IsWalletSync() || !syncEv.IsNonUsage() || syncEv.Validate() != nil {
		t.Fatalf("wallet_sync event validation failed: %+v", syncEv)
	}

	// Invalid events must be rejected before outbox insertion.
	negMs := int64(-1)
	for _, tc := range []struct {
		name string
		ev   outbox.UsageEvent
	}{
		{"missing event_id", outbox.UsageEvent{RequestID: "r", ConsumerID: "c"}},
		{"missing request_id", outbox.UsageEvent{EventID: "e", ConsumerID: "c"}},
		{"missing consumer_id", outbox.UsageEvent{EventID: "e", RequestID: "r"}},
		{"unknown event_type", outbox.UsageEvent{EventID: "e", RequestID: "r", ConsumerID: "c", EventType: "refund"}},
		{"negative cost", outbox.UsageEvent{EventID: "e", RequestID: "r", ConsumerID: "c", Cost: -1}},
		{"cost exceeds safe max", outbox.UsageEvent{EventID: "e", RequestID: "r", ConsumerID: "c", Cost: pricing.MaxSafeAmount + 1}},
		{"release with positive cost", outbox.UsageEvent{EventID: "e", RequestID: "r", ConsumerID: "c", EventType: outbox.UsageEventTypeRelease, Cost: 10}},
		{"wallet_sync with positive cost", outbox.UsageEvent{EventID: "e", ConsumerID: "c", EventType: outbox.UsageEventTypeWalletSync, Cost: 10}},
		{"negative tokens", outbox.UsageEvent{EventID: "e", RequestID: "r", ConsumerID: "c", InputTokens: -1}},
		{"negative first_output_ms", outbox.UsageEvent{EventID: "e", RequestID: "r", ConsumerID: "c", FirstOutputMs: &negMs}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.ev.Validate(); err == nil {
				t.Fatalf("expected validation error for %+v", tc.ev)
			}
		})
	}
}
