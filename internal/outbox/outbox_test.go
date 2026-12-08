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

	// Legacy JSON without event_type unmarshals as normal usage event and passes validation.
	legacyRaw := `{"event_id":"e1","request_id":"r1","consumer_id":"alice","capability":"chat","kind":"chat","cost":100,"finished_at":"2026-11-25T10:00:00Z"}`
	var legacy outbox.UsageEvent
	if err := json.Unmarshal([]byte(legacyRaw), &legacy); err != nil {
		t.Fatalf("unmarshal legacy: %v", err)
	}
	if legacy.IsRelease() {
		t.Fatalf("legacy event must not be treated as release: %+v", legacy)
	}
	if err := legacy.Validate(); err != nil {
		t.Fatalf("legacy validate: %v", err)
	}

	// Explicit usage and release events validate cleanly.
	usageEv := outbox.UsageEvent{
		EventID: "e2", EventType: outbox.UsageEventTypeUsage,
		RequestID: "r2", ConsumerID: "alice", Capability: "chat", Cost: 50, FinishedAt: now,
	}
	if usageEv.IsRelease() || usageEv.Validate() != nil {
		t.Fatalf("usage event validation failed: %+v", usageEv)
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
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.ev.Validate(); err == nil {
				t.Fatalf("expected validation error for %+v", tc.ev)
			}
		})
	}
}
