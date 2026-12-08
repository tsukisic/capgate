// Package settlement wires shared transactional outbox settlement and post-sweep
// Redis repair hooks onto ledger.Ledger without depending on HTTP/Gin packages.
package settlement

import (
	"context"
	"log/slog"

	"github.com/tsukisic/capgate/internal/admission"
	"github.com/tsukisic/capgate/internal/config"
	"github.com/tsukisic/capgate/internal/ledger"
	"github.com/tsukisic/capgate/internal/outbox"
	"github.com/tsukisic/capgate/internal/pg"
	"gorm.io/gorm"
)

// ConfigureLedger installs the transactional outbox settlement hook and, when
// admitter is non-nil, the post-sweep Redis repair hook on accounting.
func ConfigureLedger(accounting *ledger.Ledger, admitter *admission.Admission, cfg config.Config, log *slog.Logger) {
	usageTopic := cfg.Kafka.WithDefaults().UsageTopic
	accounting.SetSettlementHook(func(tx *gorm.DB, event ledger.SettlementEvent) error {
		eventType := outbox.UsageEventTypeUsage
		if event.ReleaseOnly {
			eventType = outbox.UsageEventTypeRelease
		}
		payload := outbox.UsageEvent{
			EventID:         outbox.NewEventID(),
			EventType:       eventType,
			RequestID:       event.RequestID,
			ConsumerID:      event.ConsumerID,
			Capability:      event.Capability,
			Kind:            event.Kind,
			InputTokens:     event.InputTokens,
			CachedTokens:    event.CachedTokens,
			ReasoningTokens: event.ReasoningTokens,
			OutputTokens:    event.OutputTokens,
			UsageStatus:     event.UsageStatus,
			Cost:            event.Cost,
			Rerouted:        event.Rerouted,
			FirstOutputMs:   event.FirstOutputMs,
			FinishedAt:      event.FinishedAt.UTC(),
		}
		return outbox.InsertTx(tx, usageTopic, event.ConsumerID, payload)
	})
	if admitter == nil {
		return
	}
	accounting.SetPostSweepHook(func(ctx context.Context, event ledger.SettlementEvent) {
		settleCtx, cancel := pg.DetachedTimeout(ctx, ledger.WriteTimeout)
		defer cancel()
		if event.Cost > 0 {
			if _, err := admitter.Finalize(settleCtx, event.ConsumerID, event.RequestID, event.Cost, 0, 0, -1, true); err != nil {
				log.Warn("redis post-sweep finalize failed", "request_id", event.RequestID, "consumer_id", event.ConsumerID, "error", err)
			}
			return
		}
		if err := admitter.Settle(settleCtx, event.ConsumerID, []string{event.RequestID}, 0, 0); err != nil {
			log.Warn("redis post-sweep settle failed", "request_id", event.RequestID, "consumer_id", event.ConsumerID, "error", err)
		}
	})
}
