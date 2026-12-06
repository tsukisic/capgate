// Package settlement wires shared transactional settlement and post-sweep Redis
// repair hooks onto ledger.Ledger without depending on HTTP/Gin packages.
package settlement

import (
	"context"
	"log/slog"

	"github.com/tsukisic/capgate/internal/admission"
	"github.com/tsukisic/capgate/internal/config"
	"github.com/tsukisic/capgate/internal/ledger"
	"github.com/tsukisic/capgate/internal/outbox"
	"github.com/tsukisic/capgate/internal/pg"
	"github.com/tsukisic/capgate/internal/wallet"
	"gorm.io/gorm"
)

// ConfigureLedger installs the transactional settlement hook (outbox insert in
// async mode, direct wallet debit in sync mode) and, when admitter is non-nil,
// the post-sweep Redis repair hook on accounting.
func ConfigureLedger(accounting *ledger.Ledger, admitter *admission.Admission, cfg config.Config, log *slog.Logger) {
	asyncSettlement := cfg.Settlement.EffectiveMode() == config.SettlementAsync
	usageTopic := cfg.Kafka.WithDefaults().UsageTopic
	if asyncSettlement {
		accounting.SetSettlementHook(func(tx *gorm.DB, event ledger.SettlementEvent) (ledger.SettlementResult, error) {
			payload := outbox.UsageEvent{
				EventID:         outbox.NewEventID(),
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
				FinishedAt:      event.FinishedAt.UTC(),
			}
			if err := outbox.InsertTx(tx, usageTopic, event.ConsumerID, payload); err != nil {
				return ledger.SettlementResult{}, err
			}
			return ledger.SettlementResult{}, nil
		})
	} else {
		accounting.SetSettlementHook(func(tx *gorm.DB, event ledger.SettlementEvent) (ledger.SettlementResult, error) {
			res, err := wallet.ChargeTx(tx, event.ConsumerID, event.RequestID, event.Cost)
			if err != nil {
				return ledger.SettlementResult{}, err
			}
			return ledger.SettlementResult{
				Balance: res.Balance,
				Version: res.Version,
				Applied: res.Applied,
			}, nil
		})
	}
	if admitter == nil {
		return
	}
	accounting.SetPostSweepHook(func(ctx context.Context, event ledger.SettlementEvent, res ledger.SettlementResult) {
		settleCtx, cancel := pg.DetachedTimeout(ctx, ledger.WriteTimeout)
		defer cancel()
		if asyncSettlement && event.Cost > 0 {
			if _, err := admitter.Finalize(settleCtx, event.ConsumerID, event.RequestID, event.Cost, 0, 0, -1, true); err != nil {
				log.Warn("redis post-sweep finalize failed", "request_id", event.RequestID, "consumer_id", event.ConsumerID, "error", err)
			}
			return
		}
		var bal, ver int64
		if res.Applied {
			bal, ver = res.Balance, res.Version
		}
		if err := admitter.Settle(settleCtx, event.ConsumerID, []string{event.RequestID}, bal, ver); err != nil {
			log.Warn("redis post-sweep settle failed", "request_id", event.RequestID, "consumer_id", event.ConsumerID, "error", err)
		}
	})
}
