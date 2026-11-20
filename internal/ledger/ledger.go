// Package ledger persists call metadata without storing request or response bodies.
package ledger

import (
	"context"
	"log/slog"
	"time"

	"gorm.io/gorm"

	"github.com/tsukisic/gateway/internal/call"
	"github.com/tsukisic/gateway/internal/identity"
	"github.com/tsukisic/gateway/internal/protocol"
)

const WriteTimeout = 5 * time.Second

type Ledger struct{ db *gorm.DB }

func New(db *gorm.DB) *Ledger { return &Ledger{db: db} }
func (l *Ledger) Start(ctx context.Context, c call.Call, p identity.Principal, client, trace string) error {
	if c.Protocol == "" {
		c.Protocol = protocol.ProtocolChat
	}
	row := requestRow{
		Request: Request{
			ID:          c.ID,
			ConsumerID:  p.ConsumerID,
			Client:      &client,
			TraceID:     &trace,
			Capability:  c.Capability,
			ProtocolIn:  &c.Protocol,
			Stream:      c.Stream,
			Status:      call.RequestRunning,
			UsageStatus: new("unknown"),
			StartedAt:   c.StartedAt,
		},
		ProjectID: p.ProjectID,
		CallerID:  p.ConsumerID,
		Kind:      "chat",
	}
	return l.db.WithContext(ctx).Create(&row).Error
}

func (l *Ledger) Finish(c call.Call, out call.Outcome) error {
	ctx, cancel := context.WithTimeout(context.Background(), WriteTimeout)
	defer cancel()
	return l.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		attempts := make([]attemptRow, len(out.Attempts))
		for i, a := range out.Attempts {
			_, result, detail := a.Terminal()
			attempts[i] = attemptRow{
				RequestID: c.ID,
				Attempt: Attempt{
					Seq:           i + 1,
					UpstreamID:    a.Upstream,
					UpstreamModel: new(a.Model),
					ProtocolOut:   new(a.Protocol),
					Outcome:       result,
					HTTPStatus:    new(a.HTTPStatus),
					Error:         &detail,
					FirstByteMs:   milliseconds(a.StartedAt, a.FirstByteAt),
					DurationMs:    new(a.EndedAt.Sub(a.StartedAt).Milliseconds()),
					StartedAt:     a.StartedAt,
				},
			}
		}
		if len(attempts) > 0 {
			if err := tx.Create(&attempts).Error; err != nil {
				return err
			}
		}

		usageStatus := "unknown"
		terminal := requestRow{Request: Request{
			Status:        out.RequestStatus(),
			UsageStatus:   &usageStatus,
			FirstOutputMs: milliseconds(c.StartedAt, out.FirstOutputAt),
			DurationMs:    new(out.EndedAt.Sub(c.StartedAt).Milliseconds()),
			FinishedAt:    &out.EndedAt,
		}}
		if out.Usage != nil {
			terminal.InputTokens = &out.Usage.PromptTokens
			terminal.OutputTokens = &out.Usage.CompletionTokens
			usageStatus = "reported"
		}
		// Select the terminal columns so Updates also writes NULL and zero values.
		return tx.Model(&requestRow{}).Where("id = ?", c.ID).
			Select("status", "input_tokens", "output_tokens", "usage_status", "first_output_ms", "duration_ms", "finished_at").
			Updates(&terminal).Error
	})
}

func milliseconds(start time.Time, end *time.Time) *int64 {
	if end == nil {
		return nil
	}
	return new(end.Sub(start).Milliseconds())
}

func (l *Ledger) Sweep(ctx context.Context, cutoff time.Time) error {
	return l.db.WithContext(ctx).Exec(sweepSQL,
		call.RequestAbandoned, call.RequestRunning, cutoff,
	).Error
}
func (l *Ledger) Run(ctx context.Context, interval, maxAge time.Duration, log *slog.Logger) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			sweepCtx, cancel := context.WithTimeout(ctx, WriteTimeout)
			if err := l.Sweep(sweepCtx, now.Add(-maxAge)); err != nil && ctx.Err() == nil {
				log.Error("ledger sweep", "error", err)
			}
			cancel()
		}
	}
}
