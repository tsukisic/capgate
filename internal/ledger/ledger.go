// Package ledger persists call metadata without storing request or response bodies.
package ledger

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/tsukisic/gateway/internal/call"
	"github.com/tsukisic/gateway/internal/config"
	"github.com/tsukisic/gateway/internal/identity"
	"github.com/tsukisic/gateway/internal/pricing"
	"github.com/tsukisic/gateway/internal/protocol"
	"gorm.io/gorm"
)

const WriteTimeout = 5 * time.Second

type Ledger struct{ db *gorm.DB }

func New(db *gorm.DB) *Ledger { return &Ledger{db: db} }

func (l *Ledger) Owner(ctx context.Context, id string) (project, consumer string, err error) {
	var row requestRow
	err = l.db.WithContext(ctx).Select("project_id", "consumer_id").Where("id = ?", id).Take(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return "", "", ErrNotFound
	}
	return row.ProjectID, row.ConsumerID, err
}

func (l *Ledger) Start(ctx context.Context, c call.Call, p identity.Principal, client, trace string) error {
	return l.start(ctx, c, p, client, trace, string(config.KindForProtocol(c.Protocol)))
}

func (l *Ledger) StartIngest(ctx context.Context, c call.Call, p identity.Principal, client, trace string) error {
	return l.start(ctx, c, p, client, trace, "ingest")
}

func (l *Ledger) StartTool(ctx context.Context, c call.Call, p identity.Principal, client, trace string) error {
	c.Protocol = protocol.ProtocolMCP
	return l.start(ctx, c, p, client, trace, "tool")
}

func (l *Ledger) start(ctx context.Context, c call.Call, p identity.Principal, client, trace, kind string) error {
	row := requestRow{
		ID:              c.ID,
		ParentRequestID: p.ParentRequestID,
		ConsumerID:      p.ConsumerID,
		Client:          &client,
		TraceID:         &trace,
		Capability:      c.Capability,
		Stream:          c.Stream,
		Status:          call.RequestRunning,
		UsageStatus:     new("unknown"),
		StartedAt:       c.StartedAt,
		ProjectID:       p.ProjectID,
		CallerID:        p.CallerID,
		Kind:            kind,
	}
	if c.ToolCallID != "" {
		row.ToolCallID = &c.ToolCallID
	}
	if kind != "ingest" {
		row.ProtocolIn = &c.Protocol
	}
	if row.CallerID == "" {
		row.CallerID = p.ConsumerID
	}
	return l.db.WithContext(ctx).Create(&row).Error
}

func (l *Ledger) Finish(c call.Call, out call.Outcome, price pricing.Snapshot) error {
	cost, pricingErr := price.Cost(out)
	// Invalid upstream usage or an out-of-range charge still leaves a terminal
	// record and attempts. The NULL cost can be investigated separately.
	return errors.Join(l.finish(c, out, out.RequestStatus(), cost), pricingErr)
}

// FinishWithoutAttempts records terminal state for a tool or upload.
func (l *Ledger) FinishWithoutAttempts(c call.Call, status call.RequestStatus, endedAt time.Time) error {
	return l.finish(c, call.Outcome{EndedAt: endedAt}, status, nil)
}

func (l *Ledger) finish(c call.Call, out call.Outcome, status call.RequestStatus, cost *int64) error {
	ctx, cancel := context.WithTimeout(context.Background(), WriteTimeout)
	defer cancel()
	return l.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		attempts := make([]attemptRow, len(out.Attempts))
		for i, a := range out.Attempts {
			_, result, detail := a.Terminal()
			attempts[i] = attemptRow{
				RequestID:     c.ID,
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
			}
		}
		if len(attempts) > 0 {
			if err := tx.Create(&attempts).Error; err != nil {
				return err
			}
		}

		terminal := requestRow{
			Status:        status,
			Cost:          cost,
			UsageStatus:   new("unknown"),
			FirstOutputMs: milliseconds(c.StartedAt, out.FirstOutputAt),
			DurationMs:    new(out.EndedAt.Sub(c.StartedAt).Milliseconds()),
			FinishedAt:    &out.EndedAt,
		}
		if out.Usage != nil {
			terminal.InputTokens = &out.Usage.PromptTokens
			terminal.OutputTokens = &out.Usage.CompletionTokens
			terminal.CachedTokens = out.Usage.CachedTokens
			terminal.ReasoningTokens = out.Usage.ReasoningTokens
			terminal.UsageStatus = new("reported")
		}
		// Select the terminal columns so Updates also writes NULL and zero values.
		return tx.Model(&requestRow{}).Where("id = ?", c.ID).
			Select("status", "input_tokens", "output_tokens", "cached_tokens", "reasoning_tokens", "usage_status", "cost", "first_output_ms", "duration_ms", "finished_at").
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
