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
	return l.db.WithContext(ctx).Exec(`
  INSERT INTO gw.requests (
   id, project_id, consumer_id, caller_id,
   client, trace_id, kind, capability,
   protocol_in, stream, status, usage_status, started_at
  ) VALUES (
   ?, ?, ?, ?,
   ?, ?, 'chat', ?,
   ?, ?, ?, 'unknown', ?
  )`,
		c.ID, p.ProjectID, p.ConsumerID, p.ConsumerID,
		client, trace, c.Capability,
		c.Protocol, c.Stream, call.RequestRunning, c.StartedAt,
	).Error
}
func milliseconds(start time.Time, end *time.Time) any {
	if end == nil {
		return nil
	}
	return end.Sub(start).Milliseconds()
}
func (l *Ledger) Finish(c call.Call, out call.Outcome) error {
	ctx, cancel := context.WithTimeout(context.Background(), WriteTimeout)
	defer cancel()
	return l.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		status := call.RequestUpstreamFailed
		for i, a := range out.Attempts {
			requestStatus, result, detail := a.Terminal()
			status = requestStatus
			if err := tx.Exec(`
    INSERT INTO gw.attempts (
     request_id, seq, upstream_id, upstream_model,
     protocol_out, outcome, http_status, error,
     first_byte_ms, duration_ms, started_at
    ) VALUES (
     ?, ?, ?, ?,
     ?, ?, ?, ?,
     ?, ?, ?
    )`,
				c.ID, i+1, a.Upstream, a.Model,
				a.Protocol, result, a.HTTPStatus, detail,
				milliseconds(a.StartedAt, a.FirstByteAt), a.EndedAt.Sub(a.StartedAt).Milliseconds(), a.StartedAt,
			).Error; err != nil {
				return err
			}
		}
		var input, output any
		usage := "unknown"
		if out.Usage != nil {
			input = out.Usage.PromptTokens
			output = out.Usage.CompletionTokens
			usage = "reported"
		}
		return tx.Exec(`
   UPDATE gw.requests SET
    status = ?, input_tokens = ?, output_tokens = ?, usage_status = ?,
    first_output_ms = ?, duration_ms = ?, finished_at = ?
   WHERE id = ?`,
			status, input, output, usage,
			milliseconds(c.StartedAt, out.FirstOutputAt), out.EndedAt.Sub(c.StartedAt).Milliseconds(), out.EndedAt,
			c.ID,
		).Error
	})
}
func (l *Ledger) Sweep(ctx context.Context, cutoff time.Time) error {
	return l.db.WithContext(ctx).Exec(`
  UPDATE gw.requests SET
   status = ?, finished_at = now(),
   duration_ms = EXTRACT(EPOCH FROM (now()-started_at))*1000
  WHERE status = ? AND started_at < ?`,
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
