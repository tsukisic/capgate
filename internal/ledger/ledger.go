// Package ledger persists call metadata without storing request or response bodies.
package ledger

import (
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/tsukisic/capgate/internal/call"
	"github.com/tsukisic/capgate/internal/config"
	"github.com/tsukisic/capgate/internal/identity"
	"github.com/tsukisic/capgate/internal/pg"
	"github.com/tsukisic/capgate/internal/pricing"
	"github.com/tsukisic/capgate/internal/protocol"
	"gorm.io/gorm"
)

const (
	WriteTimeout         = 5 * time.Second
	sweepBatchSize       = 200
	sweepAdvisoryLockKey = int64(0x67775f7377656570) // "gw_sweep"
)

// SettlementEvent carries the finalized usage, charge, or reservation-release
// intent written inside the winning Finish, RejectAdmittingWithRelease, or Sweep
// PostgreSQL transaction.
type SettlementEvent struct {
	RequestID       string
	ConsumerID      string
	Capability      string
	Kind            string
	Status          call.RequestStatus
	InputTokens     int64
	CachedTokens    int64
	ReasoningTokens int64
	OutputTokens    int64
	UsageStatus     string
	Cost            int64
	Rerouted        bool
	FirstOutputMs   *int64
	FinishedAt      time.Time
	ReleaseOnly     bool
}

// SettlementHook executes inside the winning terminal transaction (transactional
// outbox insert). Returning an error rolls back the terminal state transition and attempts.
type SettlementHook func(tx *gorm.DB, event SettlementEvent) error

// PostSweepHook executes after a Sweep PostgreSQL transaction commits.
type PostSweepHook func(ctx context.Context, event SettlementEvent)

type FinishResult struct {
	Won        bool
	ConsumerID string
	Cost       *int64
}

type SweepResult struct {
	AdmittingAbandoned int
	RunningAbandoned   int
	Skipped            bool
}

type Ledger struct {
	db        *gorm.DB
	hookMu    sync.RWMutex
	settle    SettlementHook
	postSweep PostSweepHook

	// Package-internal test synchronization points invoked while holding the row lock.
	onFinishLocked       func()
	onSweepRunningLocked func(id string)
}

func New(db *gorm.DB) *Ledger { return &Ledger{db: db} }

// DB returns the underlying database handle for read-only admin queries sharing the ledger pool.
func (l *Ledger) DB() *gorm.DB { return l.db }

// SetSettlementHook installs or replaces the settlement hook safely across goroutines.
func (l *Ledger) SetSettlementHook(hook SettlementHook) {
	l.hookMu.Lock()
	l.settle = hook
	l.hookMu.Unlock()
}

// SetPostSweepHook installs a callback invoked after a Sweep transaction commits.
func (l *Ledger) SetPostSweepHook(hook PostSweepHook) {
	l.hookMu.Lock()
	l.postSweep = hook
	l.hookMu.Unlock()
}

// WithSettlementHook installs hook on l and returns l for chaining.
func (l *Ledger) WithSettlementHook(hook SettlementHook) *Ledger {
	l.SetSettlementHook(hook)
	return l
}

func (l *Ledger) settlementHooks() (SettlementHook, PostSweepHook) {
	l.hookMu.RLock()
	hook, postSweep := l.settle, l.postSweep
	l.hookMu.RUnlock()
	return hook, postSweep
}

func (l *Ledger) Owner(ctx context.Context, id string) (project, consumer string, err error) {
	project, consumer, _, err = l.OwnerWithTrace(ctx, id)
	return project, consumer, err
}

// OwnerWithTrace returns the owning project, consumer and optional trace ID of a parent request.
func (l *Ledger) OwnerWithTrace(ctx context.Context, id string) (project, consumer, traceID string, err error) {
	var row requestRow
	err = l.db.WithContext(ctx).Select("project_id", "consumer_id", "trace_id").Where("id = ?", id).Take(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return "", "", "", ErrNotFound
	}
	if row.TraceID != nil {
		traceID = *row.TraceID
	}
	return row.ProjectID, row.ConsumerID, traceID, err
}

func (l *Ledger) Start(ctx context.Context, c call.Call, p identity.Principal, client, trace string) error {
	return l.start(ctx, c, p, client, trace, string(config.KindForProtocol(c.Protocol)), call.RequestRunning)
}

// StartAdmitting records a request in the pre-upstream admitting state along with
// its reserved micro-unit amount.
func (l *Ledger) StartAdmitting(ctx context.Context, c call.Call, p identity.Principal, client, trace string) error {
	kind := string(config.KindForProtocol(c.Protocol))
	if c.Protocol == protocol.ProtocolMCP {
		kind = "tool"
	}
	return l.start(ctx, c, p, client, trace, kind, call.RequestAdmitting)
}

func (l *Ledger) StartIngest(ctx context.Context, c call.Call, p identity.Principal, client, trace string) error {
	return l.start(ctx, c, p, client, trace, "ingest", call.RequestRunning)
}

func (l *Ledger) StartTool(ctx context.Context, c call.Call, p identity.Principal, client, trace string) error {
	c.Protocol = protocol.ProtocolMCP
	return l.start(ctx, c, p, client, trace, "tool", call.RequestRunning)
}

func (l *Ledger) start(ctx context.Context, c call.Call, p identity.Principal, client, trace, kind string, status call.RequestStatus) error {
	row := requestRow{
		ID:              c.ID,
		ParentRequestID: p.ParentRequestID,
		ConsumerID:      p.ConsumerID,
		Client:          &client,
		TraceID:         &trace,
		Capability:      c.Capability,
		Stream:          c.Stream,
		Status:          status,
		ReservedAmount:  c.ReservedAmount,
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

// RejectAdmitting conditionally transitions an admitting request to rejected
// with zero charge without emitting an outbox release event (used when Redis
// admission deterministically rejected and wrote no reservation).
// It returns won=true only when this call claimed the terminal state.
func (l *Ledger) RejectAdmitting(ctx context.Context, id, reason string) (bool, error) {
	return l.rejectAdmitting(ctx, id, reason, false)
}

// RejectAdmittingWithRelease conditionally transitions an admitting request to
// rejected with zero charge and, when reserved_amount > 0, writes a release-only
// settlement event in the same PG transaction so Redis p:<rid> is guaranteed to
// be cleaned up even if Redis admission timed out.
func (l *Ledger) RejectAdmittingWithRelease(ctx context.Context, id, reason string) (bool, error) {
	return l.rejectRequest(ctx, id, reason, true, false)
}

// AbortBeforeDispatchWithRelease conditionally transitions an admitting or
// already-promoted running request (when PromoteToRunning had an uncertain outcome
// and the caller has confirmed nothing was dispatched upstream) to rejected with
// zero charge and writes a release-only settlement event in the same PG transaction
// when reserved_amount > 0.
func (l *Ledger) AbortBeforeDispatchWithRelease(ctx context.Context, id, reason string) (bool, error) {
	return l.rejectRequest(ctx, id, reason, true, true)
}

func (l *Ledger) rejectAdmitting(ctx context.Context, id, reason string, emitRelease bool) (bool, error) {
	return l.rejectRequest(ctx, id, reason, emitRelease, false)
}

func (l *Ledger) rejectRequest(ctx context.Context, id, reason string, emitRelease, includeRunning bool) (bool, error) {
	var rejectReason *string
	if reason != "" {
		rejectReason = &reason
	}
	hook, _ := l.settlementHooks()
	won := false
	err := l.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var consumerID, capability, kind string
		var reservedAmount int64
		var finishedAt time.Time
		var err error
		if includeRunning {
			err = tx.Raw(abortBeforeDispatchSQL,
				call.RequestRejected, rejectReason, id, call.RequestAdmitting, call.RequestRunning,
			).Row().Scan(&consumerID, &reservedAmount, &capability, &kind, &finishedAt)
		} else {
			err = tx.Raw(rejectAdmittingSQL,
				call.RequestRejected, rejectReason, id, call.RequestAdmitting,
			).Row().Scan(&consumerID, &reservedAmount, &capability, &kind, &finishedAt)
		}
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		if emitRelease && reservedAmount > 0 && hook != nil {
			ev := SettlementEvent{
				RequestID:   id,
				ConsumerID:  consumerID,
				Capability:  capability,
				Kind:        kind,
				Status:      call.RequestRejected,
				UsageStatus: "unknown",
				Cost:        0,
				FinishedAt:  finishedAt.UTC(),
				ReleaseOnly: true,
			}
			if err := hook(tx, ev); err != nil {
				return err
			}
		}
		won = true
		return nil
	})
	if err != nil {
		return false, err
	}
	return won, nil
}

// PromoteToRunning conditionally promotes an admitting request to running.
// Only the caller receiving won=true is permitted to dispatch upstream.
func (l *Ledger) PromoteToRunning(ctx context.Context, id string) (bool, error) {
	var claimedID string
	err := l.db.WithContext(ctx).Raw(promoteToRunningSQL,
		call.RequestRunning, id, call.RequestAdmitting,
	).Row().Scan(&claimedID)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, nil
}

func (l *Ledger) Finish(c call.Call, out call.Outcome, price pricing.Snapshot) error {
	_, err := l.FinishWithResult(c, out, price)
	return err
}

func (l *Ledger) FinishWithResult(c call.Call, out call.Outcome, price pricing.Snapshot) (FinishResult, error) {
	cost, pricingErr := price.Cost(out)
	// Invalid upstream usage or an out-of-range charge still leaves a terminal
	// record and attempts. The NULL cost can be investigated separately.
	res, err := l.finish(c, out, out.RequestStatus(), cost)
	return res, errors.Join(err, pricingErr)
}

// FinishWithoutAttempts records terminal state for a tool or upload.
func (l *Ledger) FinishWithoutAttempts(c call.Call, status call.RequestStatus, endedAt time.Time) error {
	_, err := l.FinishWithoutAttemptsWithResult(c, status, endedAt)
	return err
}

func (l *Ledger) FinishWithoutAttemptsWithResult(c call.Call, status call.RequestStatus, endedAt time.Time) (FinishResult, error) {
	return l.finish(c, call.Outcome{EndedAt: endedAt}, status, nil)
}

func (l *Ledger) finish(c call.Call, out call.Outcome, status call.RequestStatus, cost *int64) (FinishResult, error) {
	ctx, cancel := pg.DetachedTimeout(context.Background(), WriteTimeout)
	defer cancel()

	var inputTokens, outputTokens, cachedTokens, reasoningTokens *int64
	usageStatus := "unknown"
	usageValid := out.Usage.Valid()
	if usageValid {
		inputTokens = &out.Usage.PromptTokens
		outputTokens = &out.Usage.CompletionTokens
		cachedTokens = out.Usage.CachedTokens
		reasoningTokens = out.Usage.ReasoningTokens
		usageStatus = "reported"
	}
	firstOutputMs := milliseconds(c.StartedAt, out.FirstOutputAt)
	durationMs := out.EndedAt.Sub(c.StartedAt).Milliseconds()
	// The configured settlement hook writes usage or release events to the outbox in this transaction.
	// A competing finisher that loses the transition returns silently without invoking it.
	hook, _ := l.settlementHooks()

	var result FinishResult
	err := l.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var consumerID, capability, kind string
		var reservedAmount int64
		// First statement in the transaction claims the terminal transition
		// optimistically. Losers exit immediately without writing attempts or settling.
		err := tx.Raw(finishRunningSQL,
			status,
			inputTokens, outputTokens, cachedTokens, reasoningTokens,
			usageStatus, cost, firstOutputMs, durationMs, out.EndedAt,
			c.ID, call.RequestRunning,
		).Row().Scan(&consumerID, &reservedAmount, &capability, &kind)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		if l.onFinishLocked != nil {
			l.onFinishLocked()
		}

		attempts := make([]attemptRow, len(out.Attempts))
		for i, a := range out.Attempts {
			_, outcome, detail := a.Terminal()
			attempts[i] = attemptRow{
				RequestID:     c.ID,
				Seq:           i + 1,
				UpstreamID:    a.Upstream,
				UpstreamModel: new(a.Model),
				ProtocolOut:   new(a.Protocol),
				Outcome:       outcome,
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

		var costVal int64
		if cost != nil && *cost > 0 {
			costVal = *cost
		}
		hasUsage := costVal > 0 || status == call.RequestOK || status == call.RequestBrokenAfterOutput || usageValid || firstOutputMs != nil
		releaseOnly := !hasUsage && reservedAmount > 0
		if (hasUsage || releaseOnly) && hook != nil {
			ev := SettlementEvent{
				RequestID:   c.ID,
				ConsumerID:  consumerID,
				Capability:  capability,
				Kind:        kind,
				Status:      status,
				UsageStatus: usageStatus,
				Cost:        costVal,
				Rerouted:    !releaseOnly && out.Rerouted,
				FinishedAt:  out.EndedAt.UTC(),
				ReleaseOnly: releaseOnly,
			}
			if !releaseOnly && firstOutputMs != nil {
				ev.FirstOutputMs = firstOutputMs
			}
			if inputTokens != nil {
				ev.InputTokens = *inputTokens
			}
			if cachedTokens != nil {
				ev.CachedTokens = *cachedTokens
			}
			if reasoningTokens != nil {
				ev.ReasoningTokens = *reasoningTokens
			}
			if outputTokens != nil {
				ev.OutputTokens = *outputTokens
			}
			if err := hook(tx, ev); err != nil {
				return err
			}
		}

		result = FinishResult{
			Won:        true,
			ConsumerID: consumerID,
			Cost:       cost,
		}
		return nil
	})
	if err != nil {
		return FinishResult{}, err
	}
	return result, nil
}

func milliseconds(start time.Time, end *time.Time) *int64 {
	if end == nil {
		return nil
	}
	d := end.Sub(start)
	if d < 0 {
		return nil
	}
	return new(d.Milliseconds())
}

// Sweep marks overdue running requests abandoned using runningCutoff.
func (l *Ledger) Sweep(ctx context.Context, runningCutoff time.Time) error {
	_, err := l.SweepWithCutoffs(ctx, time.Time{}, runningCutoff)
	return err
}

// SweepWithAdvisoryLock acquires a session-level PostgreSQL advisory lock on a
// dedicated connection from the underlying *sql.DB before running SweepWithCutoffs,
// preventing concurrent worker instances from scanning the same overdue rows.
// When another instance already holds the lock, it returns Skipped: true without error.
func (l *Ledger) SweepWithAdvisoryLock(ctx context.Context, admittingCutoff, runningCutoff time.Time) (SweepResult, error) {
	var result SweepResult
	locked, err := pg.WithAdvisoryLock(ctx, l.db, sweepAdvisoryLockKey, WriteTimeout, func(lockCtx context.Context) error {
		var sweepErr error
		result, sweepErr = l.SweepWithCutoffs(lockCtx, admittingCutoff, runningCutoff)
		return sweepErr
	})
	if err != nil {
		return result, err
	}
	if !locked {
		return SweepResult{Skipped: true}, nil
	}
	return result, nil
}

// SweepWithCutoffs abandons overdue admitting rows (at zero cost) and overdue
// running rows (settling reserved_amount when positive). A zero cutoff skips
// that state.
func (l *Ledger) SweepWithCutoffs(ctx context.Context, admittingCutoff, runningCutoff time.Time) (SweepResult, error) {
	var result SweepResult
	var errs []error

	if !admittingCutoff.IsZero() {
		n, err := l.sweepAdmitting(ctx, admittingCutoff)
		result.AdmittingAbandoned = n
		if err != nil {
			errs = append(errs, err)
		}
	}
	if !runningCutoff.IsZero() {
		n, err := l.sweepRunning(ctx, runningCutoff)
		result.RunningAbandoned = n
		if err != nil {
			errs = append(errs, err)
		}
	}
	return result, errors.Join(errs...)
}

func (l *Ledger) sweepAdmitting(ctx context.Context, cutoff time.Time) (int, error) {
	hook, postSweep := l.settlementHooks()
	total := 0
	for {
		var ids []string
		if err := l.db.WithContext(ctx).Raw(sweepCandidatesSQL, call.RequestAdmitting, cutoff, sweepBatchSize).Scan(&ids).Error; err != nil {
			return total, err
		}
		if len(ids) == 0 {
			return total, nil
		}
		var batchErrs []error
		progressed := false
		for _, id := range ids {
			won, err := l.sweepAdmittingOne(ctx, id, hook, postSweep)
			if err != nil {
				batchErrs = append(batchErrs, err)
				continue
			}
			if won {
				total++
				progressed = true
			}
		}
		if len(batchErrs) > 0 || len(ids) < sweepBatchSize || !progressed {
			return total, errors.Join(batchErrs...)
		}
	}
}

func (l *Ledger) sweepAdmittingOne(ctx context.Context, id string, hook SettlementHook, postSweep PostSweepHook) (bool, error) {
	won := false
	var reservedAmount int64
	var ev SettlementEvent
	err := l.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var consumerID, capability, kind string
		var finishedAt time.Time
		err := tx.Raw(sweepAdmittingOneSQL,
			call.RequestAbandoned, id, call.RequestAdmitting,
		).Row().Scan(&consumerID, &reservedAmount, &capability, &kind, &finishedAt)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		ev = SettlementEvent{
			RequestID:   id,
			ConsumerID:  consumerID,
			Capability:  capability,
			Kind:        kind,
			Status:      call.RequestAbandoned,
			UsageStatus: "unknown",
			Cost:        0,
			FinishedAt:  finishedAt.UTC(),
			ReleaseOnly: true,
		}
		if reservedAmount > 0 && hook != nil {
			if err := hook(tx, ev); err != nil {
				return err
			}
		}
		won = true
		return nil
	})
	if err != nil {
		return false, err
	}
	if won && postSweep != nil && reservedAmount > 0 {
		postSweep(ctx, ev)
	}
	return won, nil
}

func (l *Ledger) sweepRunning(ctx context.Context, cutoff time.Time) (int, error) {
	hook, postSweep := l.settlementHooks()
	total := 0
	for {
		var ids []string
		if err := l.db.WithContext(ctx).Raw(sweepCandidatesSQL, call.RequestRunning, cutoff, sweepBatchSize).Scan(&ids).Error; err != nil {
			return total, err
		}
		if len(ids) == 0 {
			return total, nil
		}
		var batchErrs []error
		progressed := false
		for _, id := range ids {
			won, err := l.sweepRunningOne(ctx, id, hook, postSweep)
			if err != nil {
				batchErrs = append(batchErrs, err)
				continue
			}
			if won {
				total++
				progressed = true
			}
		}
		if len(batchErrs) > 0 || len(ids) < sweepBatchSize || !progressed {
			return total, errors.Join(batchErrs...)
		}
	}
}

func (l *Ledger) sweepRunningOne(ctx context.Context, id string, hook SettlementHook, postSweep PostSweepHook) (bool, error) {
	won := false
	var reservedAmount int64
	var ev SettlementEvent
	err := l.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var consumerID, capability, kind string
		var finishedAt time.Time
		err := tx.Raw(sweepRunningOneSQL, call.RequestAbandoned, id, call.RequestRunning).
			Row().Scan(&consumerID, &reservedAmount, &capability, &kind, &finishedAt)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		if l.onSweepRunningLocked != nil {
			l.onSweepRunningLocked(id)
		}
		cost := reservedAmount
		releaseOnly := false
		if kind == "tool" {
			cost = 0
			releaseOnly = true
		}
		ev = SettlementEvent{
			RequestID:   id,
			ConsumerID:  consumerID,
			Capability:  capability,
			Kind:        kind,
			Status:      call.RequestAbandoned,
			UsageStatus: "unknown",
			Cost:        cost,
			FinishedAt:  finishedAt.UTC(),
			ReleaseOnly: releaseOnly,
		}
		if reservedAmount > 0 && hook != nil {
			if err := hook(tx, ev); err != nil {
				return err
			}
		}
		won = true
		return nil
	})
	if err != nil {
		return false, err
	}
	if won && postSweep != nil && (ev.Cost > 0 || (ev.ReleaseOnly && reservedAmount > 0)) {
		postSweep(ctx, ev)
	}
	return won, nil
}

func (l *Ledger) Run(ctx context.Context, interval, maxAge time.Duration, log *slog.Logger) {
	l.RunWithCutoffs(ctx, interval, 0, maxAge, log)
}

func (l *Ledger) RunWithCutoffs(ctx context.Context, interval, admittingMaxAge, runningMaxAge time.Duration, log *slog.Logger) {
	l.runLoop(ctx, interval, admittingMaxAge, runningMaxAge, false, log)
}

// RunWithAdvisoryLock runs the periodic request sweeper guarded by a session-level
// PostgreSQL advisory lock so multiple worker instances do not duplicate scans.
func (l *Ledger) RunWithAdvisoryLock(ctx context.Context, interval, admittingMaxAge, runningMaxAge time.Duration, log *slog.Logger) {
	l.runLoop(ctx, interval, admittingMaxAge, runningMaxAge, true, log)
}

func (l *Ledger) runLoop(ctx context.Context, interval, admittingMaxAge, runningMaxAge time.Duration, useAdvisoryLock bool, log *slog.Logger) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			sweepCtx, cancel := context.WithTimeout(ctx, WriteTimeout)
			var admittingCutoff, runningCutoff time.Time
			if admittingMaxAge > 0 {
				admittingCutoff = now.Add(-admittingMaxAge)
			}
			if runningMaxAge > 0 {
				runningCutoff = now.Add(-runningMaxAge)
			}
			var err error
			if useAdvisoryLock {
				_, err = l.SweepWithAdvisoryLock(sweepCtx, admittingCutoff, runningCutoff)
			} else {
				_, err = l.SweepWithCutoffs(sweepCtx, admittingCutoff, runningCutoff)
			}
			if err != nil && ctx.Err() == nil {
				log.Error("ledger sweep", "error", err)
			}
			cancel()
		}
	}
}
