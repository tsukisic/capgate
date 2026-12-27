package admission

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/tsukisic/capgate/internal/config"
	"github.com/tsukisic/capgate/internal/metrics"
	"github.com/tsukisic/capgate/internal/pg"
	"github.com/tsukisic/capgate/internal/pricing"
	"golang.org/x/sync/singleflight"
	"gorm.io/gorm"
)

// ErrUnavailable indicates Redis or PG cold-load failure; callers must fail closed (503).
var ErrUnavailable = errors.New("admission_unavailable")

type RejectReason string

const (
	ReasonConsumerConcurrency RejectReason = "consumer_concurrency"
	ReasonTPMExceeded         RejectReason = "tpm_exceeded"
	ReasonInsufficientBalance RejectReason = "insufficient_balance"
	ReasonAlreadySettled      RejectReason = "already_settled"
)

const settledTombstoneTTL = 24 * time.Hour

type Request struct {
	RequestID      string
	ConsumerID     string
	SlotKey        string
	SlotLimit      int
	Delegated      bool
	TPM            int64
	EstTokens      int64
	ReserveAmount  int64
	EnforceBalance bool
}

type Result struct {
	Allowed      bool
	Reason       RejectReason
	RetryAfterMs int64
}

// RetryAfterSeconds rounds RetryAfterMs up to whole seconds with a minimum of 1.
func (r Result) RetryAfterSeconds() int {
	if r.RetryAfterMs <= 0 {
		return 1
	}
	secs := int(math.Ceil(float64(r.RetryAfterMs) / 1000.0))
	if secs < 1 {
		return 1
	}
	return secs
}

type CompleteParams struct {
	ConsumerID      string
	RequestID       string
	ReservedAmount  int64
	ActualCost      int64
	TPM             int64
	EstimatedTokens int64
	ActualTokens    int64 // < 0 means unknown usage; skip TPM adjustment
}

// CompletionPlan explicitly enumerates the independent post-finish Redis actions
// derived from CompleteParams. Finalize and Settle remain independent booleans
// (not a mutually exclusive enum) so zero-cost completion still attempts Settle
// after a Finalize error (settle.lua can remove reserved: entries).
type CompletionPlan struct {
	RunFinalize bool
	HadReserve  bool
	RunSettle   bool
	SettleRIDs  []string
}

// PlanCompletion evaluates the post-finish Redis action truth table for params.
func PlanCompletion(params CompleteParams) CompletionPlan {
	hadReserve := params.ReservedAmount > 0
	plan := CompletionPlan{
		RunFinalize: hadReserve || (params.TPM > 0 && params.ActualTokens >= 0),
		HadReserve:  hadReserve,
	}
	if params.ActualCost > 0 {
		// Positive charges stay in finalized:<cost> until the settler worker settles them.
		return plan
	}
	if hadReserve {
		plan.RunSettle = true
		plan.SettleRIDs = []string{params.RequestID}
	}
	return plan
}

type Admission struct {
	redis             *redis.Client
	db                *gorm.DB
	metrics           *metrics.Metrics
	log               *slog.Logger
	leaseTTL          time.Duration
	renewInterval     time.Duration
	writeTimeout      time.Duration
	pgFallbackTimeout time.Duration
	coldLoadGroup     singleflight.Group
}

func New(rdb *redis.Client, db *gorm.DB, cfg config.RedisConfig, m *metrics.Metrics, log *slog.Logger) *Admission {
	cfg = cfg.WithDefaults()
	return &Admission{
		redis:             rdb,
		db:                db,
		metrics:           m,
		log:               log,
		leaseTTL:          cfg.LeaseTTL,
		renewInterval:     cfg.RenewInterval,
		writeTimeout:      cfg.WriteTimeout,
		pgFallbackTimeout: cfg.PGFallbackTimeout,
	}
}

// Admit runs atomic consumer admission (or two-step delegated admission) and starts
// background lease renewal when admitted.
func (a *Admission) Admit(ctx context.Context, req Request) (Result, *Lease, error) {
	if req.ReserveAmount < 0 || req.ReserveAmount > pricing.MaxSafeAmount {
		return Result{}, nil, fmt.Errorf("reserve amount out of safe range: %d", req.ReserveAmount)
	}
	if req.EstTokens < 0 || req.EstTokens > pricing.MaxSafeAmount {
		return Result{}, nil, fmt.Errorf("estimated tokens out of safe range: %d", req.EstTokens)
	}
	if req.Delegated {
		return a.admitDelegated(ctx, req)
	}
	return a.admitDirect(ctx, req)
}

func (a *Admission) admitDirect(ctx context.Context, req Request) (Result, *Lease, error) {
	leaseID := req.RequestID
	if leaseID == "" {
		leaseID = rand.Text()
	}
	res, err := a.runAdmitWithColdLoad(ctx, req.ConsumerID, leaseID, true, req.SlotLimit, req.TPM, req.EstTokens, req.RequestID, req.ReserveAmount, req.EnforceBalance)
	if err != nil {
		a.metrics.IncAdmission("unavailable")
		return Result{}, nil, fmt.Errorf("%w: %w", ErrUnavailable, err)
	}
	if !res.Allowed {
		a.metrics.IncAdmission(string(res.Reason))
		return res, nil, nil
	}
	a.metrics.IncAdmission("admitted")
	lease := a.startLease(ctx, ConsumerLeaseKey(req.ConsumerID), leaseID, "consumer")
	return res, lease, nil
}

// admitDelegated performs two-step admission for service callbacks:
// Step 1 acquires the service slot (lease:c:{svc:kb}).
// Step 2 runs sub's TPM and wallet reservation without touching sub's concurrency slot.
func (a *Admission) admitDelegated(ctx context.Context, req Request) (Result, *Lease, error) {
	leaseID := req.RequestID
	if leaseID == "" {
		leaseID = rand.Text()
	}
	serviceKey := ConsumerLeaseKey(req.SlotKey)
	acquired, err := a.AcquireLease(ctx, serviceKey, leaseID, req.SlotLimit)
	if err != nil {
		a.metrics.IncAdmission("unavailable")
		return Result{}, nil, fmt.Errorf("%w: %w", ErrUnavailable, err)
	}
	if !acquired {
		a.metrics.IncAdmission(string(ReasonConsumerConcurrency))
		return Result{Allowed: false, Reason: ReasonConsumerConcurrency}, nil, nil
	}

	releaseService := func() {
		relCtx, relCancel := context.WithTimeout(context.Background(), a.writeTimeout)
		defer relCancel()
		if relErr := a.ReleaseLease(relCtx, serviceKey, leaseID); relErr != nil && a.log != nil {
			a.log.Warn("release delegated service slot failed", "key", serviceKey, "lease_id", leaseID, "error", relErr)
		}
	}

	if req.TPM > 0 || req.ReserveAmount > 0 {
		res, err := a.runAdmitWithColdLoad(ctx, req.ConsumerID, leaseID, false, 0, req.TPM, req.EstTokens, req.RequestID, req.ReserveAmount, req.EnforceBalance)
		if err != nil {
			releaseService()
			// Step 2 outcome may be unknown (e.g. response lost after Redis wrote p:<rid>);
			// perform best-effort idempotent cleanup for this request_id.
			if req.ReserveAmount > 0 {
				cleanCtx, cleanCancel := context.WithTimeout(context.Background(), a.writeTimeout)
				if settleErr := a.Settle(cleanCtx, req.ConsumerID, []string{req.RequestID}, 0, 0); settleErr != nil && a.log != nil {
					a.log.Warn("rollback delegated settle failed",
						"consumer_id", req.ConsumerID,
						"request_id", req.RequestID,
						"error", settleErr)
				}
				cleanCancel()
			}
			a.metrics.IncAdmission("unavailable")
			return Result{}, nil, fmt.Errorf("%w: %w", ErrUnavailable, err)
		}
		if !res.Allowed {
			releaseService()
			a.metrics.IncAdmission(string(res.Reason))
			return res, nil, nil
		}
	}

	a.metrics.IncAdmission("admitted")
	lease := a.startLease(ctx, serviceKey, leaseID, "service")
	return Result{Allowed: true}, lease, nil
}

func (a *Admission) runAdmitWithColdLoad(ctx context.Context, consumerID, leaseID string, checkConc bool, maxConc int, tpm, estTokens int64, requestID string, reserve int64, enforceBalance bool) (Result, error) {
	for attempt := range 2 {
		status, detail, waitMs, err := a.evalAdmit(ctx, consumerID, leaseID, checkConc, maxConc, tpm, estTokens, requestID, reserve, enforceBalance)
		if err != nil {
			return Result{}, err
		}
		switch status {
		case "ok":
			return Result{Allowed: true}, nil
		case "reject":
			return Result{Allowed: false, Reason: RejectReason(detail), RetryAfterMs: waitMs}, nil
		case "need_load":
			if attempt > 0 {
				return Result{}, errors.New("wallet still unloaded after cold load")
			}
			if err := a.LoadWallet(ctx, consumerID); err != nil {
				return Result{}, err
			}
		default:
			return Result{}, fmt.Errorf("admit script returned %s: %s", status, detail)
		}
	}
	return Result{}, errors.New("admit retry exhausted")
}

func (a *Admission) evalAdmit(ctx context.Context, consumerID, leaseID string, checkConc bool, maxConc int, tpm, estTokens int64, requestID string, reserve int64, enforceBalance bool) (status, detail string, waitMs int64, err error) {
	checkConcFlag := 0
	if checkConc {
		checkConcFlag = 1
	}
	enforceFlag := 0
	if enforceBalance {
		enforceFlag = 1
	}
	keys := []string{
		ConsumerLeaseKey(consumerID),
		RateLimitKey(consumerID),
		WalletKey(consumerID),
		SettledKey(consumerID),
	}
	raw, err := scriptAdmit.Run(ctx, a.redis, keys,
		leaseID,
		checkConcFlag,
		maxConc,
		a.leaseTTL.Milliseconds(),
		tpm,
		estTokens,
		requestID,
		reserve,
		enforceFlag,
	).Slice()
	if err != nil {
		return "", "", 0, err
	}
	if len(raw) == 0 {
		return "", "", 0, errors.New("empty admit reply")
	}
	status, _ = raw[0].(string)
	if len(raw) > 1 {
		detail, _ = raw[1].(string)
	}
	if len(raw) > 2 {
		switch v := raw[2].(type) {
		case int64:
			waitMs = v
		case string:
			waitMs, _ = strconv.ParseInt(v, 10, 64)
		}
	}
	return status, detail, waitMs, nil
}

// LoadWallet loads a consumer's wallet balance, version, running reservations, and
// unsettled terminal charges from a single PostgreSQL REPEATABLE READ READ ONLY
// transaction snapshot (excluding admitting rows), coalesced per consumer via singleflight,
// and installs it atomically into Redis if balance is still missing.
func (a *Admission) LoadWallet(ctx context.Context, consumerID string) error {
	ch := a.coldLoadGroup.DoChan(consumerID, func() (any, error) {
		loadCtx, cancel := context.WithTimeout(context.Background(), a.pgFallbackTimeout)
		defer cancel()

		var balance, version int64
		type pendingItem struct {
			id    string
			state string
		}
		var items []pendingItem

		err := pg.ReadOnlySnapshotTx(loadCtx, a.db, func(tx *gorm.DB) error {
			if err := tx.Raw(`SELECT balance, version FROM capgate.wallets WHERE consumer_id = ?`, consumerID).
				Row().Scan(&balance, &version); err != nil {
				return err
			}

			// Running reservations (explicitly excluding admitting rows).
			runRows, err := tx.Raw(`
				SELECT id, reserved_amount
				FROM capgate.requests
				WHERE consumer_id = ? AND status = 'running' AND reserved_amount > 0`, consumerID).Rows()
			if err != nil {
				return err
			}
			defer func() { _ = runRows.Close() }()
			for runRows.Next() {
				var id string
				var amt int64
				if err := runRows.Scan(&id, &amt); err != nil {
					return err
				}
				items = append(items, pendingItem{id: id, state: "reserved:" + strconv.FormatInt(amt, 10)})
			}
			if err := runRows.Err(); err != nil {
				return err
			}

			// Terminal charged requests without a wallet_entries row yet (for 1.2b Kafka outage cold loads).
			finRows, err := tx.Raw(`
				SELECT r.id, r.cost
				FROM capgate.requests r
				LEFT JOIN capgate.wallet_entries e ON e.request_id = r.id
				WHERE r.consumer_id = ?
				  AND r.status NOT IN ('admitting', 'running')
				  AND r.cost IS NOT NULL
				  AND r.cost > 0
				  AND e.id IS NULL`, consumerID).Rows()
			if err != nil {
				return err
			}
			defer func() { _ = finRows.Close() }()
			for finRows.Next() {
				var id string
				var cost int64
				if err := finRows.Scan(&id, &cost); err != nil {
					return err
				}
				items = append(items, pendingItem{id: id, state: "finalized:" + strconv.FormatInt(cost, 10)})
			}
			return finRows.Err()
		})
		if err != nil {
			a.metrics.IncWalletColdLoad("error")
			return nil, err
		}

		args := make([]any, 0, 2+len(items)*2)
		args = append(args, balance, version)
		for _, it := range items {
			args = append(args, it.id, it.state)
		}

		raw, err := scriptLoadWallet.Run(loadCtx, a.redis, []string{
			WalletKey(consumerID),
			SettledKey(consumerID),
			WalletVersionKey(consumerID),
		}, args...).Slice()
		if err != nil {
			a.metrics.IncWalletColdLoad("error")
			return nil, err
		}
		if len(raw) == 0 {
			a.metrics.IncWalletColdLoad("error")
			return nil, errors.New("empty load_wallet reply")
		}
		status, _ := raw[0].(string)
		switch status {
		case "loaded":
			a.metrics.IncWalletColdLoad("loaded")
			return nil, nil
		case "already_loaded":
			a.metrics.IncWalletColdLoad("already_loaded")
			return nil, nil
		default:
			a.metrics.IncWalletColdLoad("error")
			detail := ""
			if len(raw) > 1 {
				detail, _ = raw[1].(string)
			}
			return nil, fmt.Errorf("load_wallet failed: %s %s", status, detail)
		}
	})

	select {
	case res := <-ch:
		return res.Err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// AcquireLease executes upstream_acquire.lua against key.
func (a *Admission) AcquireLease(ctx context.Context, key, leaseID string, limit int) (bool, error) {
	n, err := scriptUpstreamAcquire.Run(ctx, a.redis, []string{key}, leaseID, limit, a.leaseTTL.Milliseconds()).Int()
	if err != nil {
		return false, err
	}
	return n == 1, nil
}

// RenewLease executes renew.lua; returns false when the lease is missing or expired.
func (a *Admission) RenewLease(ctx context.Context, key, leaseID string) (bool, error) {
	n, err := scriptRenew.Run(ctx, a.redis, []string{key}, leaseID, a.leaseTTL.Milliseconds()).Int()
	if err != nil {
		return false, err
	}
	return n == 1, nil
}

// ReleaseLease executes release.lua to remove only leaseID from key.
func (a *Admission) ReleaseLease(ctx context.Context, key, leaseID string) error {
	return scriptRelease.Run(ctx, a.redis, []string{key}, leaseID).Err()
}

// Finalize runs finalize.lua to transition p:<rid> from reserved -> finalized and
// perform at-most-once TPM token bucket adjustment.
func (a *Admission) Finalize(ctx context.Context, consumerID, requestID string, actualCost, tpm, estTokens, actualTokens int64, hadReserve bool) (string, error) {
	hadReserveFlag := 0
	if hadReserve {
		hadReserveFlag = 1
	}
	raw, err := scriptFinalize.Run(ctx, a.redis,
		[]string{WalletKey(consumerID), RateLimitKey(consumerID), TPMAdjustKey(consumerID, requestID)},
		requestID, actualCost, tpm, estTokens, actualTokens, hadReserveFlag,
	).Slice()
	if err != nil {
		return "", err
	}
	if len(raw) == 0 {
		return "", errors.New("empty finalize reply")
	}
	status, _ := raw[0].(string)
	if status == "err" {
		detail := ""
		if len(raw) > 1 {
			detail, _ = raw[1].(string)
		}
		return "", fmt.Errorf("finalize failed: %s", detail)
	}
	return status, nil
}

// Settle runs settle.lua to remove p:<rid> entries, record bounded settled tombstones,
// and monotonically refresh balance/version.
func (a *Admission) Settle(ctx context.Context, consumerID string, requestIDs []string, newBalance, newVersion int64) error {
	args := make([]any, 0, 3+len(requestIDs))
	args = append(args, newBalance, newVersion, settledTombstoneTTL.Milliseconds())
	for _, rid := range requestIDs {
		args = append(args, rid)
	}
	raw, err := scriptSettle.Run(ctx, a.redis, []string{
		WalletKey(consumerID),
		SettledKey(consumerID),
		WalletVersionKey(consumerID),
	}, args...).Slice()
	if err != nil {
		return err
	}
	if len(raw) > 0 {
		if s, ok := raw[0].(string); ok && s == "err" {
			detail := ""
			if len(raw) > 1 {
				detail, _ = raw[1].(string)
			}
			return fmt.Errorf("settle failed: %s", detail)
		}
	}
	return nil
}

// RefreshBalance refreshes an already-loaded wallet balance monotonically (e.g. after TopUp).
func (a *Admission) RefreshBalance(ctx context.Context, consumerID string, newBalance, newVersion int64) error {
	return a.Settle(ctx, consumerID, nil, newBalance, newVersion)
}

// Complete applies post-finish TPM adjustment (via finalize.lua) and, for
// zero-cost reserved completions, immediately clears p:<rid> via settle.lua.
func (a *Admission) Complete(ctx context.Context, params CompleteParams) error {
	plan := PlanCompletion(params)
	var errs []error
	if plan.RunFinalize {
		if _, err := a.Finalize(ctx, params.ConsumerID, params.RequestID, params.ActualCost, params.TPM, params.EstimatedTokens, params.ActualTokens, plan.HadReserve); err != nil {
			errs = append(errs, err)
		}
	}
	if plan.RunSettle {
		if err := a.Settle(ctx, params.ConsumerID, plan.SettleRIDs, 0, 0); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// CancelReservation releases a wallet reservation and refunds estimated TPM when a
// request cannot be promoted to running after Redis admission succeeded.
func (a *Admission) CancelReservation(ctx context.Context, consumerID, requestID string, reservedAmount, tpm, estTokens int64) error {
	return a.Complete(ctx, CompleteParams{
		ConsumerID:      consumerID,
		RequestID:       requestID,
		ReservedAmount:  reservedAmount,
		ActualCost:      0,
		TPM:             tpm,
		EstimatedTokens: estTokens,
		ActualTokens:    0,
	})
}

func (a *Admission) acquireManagedLease(ctx context.Context, redisKey string, limit int, denyMetric, scope string) (context.Context, func(), bool, error) {
	if limit <= 0 {
		a.metrics.IncAdmission(denyMetric)
		return ctx, nil, false, nil
	}
	leaseID := rand.Text()
	acquired, err := a.AcquireLease(ctx, redisKey, leaseID, limit)
	if err != nil {
		a.metrics.IncAdmission("unavailable")
		return ctx, nil, false, fmt.Errorf("%w: %w", ErrUnavailable, err)
	}
	if !acquired {
		a.metrics.IncAdmission(denyMetric)
		return ctx, nil, false, nil
	}
	lease := a.startLease(ctx, redisKey, leaseID, scope)
	return lease.Context(), lease.Release, true, nil
}

// UpstreamSlots returns a proxy.UpstreamLeaseSlots adapter backed by Redis lease:up:{uid}.
func (a *Admission) UpstreamSlots(upstreams []config.Upstream) *UpstreamLeaseAdapter {
	limits := make(map[string]int, len(upstreams))
	for _, u := range upstreams {
		limits[u.ID] = u.MaxConcurrency
	}
	return &UpstreamLeaseAdapter{admission: a, limits: limits}
}

// UpstreamLeaseAdapter adapts Admission to proxy.UpstreamLeaseSlots.
type UpstreamLeaseAdapter struct {
	admission *Admission
	limits    map[string]int
}

func (u *UpstreamLeaseAdapter) AcquireUpstream(ctx context.Context, upstream string) (context.Context, func(), bool, error) {
	return u.admission.acquireManagedLease(ctx, UpstreamLeaseKey(upstream), u.limits[upstream], "upstream_capacity", "upstream")
}

// ConsumerSlots returns a consumerslots.LeaseSlots adapter backed by Redis lease:c:{cid}.
func (a *Admission) ConsumerSlots() *ConsumerLeaseAdapter {
	return &ConsumerLeaseAdapter{admission: a}
}

// ConsumerLeaseAdapter adapts Admission to consumerslots.ConsumerSlots & consumerslots.LeaseSlots.
type ConsumerLeaseAdapter struct {
	admission *Admission
}

func (c *ConsumerLeaseAdapter) TryAcquire(ctx context.Context, key string, limit int) (func(), bool) {
	_, release, ok, err := c.AcquireLease(ctx, key, limit, "consumer")
	if err != nil {
		return nil, false
	}
	return release, ok
}

func (c *ConsumerLeaseAdapter) AcquireLease(ctx context.Context, key string, limit int, scope string) (context.Context, func(), bool, error) {
	if key == "" {
		c.admission.metrics.IncAdmission(string(ReasonConsumerConcurrency))
		return ctx, nil, false, nil
	}
	if scope == "" {
		scope = "consumer"
	}
	return c.admission.acquireManagedLease(ctx, ConsumerLeaseKey(key), limit, string(ReasonConsumerConcurrency), scope)
}
