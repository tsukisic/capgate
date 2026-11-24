// Package reconcile verifies PostgreSQL wallet/outbox/DLQ invariants and repairs
// stale Redis wal:{cid} pending entries and outdated balance snapshots via settle.lua.
package reconcile

import (
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/tsukisic/gateway/internal/admission"
	"github.com/tsukisic/gateway/internal/call"
	"github.com/tsukisic/gateway/internal/pg"
	"gorm.io/gorm"
)

const (
	// AdvisoryLockKey is the fixed 64-bit PostgreSQL session advisory lock key
	// ("gw_recon") preventing concurrent worker instances from duplicating reconciliation.
	AdvisoryLockKey int64 = 0x67775f7265636f6e

	defaultOrphanGrace = 30 * time.Second
	defaultScanCount   = int64(200)
	unlockTimeout      = 5 * time.Second
)

// BalanceDiscrepancy reports a consumer whose gw.wallets.balance differs from
// COALESCE(SUM(gw.wallet_entries.amount), 0).
type BalanceDiscrepancy struct {
	ConsumerID    string `json:"consumer_id"`
	WalletBalance int64  `json:"wallet_balance"`
	EntriesSum    int64  `json:"entries_sum"`
	Diff          int64  `json:"diff"`
}

// Report captures the result of a read-only check or advisory-locked repair run.
type Report struct {
	CheckedAt                 time.Time            `json:"checked_at"`
	Skipped                   bool                 `json:"skipped,omitempty"`
	Repaired                  bool                 `json:"repaired"`
	BalanceDiscrepancies      []BalanceDiscrepancy `json:"balance_discrepancies"`
	UnsettledTerminalRequests int64                `json:"unsettled_terminal_requests"`
	OutboxBacklog             int64                `json:"outbox_backlog"`
	DLQUnreplayed             int64                `json:"dlq_unreplayed"`
	DLQTotal                  int64                `json:"dlq_total"`
	RedisPendingCleaned       int64                `json:"redis_pending_cleaned"`
	RedisPendingRemaining     int64                `json:"redis_pending_remaining"`
	RedisBalancesRefreshed    int64                `json:"redis_balances_refreshed"`
	Clean                     bool                 `json:"clean"`
}

// Config configures reconciliation behavior.
type Config struct {
	// OrphanGrace is the minimum age a Redis p:<rid> entry with no matching row in
	// gw.requests or gw.wallet_entries must be observed before repair deletes it.
	// Negative values disable the grace period (immediate cleanup when no active lease exists).
	// Zero defaults to 30s.
	OrphanGrace time.Duration

	// Now optionally overrides the wall clock for deterministic tests.
	Now func() time.Time
}

// Reconciler checks PostgreSQL billing/outbox/DLQ invariants and repairs stale Redis
// wallet state via the shared admission.Settle (settle.lua) script.
type Reconciler struct {
	db          *gorm.DB
	rdb         *redis.Client
	admitter    *admission.Admission
	orphanGrace time.Duration
	now         func() time.Time
	log         *slog.Logger

	mu         sync.Mutex
	orphanSeen map[string]time.Time
}

// New creates a Reconciler. rdb and admitter may be nil when Redis is not configured.
func New(db *gorm.DB, rdb *redis.Client, admitter *admission.Admission, cfg Config, log *slog.Logger) *Reconciler {
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	grace := cfg.OrphanGrace
	if grace == 0 {
		grace = defaultOrphanGrace
	} else if grace < 0 {
		grace = 0
	}
	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	return &Reconciler{
		db:          db,
		rdb:         rdb,
		admitter:    admitter,
		orphanGrace: grace,
		now:         nowFn,
		log:         log,
		orphanSeen:  make(map[string]time.Time),
	}
}

// Check runs a read-only reconciliation pass without acquiring the advisory lock
// and without mutating Redis or PostgreSQL.
func (r *Reconciler) Check(ctx context.Context) (Report, error) {
	return r.run(ctx, false)
}

// RunOnce acquires the session-level PostgreSQL advisory lock on a single dedicated
// connection borrowed from the underlying *sql.DB, executes a repair pass, and
// unlocks on the same connection before returning it to the pool.
func (r *Reconciler) RunOnce(ctx context.Context) (Report, error) {
	sqlDB, err := r.db.DB()
	if err != nil {
		return Report{}, err
	}
	conn, err := sqlDB.Conn(ctx)
	if err != nil {
		return Report{}, err
	}
	defer func() { _ = conn.Close() }()

	var locked bool
	if err := conn.QueryRowContext(ctx, tryAdvisoryLockSQL, AdvisoryLockKey).Scan(&locked); err != nil {
		return Report{}, err
	}
	if !locked {
		return Report{
			CheckedAt:            r.now().UTC(),
			Skipped:              true,
			BalanceDiscrepancies: make([]BalanceDiscrepancy, 0),
		}, nil
	}
	defer func() {
		unlockCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), unlockTimeout)
		defer cancel()
		_, _ = conn.ExecContext(unlockCtx, advisoryUnlockSQL, AdvisoryLockKey)
	}()

	return r.run(ctx, true)
}

// Run executes RunOnce periodically until ctx is canceled.
func (r *Reconciler) Run(ctx context.Context, interval time.Duration) {
	if interval <= 0 {
		interval = time.Minute
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			runCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
			rep, err := r.RunOnce(runCtx)
			cancel()
			if err != nil {
				if ctx.Err() == nil {
					r.log.Error("reconcile run failed", "error", err)
				}
				continue
			}
			if rep.Skipped {
				continue
			}
			if !rep.Clean || rep.RedisPendingCleaned > 0 || rep.RedisBalancesRefreshed > 0 {
				r.log.Info("reconcile completed",
					"clean", rep.Clean,
					"balance_discrepancies", len(rep.BalanceDiscrepancies),
					"unsettled_terminal_requests", rep.UnsettledTerminalRequests,
					"outbox_backlog", rep.OutboxBacklog,
					"dlq_unreplayed", rep.DLQUnreplayed,
					"dlq_total", rep.DLQTotal,
					"redis_pending_cleaned", rep.RedisPendingCleaned,
					"redis_pending_remaining", rep.RedisPendingRemaining,
					"redis_balances_refreshed", rep.RedisBalancesRefreshed,
				)
			}
		}
	}
}

func (r *Reconciler) run(ctx context.Context, repair bool) (Report, error) {
	report := Report{
		CheckedAt:            r.now().UTC(),
		Repaired:             repair,
		BalanceDiscrepancies: make([]BalanceDiscrepancy, 0),
	}

	// Read PostgreSQL wallet, request, outbox, and DLQ counts within a single
	// REPEATABLE READ READ ONLY snapshot so concurrent settlements cannot produce
	// false balance discrepancies.
	if err := r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		rows, err := tx.Raw(balanceDiscrepanciesSQL).Rows()
		if err != nil {
			return err
		}
		for rows.Next() {
			var d BalanceDiscrepancy
			if err := rows.Scan(&d.ConsumerID, &d.WalletBalance, &d.EntriesSum, &d.Diff); err != nil {
				_ = rows.Close()
				return err
			}
			report.BalanceDiscrepancies = append(report.BalanceDiscrepancies, d)
		}
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			return err
		}
		if err := rows.Close(); err != nil {
			return err
		}

		if err := tx.Raw(unsettledTerminalRequestsSQL).Row().Scan(&report.UnsettledTerminalRequests); err != nil {
			return err
		}
		if err := tx.Raw(outboxBacklogSQL).Row().Scan(&report.OutboxBacklog); err != nil {
			return err
		}
		if err := tx.Raw(dlqCountsSQL).Row().Scan(&report.DLQTotal, &report.DLQUnreplayed); err != nil {
			return err
		}
		return nil
	}, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true}); err != nil {
		return Report{}, err
	}

	if r.rdb != nil {
		cleaned, remaining, refreshed, err := r.reconcileRedis(ctx, repair)
		if err != nil {
			return Report{}, err
		}
		report.RedisPendingCleaned = cleaned
		report.RedisPendingRemaining = remaining
		report.RedisBalancesRefreshed = refreshed
	}

	report.Clean = len(report.BalanceDiscrepancies) == 0 &&
		report.UnsettledTerminalRequests == 0 &&
		report.OutboxBacklog == 0 &&
		report.RedisPendingRemaining == 0
	return report, nil
}

type requestState struct {
	status   call.RequestStatus
	cost     *int64
	hasEntry bool
}

func (r *Reconciler) reconcileRedis(ctx context.Context, repair bool) (cleaned, remaining, refreshed int64, err error) {
	now := r.now()
	observedOrphans := make(map[string]struct{})
	seenKeys := make(map[string]struct{})

	var cursor uint64
	for {
		keys, nextCursor, scanErr := r.rdb.Scan(ctx, cursor, "wal:{*}", defaultScanCount).Result()
		if scanErr != nil {
			return 0, 0, 0, scanErr
		}
		for _, key := range keys {
			if _, dup := seenKeys[key]; dup {
				continue
			}
			seenKeys[key] = struct{}{}

			cid, ok := consumerIDFromWalletKey(key)
			if !ok {
				continue
			}
			cCleaned, cRemaining, cRefreshed, cErr := r.reconcileConsumerWallet(ctx, key, cid, repair, now, observedOrphans)
			if cErr != nil {
				return cleaned, remaining, refreshed, cErr
			}
			cleaned += cCleaned
			remaining += cRemaining
			refreshed += cRefreshed
		}
		cursor = nextCursor
		if cursor == 0 {
			break
		}
	}

	// Prune orphanSeen entries that are no longer present in Redis.
	r.mu.Lock()
	for k := range r.orphanSeen {
		if _, alive := observedOrphans[k]; !alive {
			delete(r.orphanSeen, k)
		}
	}
	r.mu.Unlock()

	return cleaned, remaining, refreshed, nil
}

func (r *Reconciler) reconcileConsumerWallet(
	ctx context.Context,
	walKey, consumerID string,
	repair bool,
	now time.Time,
	observedOrphans map[string]struct{},
) (cleaned, remaining, refreshed int64, err error) {
	fields, err := r.rdb.HGetAll(ctx, walKey).Result()
	if err != nil {
		return 0, 0, 0, err
	}
	if len(fields) == 0 {
		return 0, 0, 0, nil
	}

	pendingRIDs := make([]string, 0)
	for field := range fields {
		if rid, ok := strings.CutPrefix(field, "p:"); ok && rid != "" {
			pendingRIDs = append(pendingRIDs, rid)
		}
	}

	if !repair {
		return 0, int64(len(pendingRIDs)), 0, nil
	}

	// Read PG wallet snapshot for monotonic balance refresh.
	var pgBalance, pgVersion int64
	hasPGWallet := true
	err = r.db.WithContext(ctx).Raw(selectWalletSnapshotSQL, consumerID).Row().Scan(&pgBalance, &pgVersion)
	if errors.Is(err, sql.ErrNoRows) {
		hasPGWallet = false
		pgBalance, pgVersion = 0, 0
	} else if err != nil {
		return 0, 0, 0, err
	}

	_, balanceLoaded := fields["balance"]
	var redisVersion int64
	if rawVer, ok := fields["version"]; ok {
		redisVersion, _ = strconv.ParseInt(rawVer, 10, 64)
	}
	needsBalanceRefresh := balanceLoaded && hasPGWallet && pgVersion > redisVersion

	var staleRIDs []string
	if len(pendingRIDs) > 0 {
		reqStates, entrySet, qErr := r.lookupPendingStates(ctx, pendingRIDs)
		if qErr != nil {
			return 0, 0, 0, qErr
		}
		for _, rid := range pendingRIDs {
			if entrySet[rid] {
				staleRIDs = append(staleRIDs, rid)
				continue
			}
			if st, exists := reqStates[rid]; exists {
				if st.hasEntry || isZeroCostTerminal(st.status, st.cost) {
					staleRIDs = append(staleRIDs, rid)
				}
				continue
			}
			// rid is absent from both gw.wallet_entries and gw.requests.
			// Never touch an entry that still holds an active lease in Redis.
			hasLease, leaseErr := r.hasActiveLease(ctx, consumerID, rid)
			if leaseErr != nil {
				return 0, 0, 0, leaseErr
			}
			if hasLease {
				continue
			}
			orphanKey := consumerID + ":" + rid
			observedOrphans[orphanKey] = struct{}{}
			if r.orphanReadyForCleanup(orphanKey, now) {
				staleRIDs = append(staleRIDs, rid)
			}
		}
	}

	if (len(staleRIDs) > 0 || needsBalanceRefresh) && r.admitter != nil {
		settleBal, settleVer := int64(0), int64(0)
		if hasPGWallet && pgVersion > 0 {
			settleBal, settleVer = pgBalance, pgVersion
		}
		if err := r.admitter.Settle(ctx, consumerID, staleRIDs, settleBal, settleVer); err != nil {
			return 0, 0, 0, err
		}
		cleaned = int64(len(staleRIDs))
		if needsBalanceRefresh {
			refreshed = 1
		}
		// Remove cleaned orphans from tracking map.
		if len(staleRIDs) > 0 {
			r.mu.Lock()
			for _, rid := range staleRIDs {
				delete(r.orphanSeen, consumerID+":"+rid)
				delete(observedOrphans, consumerID+":"+rid)
			}
			r.mu.Unlock()
		}
	}

	remaining = max(int64(len(pendingRIDs))-cleaned, 0)
	return cleaned, remaining, refreshed, nil
}

func (r *Reconciler) lookupPendingStates(ctx context.Context, rids []string) (map[string]requestState, map[string]bool, error) {
	states := make(map[string]requestState, len(rids))
	entries := make(map[string]bool)

	arr := pg.NewTextArray(rids)
	rows, err := r.db.WithContext(ctx).Raw(selectRequestStatesSQL, arr).Rows()
	if err != nil {
		return nil, nil, err
	}
	for rows.Next() {
		var id string
		var status call.RequestStatus
		var cost sql.NullInt64
		var hasEntry bool
		if err := rows.Scan(&id, &status, &cost, &hasEntry); err != nil {
			_ = rows.Close()
			return nil, nil, err
		}
		var costPtr *int64
		if cost.Valid {
			v := cost.Int64
			costPtr = &v
		}
		states[id] = requestState{status: status, cost: costPtr, hasEntry: hasEntry}
		if hasEntry {
			entries[id] = true
		}
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return nil, nil, err
	}
	if err := rows.Close(); err != nil {
		return nil, nil, err
	}

	// Also check gw.wallet_entries directly for request_ids that were settled
	// without a matching row in gw.requests (e.g. direct/synthetic settlement events).
	var entryRIDs []string
	if err := r.db.WithContext(ctx).Raw(selectEntryRequestIDsSQL, arr).Scan(&entryRIDs).Error; err != nil {
		return nil, nil, err
	}
	for _, rid := range entryRIDs {
		entries[rid] = true
	}
	return states, entries, nil
}

func (r *Reconciler) hasActiveLease(ctx context.Context, consumerID, rid string) (bool, error) {
	score, err := r.rdb.ZScore(ctx, admission.ConsumerLeaseKey(consumerID), rid).Result()
	if errors.Is(err, redis.Nil) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	t, err := r.rdb.Time(ctx).Result()
	if err != nil {
		return false, err
	}
	return int64(score) > t.UnixMilli(), nil
}

func (r *Reconciler) orphanReadyForCleanup(orphanKey string, now time.Time) bool {
	if r.orphanGrace <= 0 {
		return true
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	firstSeen, ok := r.orphanSeen[orphanKey]
	if !ok {
		r.orphanSeen[orphanKey] = now
		return false
	}
	return now.Sub(firstSeen) >= r.orphanGrace
}

func isZeroCostTerminal(status call.RequestStatus, cost *int64) bool {
	if status == call.RequestAdmitting || status == call.RequestRunning {
		return false
	}
	return cost == nil || *cost == 0
}

func consumerIDFromWalletKey(key string) (string, bool) {
	rest, ok := strings.CutPrefix(key, "wal:{")
	if !ok {
		return "", false
	}
	cid, ok := strings.CutSuffix(rest, "}")
	if !ok || cid == "" {
		return "", false
	}
	return cid, true
}
