package admin

import (
	"context"
	"net/http"
	"time"

	"github.com/tsukisic/capgate/internal/pg"
	"github.com/tsukisic/capgate/internal/requestid"
	"gorm.io/gorm"
)

const walletMismatchesSQL = `
SELECT COALESCE(w.consumer_id, e.consumer_id) AS consumer_id,
       COALESCE(w.balance, 0)::bigint AS wallet_balance,
       COALESCE(e.entries_sum, 0)::bigint AS entries_sum,
       (COALESCE(w.balance, 0) - COALESCE(e.entries_sum, 0))::bigint AS diff
FROM capgate.wallets w
FULL OUTER JOIN (
    SELECT consumer_id, SUM(amount)::bigint AS entries_sum
    FROM capgate.wallet_entries
    GROUP BY consumer_id
) e ON e.consumer_id = w.consumer_id
WHERE w.consumer_id IS NULL OR w.balance <> COALESCE(e.entries_sum, 0)
ORDER BY consumer_id
`

const unsettledTerminalRequestsSQL = `
SELECT count(*)
FROM capgate.requests r
LEFT JOIN capgate.wallet_entries e
  ON e.request_id = r.id
 AND e.consumer_id = r.consumer_id
 AND e.kind = 'charge'
 AND e.amount = -r.cost
WHERE r.status NOT IN ('admitting', 'running')
  AND r.cost IS NOT NULL
  AND r.cost > 0
  AND e.id IS NULL
`

const outboxBacklogSQL = `
SELECT count(*)
FROM capgate.outbox
WHERE published_at IS NULL
`

// WalletMismatch reports a consumer whose capgate.wallets balance differs from
// the sum of its capgate.wallet_entries rows (or whose wallet row is missing).
type WalletMismatch struct {
	ConsumerID    string `json:"consumer_id"`
	WalletBalance int64  `json:"wallet_balance"`
	EntriesSum    int64  `json:"entries_sum"`
	Diff          int64  `json:"diff"`
}

// ReconcileReport captures the read-only PostgreSQL accounting invariant check.
type ReconcileReport struct {
	CheckedAt                 time.Time        `json:"checked_at"`
	WalletMismatches          []WalletMismatch `json:"wallet_mismatches"`
	UnsettledTerminalRequests int64            `json:"unsettled_terminal_requests"`
	OutboxBacklog             int64            `json:"outbox_backlog"`
	Clean                     bool             `json:"clean"`
}

// Reconcile checks the three PostgreSQL billing invariants within a single
// REPEATABLE READ READ ONLY snapshot transaction.
func Reconcile(ctx context.Context, db *gorm.DB) (ReconcileReport, error) {
	report := ReconcileReport{
		CheckedAt:        time.Now().UTC(),
		WalletMismatches: make([]WalletMismatch, 0),
	}
	err := pg.ReadOnlySnapshotTx(ctx, db, func(tx *gorm.DB) error {
		rows, err := tx.Raw(walletMismatchesSQL).Rows()
		if err != nil {
			return err
		}
		for rows.Next() {
			var m WalletMismatch
			if err := rows.Scan(&m.ConsumerID, &m.WalletBalance, &m.EntriesSum, &m.Diff); err != nil {
				_ = rows.Close()
				return err
			}
			report.WalletMismatches = append(report.WalletMismatches, m)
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
		return nil
	})
	if err != nil {
		return ReconcileReport{}, err
	}
	report.Clean = len(report.WalletMismatches) == 0 &&
		report.UnsettledTerminalRequests == 0 &&
		report.OutboxBacklog == 0
	return report, nil
}

// GetReconcile executes the read-only PostgreSQL invariant check.
func (h *Handler) GetReconcile(w http.ResponseWriter, r *http.Request) {
	if !parseQuery(w, r, nil) {
		return
	}
	if h.db == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "reconcile is unavailable"})
		return
	}
	report, err := Reconcile(r.Context(), h.db)
	if err != nil {
		h.log.Error("admin reconcile failed", "error", err, "request_id", requestid.FromContext(r.Context()))
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "reconcile failed"})
		return
	}
	writeJSON(w, http.StatusOK, report)
}
