package reconcile

const (
	tryAdvisoryLockSQL = `SELECT pg_try_advisory_lock($1)`
	advisoryUnlockSQL  = `SELECT pg_advisory_unlock($1)`
)

const balanceDiscrepanciesSQL = `
SELECT w.consumer_id,
       w.balance AS wallet_balance,
       COALESCE(e.entries_sum, 0)::bigint AS entries_sum,
       (w.balance - COALESCE(e.entries_sum, 0))::bigint AS diff
FROM gw.wallets w
LEFT JOIN (
    SELECT consumer_id, SUM(amount)::bigint AS entries_sum
    FROM gw.wallet_entries
    GROUP BY consumer_id
) e ON e.consumer_id = w.consumer_id
WHERE w.balance <> COALESCE(e.entries_sum, 0)
ORDER BY w.consumer_id
`

const unsettledTerminalRequestsSQL = `
SELECT count(*)
FROM gw.requests r
LEFT JOIN gw.wallet_entries e ON e.request_id = r.id
WHERE r.status NOT IN ('admitting', 'running')
  AND r.cost IS NOT NULL
  AND r.cost > 0
  AND e.id IS NULL
`

const outboxBacklogSQL = `
SELECT count(*)
FROM gw.outbox
WHERE published_at IS NULL
`

const dlqCountsSQL = `
SELECT count(*) AS total,
       count(*) FILTER (WHERE replayed_at IS NULL) AS unreplayed
FROM gw.dlq_messages
`

const selectWalletSnapshotSQL = `
SELECT balance, version
FROM gw.wallets
WHERE consumer_id = ?
`

const selectRequestStatesSQL = `
SELECT r.id,
       r.status,
       r.cost,
       (e.id IS NOT NULL) AS has_entry
FROM gw.requests r
LEFT JOIN gw.wallet_entries e ON e.request_id = r.id
WHERE r.id = ANY(?::text[])
`

const selectEntryRequestIDsSQL = `
SELECT request_id
FROM gw.wallet_entries
WHERE request_id = ANY(?::text[])
`
