package reconcile

const balanceDiscrepanciesSQL = `
SELECT w.consumer_id,
       w.balance AS wallet_balance,
       COALESCE(e.entries_sum, 0)::bigint AS entries_sum,
       (w.balance - COALESCE(e.entries_sum, 0))::bigint AS diff
FROM capgate.wallets w
LEFT JOIN (
    SELECT consumer_id, SUM(amount)::bigint AS entries_sum
    FROM capgate.wallet_entries
    GROUP BY consumer_id
) e ON e.consumer_id = w.consumer_id
WHERE w.balance <> COALESCE(e.entries_sum, 0)
ORDER BY w.consumer_id
`

const unsettledTerminalRequestsSQL = `
SELECT count(*)
FROM capgate.requests r
LEFT JOIN capgate.wallet_entries e ON e.request_id = r.id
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

const dlqCountsSQL = `
SELECT count(*) AS total,
       count(*) FILTER (WHERE replayed_at IS NULL) AS unreplayed
FROM capgate.dlq_messages
`

const selectWalletSnapshotSQL = `
SELECT balance, version
FROM capgate.wallets
WHERE consumer_id = ?
`

const selectRequestStatesSQL = `
SELECT r.id,
       r.status,
       r.cost,
       (e.id IS NOT NULL) AS has_entry
FROM capgate.requests r
LEFT JOIN capgate.wallet_entries e ON e.request_id = r.id
WHERE r.id = ANY(?::text[])
`

const selectEntryRequestIDsSQL = `
SELECT request_id
FROM capgate.wallet_entries
WHERE request_id = ANY(?::text[])
`
