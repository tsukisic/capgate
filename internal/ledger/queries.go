package ledger

const rejectAdmittingSQL = `
UPDATE gw.requests
SET status = ?,
    reject_reason = ?,
    cost = 0,
    finished_at = now(),
    duration_ms = GREATEST(0, ROUND(EXTRACT(EPOCH FROM (now() - started_at)) * 1000))::int
WHERE id = ? AND status = ?
RETURNING id
`

const promoteToRunningSQL = `
UPDATE gw.requests
SET status = ?
WHERE id = ? AND status = ?
RETURNING id
`

const finishRunningSQL = `
UPDATE gw.requests
SET status = ?,
    input_tokens = ?,
    output_tokens = ?,
    cached_tokens = ?,
    reasoning_tokens = ?,
    usage_status = ?,
    cost = ?,
    first_output_ms = ?,
    duration_ms = ?,
    finished_at = ?
WHERE id = ? AND status = ?
RETURNING consumer_id, reserved_amount, capability, kind
`

const sweepCandidatesSQL = `
SELECT id
FROM gw.requests
WHERE status = ? AND started_at < ?
ORDER BY started_at, id
LIMIT ?
`

const sweepAdmittingOneSQL = `
UPDATE gw.requests
SET status = ?,
    cost = 0,
    finished_at = now(),
    duration_ms = GREATEST(0, ROUND(EXTRACT(EPOCH FROM (now() - started_at)) * 1000))::int
WHERE id = ? AND status = ?
RETURNING consumer_id, reserved_amount
`

const sweepRunningOneSQL = `
UPDATE gw.requests
SET status = ?,
    cost = CASE WHEN reserved_amount > 0 THEN reserved_amount ELSE NULL END,
    finished_at = now(),
    duration_ms = GREATEST(0, ROUND(EXTRACT(EPOCH FROM (now() - started_at)) * 1000))::int
WHERE id = ? AND status = ?
RETURNING consumer_id, reserved_amount, capability, kind, finished_at
`

const (
	tryAdvisoryLockSQL = `SELECT pg_try_advisory_lock($1)`
	advisoryUnlockSQL  = `SELECT pg_advisory_unlock($1)`
)
