package ledger

const rejectAdmittingSQL = `
UPDATE capgate.requests
SET status = ?,
    reject_reason = ?,
    cost = 0,
    finished_at = now(),
    duration_ms = GREATEST(0, ROUND(EXTRACT(EPOCH FROM (now() - started_at)) * 1000))::int
WHERE id = ? AND status = ?
RETURNING consumer_id, reserved_amount, capability, kind, finished_at
`

const abortBeforeDispatchSQL = `
UPDATE capgate.requests
SET status = ?,
    reject_reason = ?,
    cost = 0,
    finished_at = now(),
    duration_ms = GREATEST(0, ROUND(EXTRACT(EPOCH FROM (now() - started_at)) * 1000))::int
WHERE id = ? AND status IN (?, ?)
RETURNING consumer_id, reserved_amount, capability, kind, finished_at
`

const promoteToRunningSQL = `
UPDATE capgate.requests
SET status = ?
WHERE id = ? AND status = ?
RETURNING id
`

const finishRunningSQL = `
UPDATE capgate.requests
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
FROM capgate.requests
WHERE status = ? AND started_at < ?
ORDER BY started_at, id
LIMIT ?
`

const sweepAdmittingOneSQL = `
UPDATE capgate.requests
SET status = ?,
    cost = 0,
    finished_at = now(),
    duration_ms = GREATEST(0, ROUND(EXTRACT(EPOCH FROM (now() - started_at)) * 1000))::int
WHERE id = ? AND status = ?
RETURNING consumer_id, reserved_amount, capability, kind, finished_at
`

const sweepRunningOneSQL = `
UPDATE capgate.requests
SET status = ?,
    cost = CASE
        WHEN kind = 'tool' THEN (CASE WHEN reserved_amount > 0 THEN 0 ELSE NULL END)
        WHEN reserved_amount > 0 THEN reserved_amount
        ELSE NULL
    END,
    finished_at = now(),
    duration_ms = GREATEST(0, ROUND(EXTRACT(EPOCH FROM (now() - started_at)) * 1000))::int
WHERE id = ? AND status = ?
RETURNING consumer_id, reserved_amount, capability, kind, finished_at
`
