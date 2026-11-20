package ledger

// sweepSQL marks overdue running requests abandoned and records their elapsed time in milliseconds.
const sweepSQL = `
 UPDATE gw.requests SET
  status = ?, finished_at = now(),
  duration_ms = EXTRACT(EPOCH FROM (now()-started_at))*1000
 WHERE status = ? AND started_at < ?
`
