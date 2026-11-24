package outbox

const insertOutboxSQL = `
INSERT INTO gw.outbox (topic, key, payload)
VALUES (?, ?, ?::jsonb)
`

const selectUnpublishedOutboxSQL = `
SELECT id, topic, key, payload
FROM gw.outbox
WHERE published_at IS NULL
ORDER BY id
LIMIT ?
FOR UPDATE SKIP LOCKED
`

const markOutboxPublishedSQL = `
UPDATE gw.outbox
SET published_at = now()
WHERE id = ANY(?::bigint[])
`

const cleanupPublishedOutboxSQL = `
DELETE FROM gw.outbox
WHERE published_at IS NOT NULL
  AND published_at < ?
`
