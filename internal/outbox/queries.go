package outbox

const insertOutboxSQL = `
INSERT INTO capgate.outbox (topic, key, payload)
VALUES (?, ?, ?::jsonb)
`

const selectUnpublishedOutboxSQL = `
SELECT id, topic, key, payload
FROM capgate.outbox
WHERE published_at IS NULL
ORDER BY id
LIMIT ?
FOR UPDATE SKIP LOCKED
`

const markOutboxPublishedSQL = `
UPDATE capgate.outbox
SET published_at = now()
WHERE id = ANY(?::bigint[])
`

const cleanupPublishedOutboxSQL = `
DELETE FROM capgate.outbox
WHERE published_at IS NOT NULL
  AND published_at < ?
`
