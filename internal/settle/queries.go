package settle

const batchSettleCTESQL = `
WITH ins AS (
    INSERT INTO capgate.wallet_entries (consumer_id, kind, amount, request_id)
    SELECT consumer_id, 'charge', -cost, request_id
    FROM unnest(?::text[], ?::bigint[], ?::text[]) AS t(consumer_id, cost, request_id)
    ON CONFLICT (request_id) DO NOTHING
    RETURNING consumer_id, amount
),
agg AS (
    SELECT consumer_id, sum(amount) AS total
    FROM ins
    GROUP BY consumer_id
),
upd AS (
    UPDATE capgate.wallets w
    SET balance = w.balance + agg.total,
        version = w.version + 1,
        updated_at = now()
    FROM agg
    WHERE w.consumer_id = agg.consumer_id
    RETURNING w.consumer_id, w.balance, w.version
)
SELECT
    (SELECT count(*) FROM ins) AS inserted_entries,
    (SELECT count(*) FROM agg) AS expected_wallets,
    (SELECT count(*) FROM upd) AS updated_wallets,
    (SELECT coalesce(sum(amount), 0) FROM ins) AS expected_total,
    (SELECT coalesce(sum(a.total), 0) FROM agg a JOIN upd u ON u.consumer_id = a.consumer_id) AS applied_total
`

const selectExistingWalletsSQL = `
SELECT w.consumer_id
FROM capgate.wallets w
JOIN capgate.consumers c ON c.id = w.consumer_id
WHERE w.consumer_id = ANY(?::text[])
`

const selectWalletSnapshotsSQL = `
SELECT consumer_id, balance, version
FROM capgate.wallets
WHERE consumer_id = ANY(?::text[])
`

const insertDLQMessageSQL = `
INSERT INTO capgate.dlq_messages (
    dlq_topic, source_topic, source_partition, source_offset,
    consumer_group, message_key, payload, reason
)
VALUES (?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT (source_topic, source_partition, source_offset, consumer_group) DO NOTHING
`
