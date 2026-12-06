package rollup

const insertProcessedEventsSQL = `
INSERT INTO capgate.processed_events (consumer_group, event_id)
SELECT ?, event_id
FROM unnest(?::text[]) AS t(event_id)
ON CONFLICT (consumer_group, event_id) DO NOTHING
RETURNING event_id
`

const upsertUsageDailySQL = `
INSERT INTO capgate.usage_daily (consumer_id, day, capability, calls, input_tokens, output_tokens, cost)
VALUES (?, ?::date, ?, ?, ?, ?, ?)
ON CONFLICT (consumer_id, day, capability) DO UPDATE
SET calls = capgate.usage_daily.calls + EXCLUDED.calls,
    input_tokens = capgate.usage_daily.input_tokens + EXCLUDED.input_tokens,
    output_tokens = capgate.usage_daily.output_tokens + EXCLUDED.output_tokens,
    cost = capgate.usage_daily.cost + EXCLUDED.cost
`
