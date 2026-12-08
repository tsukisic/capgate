package rollup

const insertProcessedEventsSQL = `
INSERT INTO capgate.processed_events (consumer_group, event_id)
SELECT ?, event_id
FROM unnest(?::text[]) AS t(event_id)
ON CONFLICT (consumer_group, event_id) DO NOTHING
RETURNING event_id
`

const ensureUsageDailyRowSQL = `
INSERT INTO capgate.usage_daily (
	consumer_id, day, capability,
	calls, input_tokens, output_tokens, cost
)
VALUES (?, ?::date, ?, 0, 0, 0, 0)
ON CONFLICT (consumer_id, day, capability) DO NOTHING
`

const selectUsageDailyForUpdateSQL = `
SELECT calls, input_tokens, output_tokens, cost,
       cached_tokens, reasoning_tokens, rerouted_calls,
       first_output_ms_sum, first_output_samples
FROM capgate.usage_daily
WHERE consumer_id = ? AND day = ?::date AND capability = ?
FOR UPDATE
`

const updateUsageDailySQL = `
UPDATE capgate.usage_daily
SET calls = CASE
        WHEN calls <= 9223372036854775807 - ? THEN calls + ? ELSE calls
    END,
    input_tokens = CASE
        WHEN input_tokens <= 9223372036854775807 - ? THEN input_tokens + ? ELSE input_tokens
    END,
    output_tokens = CASE
        WHEN output_tokens <= 9223372036854775807 - ? THEN output_tokens + ? ELSE output_tokens
    END,
    cost = CASE
        WHEN cost <= 9223372036854775807 - ? THEN cost + ? ELSE cost
    END,
    cached_tokens = CASE
        WHEN cached_tokens <= 9223372036854775807 - ? THEN cached_tokens + ? ELSE cached_tokens
    END,
    reasoning_tokens = CASE
        WHEN reasoning_tokens <= 9223372036854775807 - ? THEN reasoning_tokens + ? ELSE reasoning_tokens
    END,
    rerouted_calls = CASE
        WHEN rerouted_calls <= 9223372036854775807 - ? THEN rerouted_calls + ? ELSE rerouted_calls
    END,
    first_output_ms_sum = CASE
        WHEN first_output_ms_sum <= 9223372036854775807 - ?
         AND first_output_samples <= 9223372036854775807 - ?
        THEN first_output_ms_sum + ?
        ELSE first_output_ms_sum
    END,
    first_output_samples = CASE
        WHEN first_output_ms_sum <= 9223372036854775807 - ?
         AND first_output_samples <= 9223372036854775807 - ?
        THEN first_output_samples + ?
        ELSE first_output_samples
    END
WHERE consumer_id = ? AND day = ?::date AND capability = ?
`
