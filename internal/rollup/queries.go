package rollup

const insertProcessedEventsSQL = `
INSERT INTO capgate.processed_events (consumer_group, event_id)
SELECT ?, event_id
FROM unnest(?::text[]) AS t(event_id)
ON CONFLICT (consumer_group, event_id) DO NOTHING
RETURNING event_id
`

const selectUsageDailyOptionalForUpdateSQL = `
SELECT cached_tokens, reasoning_tokens, rerouted_calls,
       first_output_ms_sum, first_output_samples
FROM capgate.usage_daily
WHERE consumer_id = ? AND day = ?::date AND capability = ?
FOR UPDATE
`

const upsertUsageDailySQL = `
INSERT INTO capgate.usage_daily (
	consumer_id, day, capability,
	calls, input_tokens, output_tokens, cost,
	cached_tokens, reasoning_tokens, rerouted_calls,
	first_output_ms_sum, first_output_samples
)
VALUES (?, ?::date, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT (consumer_id, day, capability) DO UPDATE
SET calls = capgate.usage_daily.calls + EXCLUDED.calls,
    input_tokens = capgate.usage_daily.input_tokens + EXCLUDED.input_tokens,
    output_tokens = capgate.usage_daily.output_tokens + EXCLUDED.output_tokens,
    cost = capgate.usage_daily.cost + EXCLUDED.cost,
    cached_tokens = CASE
        WHEN capgate.usage_daily.cached_tokens <= 9223372036854775807 - EXCLUDED.cached_tokens
        THEN capgate.usage_daily.cached_tokens + EXCLUDED.cached_tokens
        ELSE capgate.usage_daily.cached_tokens
    END,
    reasoning_tokens = CASE
        WHEN capgate.usage_daily.reasoning_tokens <= 9223372036854775807 - EXCLUDED.reasoning_tokens
        THEN capgate.usage_daily.reasoning_tokens + EXCLUDED.reasoning_tokens
        ELSE capgate.usage_daily.reasoning_tokens
    END,
    rerouted_calls = CASE
        WHEN capgate.usage_daily.rerouted_calls <= 9223372036854775807 - EXCLUDED.rerouted_calls
        THEN capgate.usage_daily.rerouted_calls + EXCLUDED.rerouted_calls
        ELSE capgate.usage_daily.rerouted_calls
    END,
    first_output_ms_sum = CASE
        WHEN capgate.usage_daily.first_output_ms_sum <= 9223372036854775807 - EXCLUDED.first_output_ms_sum
         AND capgate.usage_daily.first_output_samples <= 9223372036854775807 - EXCLUDED.first_output_samples
        THEN capgate.usage_daily.first_output_ms_sum + EXCLUDED.first_output_ms_sum
        ELSE capgate.usage_daily.first_output_ms_sum
    END,
    first_output_samples = CASE
        WHEN capgate.usage_daily.first_output_ms_sum <= 9223372036854775807 - EXCLUDED.first_output_ms_sum
         AND capgate.usage_daily.first_output_samples <= 9223372036854775807 - EXCLUDED.first_output_samples
        THEN capgate.usage_daily.first_output_samples + EXCLUDED.first_output_samples
        ELSE capgate.usage_daily.first_output_samples
    END
`
