package pg_test

import (
	"testing"

	"github.com/tsukisic/capgate/internal/pg/pgtest"
)

func TestUpgradeAuthPlansGrants(t *testing.T) {
	db, migration := pgtest.Start(t)
	ctx := t.Context()
	upTo, err := migration.UpTo(ctx, 3)
	if err != nil || len(upTo) != 3 {
		t.Fatalf("migrate v1.0: %v, %v", upTo, err)
	}
	exec := func(query string) {
		t.Helper()
		if err := db.Exec(query).Error; err != nil {
			t.Fatal(err)
		}
	}
	exec(`INSERT INTO gw.requests (id, project_id, consumer_id, caller_id, kind, capability, status, started_at)
	      VALUES ('old', 'default', 'me', 'me', 'chat', 'chat-default', 'ok', now())`)
	exec(`INSERT INTO gw.projects (id, name) VALUES ('legacy-project', 'Legacy')`)
	exec(`INSERT INTO gw.consumers (id, project_id, kind, name, plan_id, version)
	      VALUES ('existing', 'legacy-project', 'client', 'Existing', 'unused-v1.0-plan', 7)`)
	applied, err := migration.UpTo(ctx, 4)
	if err != nil || len(applied) != 1 {
		t.Fatalf("migrate auth: %v, %v", applied, err)
	}

	var count int
	err = db.Raw(`
		SELECT count(*) FROM gw.consumers c JOIN gw.plans p ON p.id = c.plan_id AND p.project_id = c.project_id
		WHERE (c.id = 'me' AND jsonb_exists(p.capabilities, 'chat-default') AND jsonb_exists(p.capabilities, 'save_knowledge'))
		   OR (c.id = 'svc:kb' AND jsonb_exists(p.capabilities, 'embed-default'))
		   OR (c.id = 'existing' AND c.version = 7 AND p.capabilities = '{}'::jsonb)
	`).Row().Scan(&count)
	if err != nil || count != 3 {
		t.Fatalf("backfill: count=%d, %v", count, err)
	}
	err = db.Raw(`SELECT count(*) FROM gw.requests WHERE id = 'old' AND consumer_id = 'me'
		AND status = 'ok' AND cached_tokens IS NULL AND reasoning_tokens IS NULL AND tool_call_id IS NULL`).Row().Scan(&count)
	if err != nil || count != 1 {
		t.Fatalf("old request: count=%d, %v", count, err)
	}
	for _, statement := range []string{
		`UPDATE gw.consumers SET plan_id = NULL WHERE id = 'me'`,
		`UPDATE gw.consumers SET plan_id = 'missing' WHERE id = 'me'`,
		`INSERT INTO gw.kb_grants (project_id, consumer_id, mode) VALUES ('default', 'me', 'read')`,
		`INSERT INTO gw.kb_grants (project_id, consumer_id, mode, tag) VALUES ('default', 'me', 'write', 'ops')`,
		`INSERT INTO gw.kb_grants (project_id, consumer_id, mode, prefix) VALUES ('default', 'me', 'manage', 'notes/')`,
	} {
		if db.Exec(statement).Error == nil {
			t.Errorf("expected constraint error for %s", statement)
		}
	}
}

func TestUpgradeWallets(t *testing.T) {
	db, migration := pgtest.Start(t)
	ctx := t.Context()
	upTo, err := migration.UpTo(ctx, 4)
	if err != nil || len(upTo) != 4 {
		t.Fatalf("migrate v1.1: %v, %v", upTo, err)
	}
	exec := func(query string) {
		t.Helper()
		if err := db.Exec(query).Error; err != nil {
			t.Fatal(err)
		}
	}
	exec(`INSERT INTO gw.projects (id, name) VALUES ('acme', 'Acme')`)
	exec(`INSERT INTO gw.plans (id, project_id, name, capabilities, max_concurrency)
	      VALUES ('plan-acme', 'acme', 'Acme Plan', '{}'::jsonb, 2)`)
	exec(`INSERT INTO gw.consumers (id, project_id, kind, name, plan_id)
	      VALUES ('legacy-user', 'acme', 'end_user', 'Legacy User', 'plan-acme')`)

	applied, err := migration.UpTo(ctx, 5)
	if err != nil || len(applied) != 1 {
		t.Fatalf("migrate wallets: %v, %v", applied, err)
	}

	var count int
	err = db.Raw(`
		SELECT count(*) FROM gw.wallets
		WHERE consumer_id IN ('me', 'svc:kb', 'legacy-user')
		  AND balance = 0 AND version = 0
	`).Row().Scan(&count)
	if err != nil || count != 3 {
		t.Fatalf("backfilled wallets: count=%d, %v", count, err)
	}

	// Multiple NULL idempotency keys (charges) and multiple NULL request IDs (topups) must coexist.
	exec(`INSERT INTO gw.wallet_entries (consumer_id, kind, amount, request_id) VALUES ('legacy-user', 'charge', -10, 'req-1')`)
	exec(`INSERT INTO gw.wallet_entries (consumer_id, kind, amount, request_id) VALUES ('legacy-user', 'charge', -20, 'req-2')`)
	exec(`INSERT INTO gw.wallet_entries (consumer_id, kind, amount, idempotency_key) VALUES ('legacy-user', 'topup', 100, 'k-1')`)
	exec(`INSERT INTO gw.wallet_entries (consumer_id, kind, amount, idempotency_key) VALUES ('legacy-user', 'topup', 200, 'k-2')`)

	for _, statement := range []string{
		`INSERT INTO gw.wallets (consumer_id, balance) VALUES ('missing-consumer', 0)`,
		`INSERT INTO gw.wallet_entries (consumer_id, kind, amount) VALUES ('legacy-user', 'refund', 10)`,
		`INSERT INTO gw.wallet_entries (consumer_id, kind, amount, request_id) VALUES ('legacy-user', 'charge', -10, 'req-1')`,
		`INSERT INTO gw.wallet_entries (consumer_id, kind, amount, idempotency_key) VALUES ('legacy-user', 'topup', 100, 'k-1')`,
	} {
		if db.Exec(statement).Error == nil {
			t.Errorf("expected constraint error for %s", statement)
		}
	}

	var idxCount int
	err = db.Raw(`
		SELECT count(*) FROM pg_indexes
		WHERE schemaname = 'gw' AND tablename = 'requests'
		  AND indexdef LIKE '%admitting%' AND indexdef LIKE '%running%'
	`).Row().Scan(&idxCount)
	if err != nil || idxCount != 1 {
		t.Fatalf("expected two-phase sweep partial index, count=%d, %v", idxCount, err)
	}
}

func TestUpgradeOutboxRollup(t *testing.T) {
	db, migration := pgtest.Start(t)
	ctx := t.Context()
	upTo, err := migration.UpTo(ctx, 5)
	if err != nil || len(upTo) != 5 {
		t.Fatalf("migrate 1.2a: %v, %v", upTo, err)
	}
	exec := func(query string) {
		t.Helper()
		if err := db.Exec(query).Error; err != nil {
			t.Fatal(err)
		}
	}
	exec(`INSERT INTO gw.projects (id, name) VALUES ('beta', 'Beta')`)
	exec(`INSERT INTO gw.plans (id, project_id, name, capabilities, max_concurrency)
	      VALUES ('plan-beta', 'beta', 'Beta Plan', '{}'::jsonb, 4)`)
	exec(`INSERT INTO gw.consumers (id, project_id, kind, name, plan_id)
	      VALUES ('bob', 'beta', 'end_user', 'Bob', 'plan-beta')`)
	exec(`INSERT INTO gw.wallets (consumer_id, balance) VALUES ('bob', 1000)`)

	applied, err := migration.UpTo(ctx, 6)
	if err != nil || len(applied) != 1 {
		t.Fatalf("migrate outbox rollup: %v, %v", applied, err)
	}

	// Verify outbox partial index and inserts.
	var idxCount int
	err = db.Raw(`
		SELECT count(*) FROM pg_indexes
		WHERE schemaname = 'gw' AND tablename = 'outbox'
		  AND indexname = 'gw_outbox_unpublished_idx'
		  AND indexdef LIKE '%published_at IS NULL%'
	`).Row().Scan(&idxCount)
	if err != nil || idxCount != 1 {
		t.Fatalf("expected gw_outbox_unpublished_idx, count=%d, %v", idxCount, err)
	}
	exec(`INSERT INTO gw.outbox (topic, key, payload) VALUES ('usage.v1', 'bob', '{"event_id":"e1"}'::jsonb)`)

	// Verify usage_daily, processed_events, and dlq_messages constraints.
	exec(`INSERT INTO gw.usage_daily (consumer_id, day, capability, calls, input_tokens, output_tokens, cost)
	      VALUES ('bob', '2026-11-25', 'chat-default', 1, 10, 5, 100)`)
	exec(`INSERT INTO gw.processed_events (consumer_group, event_id) VALUES ('capgate-rollup', 'e1')`)
	exec(`INSERT INTO gw.dlq_messages (dlq_topic, source_topic, source_partition, source_offset, consumer_group, message_key, payload, reason)
	      VALUES ('usage.v1.dlq', 'usage.v1', 0, 42, 'capgate-settler', 'bob', '{"bad":true}', 'missing_wallet')`)

	for _, statement := range []string{
		`INSERT INTO gw.usage_daily (consumer_id, day, capability) VALUES ('bob', '2026-11-25', 'chat-default')`,
		`INSERT INTO gw.processed_events (consumer_group, event_id) VALUES ('capgate-rollup', 'e1')`,
		`INSERT INTO gw.dlq_messages (dlq_topic, source_topic, source_partition, source_offset, consumer_group, message_key, payload, reason)
		 VALUES ('usage.v1.dlq', 'usage.v1', 0, 42, 'capgate-settler', 'bob', '{"bad":true}', 'duplicate')`,
	} {
		if db.Exec(statement).Error == nil {
			t.Errorf("expected unique constraint error for %s", statement)
		}
	}

	// Verify entitlement_epoch columns defaulted to 0 and sequence starts at 1.
	var consumerEpoch, planEpoch, seqVal int64
	if err := db.Raw(`SELECT entitlement_epoch FROM gw.consumers WHERE id = 'bob'`).Row().Scan(&consumerEpoch); err != nil || consumerEpoch != 0 {
		t.Fatalf("consumer entitlement_epoch=%d, err=%v", consumerEpoch, err)
	}
	if err := db.Raw(`SELECT entitlement_epoch FROM gw.plans WHERE id = 'plan-beta'`).Row().Scan(&planEpoch); err != nil || planEpoch != 0 {
		t.Fatalf("plan entitlement_epoch=%d, err=%v", planEpoch, err)
	}
	if err := db.Raw(`SELECT nextval('gw.entitlement_epoch_seq')`).Row().Scan(&seqVal); err != nil || seqVal != 1 {
		t.Fatalf("entitlement_epoch_seq first val=%d, err=%v", seqVal, err)
	}
}

func TestUpgradeRequestObservations(t *testing.T) {
	db, migration := pgtest.Start(t)
	ctx := t.Context()
	if _, err := migration.UpTo(ctx, 7); err != nil {
		t.Fatalf("migrate observation: %v", err)
	}
	exec := func(query string) {
		t.Helper()
		if err := db.Exec(query).Error; err != nil {
			t.Fatal(err)
		}
	}
	exec(`INSERT INTO gw.requests (id, project_id, consumer_id, caller_id, kind, capability, status, started_at)
	      VALUES ('observed', 'default', 'me', 'me', 'chat', 'chat-default', 'ok', now())`)
	exec(`INSERT INTO gw.requests (id, project_id, consumer_id, caller_id, kind, capability, status, started_at)
	      VALUES ('second', 'default', 'me', 'me', 'tool', 'search_knowledge', 'ok', now())`)

	// The default plan gains get_job_status and keeps its other capabilities.
	var count int
	err := db.Raw(`SELECT count(*) FROM gw.plans
		WHERE id = 'default' AND project_id = 'default'
		  AND jsonb_exists(capabilities, 'get_job_status')
		  AND jsonb_exists(capabilities, 'save_knowledge')`).Row().Scan(&count)
	if err != nil || count != 1 {
		t.Fatalf("default plan capability: count=%d, %v", count, err)
	}
	err = db.Raw(`SELECT count(*) FROM gw.plans WHERE id = 'svc:kb' AND NOT jsonb_exists(capabilities, 'get_job_status')`).Row().Scan(&count)
	if err != nil || count != 1 {
		t.Fatalf("service plan must not gain the tool: count=%d, %v", count, err)
	}

	// One observation per request: the second write keeps the first payload.
	exec(`INSERT INTO gw.request_observations (request_id, kind, payload)
	      VALUES ('observed', 'llm_turn', '{"upstream":"up","model":"m","citations":[{"uri":"kb://a.md"}]}'::jsonb)
	      ON CONFLICT (request_id) DO NOTHING`)
	exec(`INSERT INTO gw.request_observations (request_id, kind, payload)
	      VALUES ('observed', 'kb_search', '{"query_hash":"x"}'::jsonb)
	      ON CONFLICT (request_id) DO NOTHING`)
	var kind, upstream string
	err = db.Raw(`SELECT kind, payload->>'upstream' FROM gw.request_observations
		WHERE request_id = 'observed'`).Row().Scan(&kind, &upstream)
	if err != nil || kind != "llm_turn" || upstream != "up" {
		t.Fatalf("observation row: kind=%q upstream=%q err=%v", kind, upstream, err)
	}
	for _, statement := range []string{
		`INSERT INTO gw.request_observations (request_id, kind, payload) VALUES ('missing', 'llm_turn', '{}')`,
		`INSERT INTO gw.request_observations (request_id, payload) VALUES ('second', '{}')`,
		`INSERT INTO gw.request_observations (request_id, kind) VALUES ('second', 'kb_tool')`,
	} {
		if db.Exec(statement).Error == nil {
			t.Errorf("expected constraint error for %s", statement)
		}
	}
}

func TestUpgradeRenameSchemaCapgate(t *testing.T) {
	db, migration := pgtest.Start(t)
	ctx := t.Context()
	if _, err := migration.UpTo(ctx, 7); err != nil {
		t.Fatalf("migrate to v7: %v", err)
	}
	if err := db.Exec(`INSERT INTO gw.requests (id, project_id, consumer_id, caller_id, kind, capability, status, started_at)
	      VALUES ('pre-rename', 'default', 'me', 'me', 'chat', 'chat-default', 'ok', now())`).Error; err != nil {
		t.Fatal(err)
	}
	applied, err := migration.UpTo(ctx, 8)
	if err != nil || len(applied) != 1 {
		t.Fatalf("migrate rename schema: %v, %v", applied, err)
	}
	var count int
	if err := db.Raw(`SELECT count(*) FROM capgate.requests WHERE id = 'pre-rename'`).Row().Scan(&count); err != nil || count != 1 {
		t.Fatalf("renamed schema row count=%d, err=%v", count, err)
	}
	var idxCount int
	if err := db.Raw(`SELECT count(*) FROM pg_indexes WHERE schemaname = 'capgate' AND tablename = 'outbox' AND indexname = 'gw_outbox_unpublished_idx'`).Row().Scan(&idxCount); err != nil || idxCount != 1 {
		t.Fatalf("renamed schema outbox index count=%d, err=%v", idxCount, err)
	}
	var seqVal int64
	if err := db.Raw(`SELECT nextval('capgate.entitlement_epoch_seq')`).Row().Scan(&seqVal); err != nil || seqVal != 1 {
		t.Fatalf("renamed schema sequence val=%d, err=%v", seqVal, err)
	}
}

func TestUpgradeDropDLQMessages(t *testing.T) {
	t.Run("upgrade 00008 to 00009 drops dlq_messages and preserves accounting tables", func(t *testing.T) {
		db, migration := pgtest.Start(t)
		ctx := t.Context()
		if _, err := migration.UpTo(ctx, 8); err != nil {
			t.Fatalf("migrate to v8: %v", err)
		}
		if err := db.Exec(`
			INSERT INTO capgate.dlq_messages (dlq_topic, source_topic, source_partition, source_offset, consumer_group, message_key, payload, reason)
			VALUES ('usage.v1.dlq', 'usage.v1', 0, 1, 'capgate-settler', 'me', '{"bad":true}', 'legacy')
		`).Error; err != nil {
			t.Fatalf("seed dlq row at v8: %v", err)
		}
		if err := db.Exec(`INSERT INTO capgate.outbox (topic, key, payload) VALUES ('usage.v1', 'me', '{"event_id":"e-v8"}'::jsonb)`).Error; err != nil {
			t.Fatalf("seed outbox row at v8: %v", err)
		}

		applied, err := migration.UpTo(ctx, 9)
		if err != nil || len(applied) != 1 {
			t.Fatalf("migrate drop dlq_messages: %v, %v", applied, err)
		}

		var dlqRegClass *string
		if err := db.Raw(`SELECT to_regclass('capgate.dlq_messages')`).Row().Scan(&dlqRegClass); err != nil || dlqRegClass != nil {
			t.Fatalf("expected capgate.dlq_messages dropped, got %v err=%v", dlqRegClass, err)
		}
		var outboxCount int64
		if err := db.Raw(`SELECT count(*) FROM capgate.outbox`).Row().Scan(&outboxCount); err != nil || outboxCount != 1 {
			t.Fatalf("expected outbox preserved after v9, count=%d err=%v", outboxCount, err)
		}
	})

	t.Run("fresh install has no dlq_messages table", func(t *testing.T) {
		db := pgtest.Open(t)
		var dlqRegClass *string
		if err := db.Raw(`SELECT to_regclass('capgate.dlq_messages')`).Row().Scan(&dlqRegClass); err != nil || dlqRegClass != nil {
			t.Fatalf("expected fresh install without capgate.dlq_messages, got %v err=%v", dlqRegClass, err)
		}
		for _, table := range []string{"capgate.wallets", "capgate.wallet_entries", "capgate.outbox", "capgate.usage_daily", "capgate.processed_events"} {
			var reg *string
			if err := db.Raw(`SELECT to_regclass(?)`, table).Row().Scan(&reg); err != nil || reg == nil {
				t.Fatalf("expected %s to exist on fresh install, got %v err=%v", table, reg, err)
			}
		}
	})
}

func TestUpgradeUsageDailyAIMetrics(t *testing.T) {
	db, migration := pgtest.Start(t)
	ctx := t.Context()
	if _, err := migration.UpTo(ctx, 9); err != nil {
		t.Fatalf("migrate to v9: %v", err)
	}
	if err := db.Exec(`
		INSERT INTO capgate.usage_daily (consumer_id, day, capability, calls, input_tokens, output_tokens, cost)
		VALUES ('me', '2026-12-01', 'chat-default', 3, 120, 45, 900)
	`).Error; err != nil {
		t.Fatalf("seed usage_daily at v9: %v", err)
	}
	if err := db.Exec(`
		INSERT INTO capgate.processed_events (consumer_group, event_id)
		VALUES ('capgate-rollup', 'ev-pre-00010')
	`).Error; err != nil {
		t.Fatalf("seed processed_events at v9: %v", err)
	}

	applied, err := migration.UpTo(ctx, 10)
	if err != nil || len(applied) != 1 {
		t.Fatalf("migrate usage_daily ai metrics: %v, %v", applied, err)
	}

	var (
		calls, inputTokens, outputTokens, cost       int64
		cachedTokens, reasoningTokens, reroutedCalls int64
		firstOutputMsSum, firstOutputSamples         int64
	)
	if err := db.Raw(`
		SELECT calls, input_tokens, output_tokens, cost,
		       cached_tokens, reasoning_tokens, rerouted_calls,
		       first_output_ms_sum, first_output_samples
		FROM capgate.usage_daily
		WHERE consumer_id = 'me' AND day = '2026-12-01' AND capability = 'chat-default'
	`).Row().Scan(
		&calls, &inputTokens, &outputTokens, &cost,
		&cachedTokens, &reasoningTokens, &reroutedCalls,
		&firstOutputMsSum, &firstOutputSamples,
	); err != nil {
		t.Fatalf("scan pre-existing usage_daily row after v10: %v", err)
	}
	if calls != 3 || inputTokens != 120 || outputTokens != 45 || cost != 900 ||
		cachedTokens != 0 || reasoningTokens != 0 || reroutedCalls != 0 ||
		firstOutputMsSum != 0 || firstOutputSamples != 0 {
		t.Fatalf("unexpected pre-existing row after v10: calls=%d in=%d out=%d cost=%d cached=%d reasoning=%d rerouted=%d ms_sum=%d samples=%d",
			calls, inputTokens, outputTokens, cost, cachedTokens, reasoningTokens, reroutedCalls, firstOutputMsSum, firstOutputSamples)
	}

	// Deduplication row in processed_events must remain intact and still enforce uniqueness.
	var dedupCount int64
	if err := db.Raw(`SELECT count(*) FROM capgate.processed_events WHERE consumer_group = 'capgate-rollup' AND event_id = 'ev-pre-00010'`).Row().Scan(&dedupCount); err != nil || dedupCount != 1 {
		t.Fatalf("processed_events preserved count=%d err=%v", dedupCount, err)
	}
	if db.Exec(`INSERT INTO capgate.processed_events (consumer_group, event_id) VALUES ('capgate-rollup', 'ev-pre-00010')`).Error == nil {
		t.Fatal("expected duplicate processed_events primary key violation after v10")
	}

	// New columns must enforce NOT NULL and accept positive BIGINT values.
	if err := db.Exec(`
		INSERT INTO capgate.usage_daily (
			consumer_id, day, capability, calls, input_tokens, output_tokens, cost,
			cached_tokens, reasoning_tokens, rerouted_calls, first_output_ms_sum, first_output_samples
		) VALUES ('me', '2026-12-02', 'chat-default', 2, 200, 80, 500, 90, 40, 1, 350, 2)
	`).Error; err != nil {
		t.Fatalf("insert new usage_daily row at v10: %v", err)
	}
	for _, stmt := range []string{
		`INSERT INTO capgate.usage_daily (consumer_id, day, capability, cached_tokens) VALUES ('me', '2026-12-03', 'c1', NULL)`,
		`INSERT INTO capgate.usage_daily (consumer_id, day, capability, reasoning_tokens) VALUES ('me', '2026-12-03', 'c2', NULL)`,
		`INSERT INTO capgate.usage_daily (consumer_id, day, capability, rerouted_calls) VALUES ('me', '2026-12-03', 'c3', NULL)`,
		`INSERT INTO capgate.usage_daily (consumer_id, day, capability, first_output_ms_sum) VALUES ('me', '2026-12-03', 'c4', NULL)`,
		`INSERT INTO capgate.usage_daily (consumer_id, day, capability, first_output_samples) VALUES ('me', '2026-12-03', 'c5', NULL)`,
	} {
		if db.Exec(stmt).Error == nil {
			t.Errorf("expected NOT NULL violation for %s", stmt)
		}
	}
}
