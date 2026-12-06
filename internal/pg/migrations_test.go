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
	exec(`INSERT INTO capgate.requests (id, project_id, consumer_id, caller_id, kind, capability, status, started_at)
	      VALUES ('old', 'default', 'me', 'me', 'chat', 'chat-default', 'ok', now())`)
	exec(`INSERT INTO capgate.projects (id, name) VALUES ('legacy-project', 'Legacy')`)
	exec(`INSERT INTO capgate.consumers (id, project_id, kind, name, plan_id, version)
	      VALUES ('existing', 'legacy-project', 'client', 'Existing', 'unused-v1.0-plan', 7)`)
	applied, err := migration.UpTo(ctx, 4)
	if err != nil || len(applied) != 1 {
		t.Fatalf("migrate auth: %v, %v", applied, err)
	}

	var count int
	err = db.Raw(`
		SELECT count(*) FROM capgate.consumers c JOIN capgate.plans p ON p.id = c.plan_id AND p.project_id = c.project_id
		WHERE (c.id = 'me' AND jsonb_exists(p.capabilities, 'chat-default') AND jsonb_exists(p.capabilities, 'save_knowledge'))
		   OR (c.id = 'svc:kb' AND jsonb_exists(p.capabilities, 'embed-default'))
		   OR (c.id = 'existing' AND c.version = 7 AND p.capabilities = '{}'::jsonb)
	`).Row().Scan(&count)
	if err != nil || count != 3 {
		t.Fatalf("backfill: count=%d, %v", count, err)
	}
	err = db.Raw(`SELECT count(*) FROM capgate.requests WHERE id = 'old' AND consumer_id = 'me'
		AND status = 'ok' AND cached_tokens IS NULL AND reasoning_tokens IS NULL AND tool_call_id IS NULL`).Row().Scan(&count)
	if err != nil || count != 1 {
		t.Fatalf("old request: count=%d, %v", count, err)
	}
	for _, statement := range []string{
		`UPDATE capgate.consumers SET plan_id = NULL WHERE id = 'me'`,
		`UPDATE capgate.consumers SET plan_id = 'missing' WHERE id = 'me'`,
		`INSERT INTO capgate.kb_grants (project_id, consumer_id, mode) VALUES ('default', 'me', 'read')`,
		`INSERT INTO capgate.kb_grants (project_id, consumer_id, mode, tag) VALUES ('default', 'me', 'write', 'ops')`,
		`INSERT INTO capgate.kb_grants (project_id, consumer_id, mode, prefix) VALUES ('default', 'me', 'manage', 'notes/')`,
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
	exec(`INSERT INTO capgate.projects (id, name) VALUES ('acme', 'Acme')`)
	exec(`INSERT INTO capgate.plans (id, project_id, name, capabilities, max_concurrency)
	      VALUES ('plan-acme', 'acme', 'Acme Plan', '{}'::jsonb, 2)`)
	exec(`INSERT INTO capgate.consumers (id, project_id, kind, name, plan_id)
	      VALUES ('legacy-user', 'acme', 'end_user', 'Legacy User', 'plan-acme')`)

	applied, err := migration.UpTo(ctx, 5)
	if err != nil || len(applied) != 1 {
		t.Fatalf("migrate wallets: %v, %v", applied, err)
	}

	var count int
	err = db.Raw(`
		SELECT count(*) FROM capgate.wallets
		WHERE consumer_id IN ('me', 'svc:kb', 'legacy-user')
		  AND balance = 0 AND version = 0
	`).Row().Scan(&count)
	if err != nil || count != 3 {
		t.Fatalf("backfilled wallets: count=%d, %v", count, err)
	}

	// Multiple NULL idempotency keys (charges) and multiple NULL request IDs (topups) must coexist.
	exec(`INSERT INTO capgate.wallet_entries (consumer_id, kind, amount, request_id) VALUES ('legacy-user', 'charge', -10, 'req-1')`)
	exec(`INSERT INTO capgate.wallet_entries (consumer_id, kind, amount, request_id) VALUES ('legacy-user', 'charge', -20, 'req-2')`)
	exec(`INSERT INTO capgate.wallet_entries (consumer_id, kind, amount, idempotency_key) VALUES ('legacy-user', 'topup', 100, 'k-1')`)
	exec(`INSERT INTO capgate.wallet_entries (consumer_id, kind, amount, idempotency_key) VALUES ('legacy-user', 'topup', 200, 'k-2')`)

	for _, statement := range []string{
		`INSERT INTO capgate.wallets (consumer_id, balance) VALUES ('missing-consumer', 0)`,
		`INSERT INTO capgate.wallet_entries (consumer_id, kind, amount) VALUES ('legacy-user', 'refund', 10)`,
		`INSERT INTO capgate.wallet_entries (consumer_id, kind, amount, request_id) VALUES ('legacy-user', 'charge', -10, 'req-1')`,
		`INSERT INTO capgate.wallet_entries (consumer_id, kind, amount, idempotency_key) VALUES ('legacy-user', 'topup', 100, 'k-1')`,
	} {
		if db.Exec(statement).Error == nil {
			t.Errorf("expected constraint error for %s", statement)
		}
	}

	var idxCount int
	err = db.Raw(`
		SELECT count(*) FROM pg_indexes
		WHERE schemaname = 'capgate' AND tablename = 'requests'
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
	exec(`INSERT INTO capgate.projects (id, name) VALUES ('beta', 'Beta')`)
	exec(`INSERT INTO capgate.plans (id, project_id, name, capabilities, max_concurrency)
	      VALUES ('plan-beta', 'beta', 'Beta Plan', '{}'::jsonb, 4)`)
	exec(`INSERT INTO capgate.consumers (id, project_id, kind, name, plan_id)
	      VALUES ('bob', 'beta', 'end_user', 'Bob', 'plan-beta')`)
	exec(`INSERT INTO capgate.wallets (consumer_id, balance) VALUES ('bob', 1000)`)

	applied, err := migration.UpTo(ctx, 6)
	if err != nil || len(applied) != 1 {
		t.Fatalf("migrate outbox rollup: %v, %v", applied, err)
	}

	// Verify outbox partial index and inserts.
	var idxCount int
	err = db.Raw(`
		SELECT count(*) FROM pg_indexes
		WHERE schemaname = 'capgate' AND tablename = 'outbox'
		  AND indexname = 'gw_outbox_unpublished_idx'
		  AND indexdef LIKE '%published_at IS NULL%'
	`).Row().Scan(&idxCount)
	if err != nil || idxCount != 1 {
		t.Fatalf("expected gw_outbox_unpublished_idx, count=%d, %v", idxCount, err)
	}
	exec(`INSERT INTO capgate.outbox (topic, key, payload) VALUES ('usage.v1', 'bob', '{"event_id":"e1"}'::jsonb)`)

	// Verify usage_daily, processed_events, and dlq_messages constraints.
	exec(`INSERT INTO capgate.usage_daily (consumer_id, day, capability, calls, input_tokens, output_tokens, cost)
	      VALUES ('bob', '2026-11-25', 'chat-default', 1, 10, 5, 100)`)
	exec(`INSERT INTO capgate.processed_events (consumer_group, event_id) VALUES ('capgate-rollup', 'e1')`)
	exec(`INSERT INTO capgate.dlq_messages (dlq_topic, source_topic, source_partition, source_offset, consumer_group, message_key, payload, reason)
	      VALUES ('usage.v1.dlq', 'usage.v1', 0, 42, 'capgate-settler', 'bob', '{"bad":true}', 'missing_wallet')`)

	for _, statement := range []string{
		`INSERT INTO capgate.usage_daily (consumer_id, day, capability) VALUES ('bob', '2026-11-25', 'chat-default')`,
		`INSERT INTO capgate.processed_events (consumer_group, event_id) VALUES ('capgate-rollup', 'e1')`,
		`INSERT INTO capgate.dlq_messages (dlq_topic, source_topic, source_partition, source_offset, consumer_group, message_key, payload, reason)
		 VALUES ('usage.v1.dlq', 'usage.v1', 0, 42, 'capgate-settler', 'bob', '{"bad":true}', 'duplicate')`,
	} {
		if db.Exec(statement).Error == nil {
			t.Errorf("expected unique constraint error for %s", statement)
		}
	}

	// Verify entitlement_epoch columns defaulted to 0 and sequence starts at 1.
	var consumerEpoch, planEpoch, seqVal int64
	if err := db.Raw(`SELECT entitlement_epoch FROM capgate.consumers WHERE id = 'bob'`).Row().Scan(&consumerEpoch); err != nil || consumerEpoch != 0 {
		t.Fatalf("consumer entitlement_epoch=%d, err=%v", consumerEpoch, err)
	}
	if err := db.Raw(`SELECT entitlement_epoch FROM capgate.plans WHERE id = 'plan-beta'`).Row().Scan(&planEpoch); err != nil || planEpoch != 0 {
		t.Fatalf("plan entitlement_epoch=%d, err=%v", planEpoch, err)
	}
	if err := db.Raw(`SELECT nextval('capgate.entitlement_epoch_seq')`).Row().Scan(&seqVal); err != nil || seqVal != 1 {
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
	exec(`INSERT INTO capgate.requests (id, project_id, consumer_id, caller_id, kind, capability, status, started_at)
	      VALUES ('observed', 'default', 'me', 'me', 'chat', 'chat-default', 'ok', now())`)
	exec(`INSERT INTO capgate.requests (id, project_id, consumer_id, caller_id, kind, capability, status, started_at)
	      VALUES ('second', 'default', 'me', 'me', 'tool', 'search_knowledge', 'ok', now())`)

	// The default plan gains get_job_status and keeps its other capabilities.
	var count int
	err := db.Raw(`SELECT count(*) FROM capgate.plans
		WHERE id = 'default' AND project_id = 'default'
		  AND jsonb_exists(capabilities, 'get_job_status')
		  AND jsonb_exists(capabilities, 'save_knowledge')`).Row().Scan(&count)
	if err != nil || count != 1 {
		t.Fatalf("default plan capability: count=%d, %v", count, err)
	}
	err = db.Raw(`SELECT count(*) FROM capgate.plans WHERE id = 'svc:kb' AND NOT jsonb_exists(capabilities, 'get_job_status')`).Row().Scan(&count)
	if err != nil || count != 1 {
		t.Fatalf("service plan must not gain the tool: count=%d, %v", count, err)
	}

	// One observation per request: the second write keeps the first payload.
	exec(`INSERT INTO capgate.request_observations (request_id, kind, payload)
	      VALUES ('observed', 'llm_turn', '{"upstream":"up","model":"m","citations":[{"uri":"kb://a.md"}]}'::jsonb)
	      ON CONFLICT (request_id) DO NOTHING`)
	exec(`INSERT INTO capgate.request_observations (request_id, kind, payload)
	      VALUES ('observed', 'kb_search', '{"query_hash":"x"}'::jsonb)
	      ON CONFLICT (request_id) DO NOTHING`)
	var kind, upstream string
	err = db.Raw(`SELECT kind, payload->>'upstream' FROM capgate.request_observations
		WHERE request_id = 'observed'`).Row().Scan(&kind, &upstream)
	if err != nil || kind != "llm_turn" || upstream != "up" {
		t.Fatalf("observation row: kind=%q upstream=%q err=%v", kind, upstream, err)
	}
	for _, statement := range []string{
		`INSERT INTO capgate.request_observations (request_id, kind, payload) VALUES ('missing', 'llm_turn', '{}')`,
		`INSERT INTO capgate.request_observations (request_id, payload) VALUES ('second', '{}')`,
		`INSERT INTO capgate.request_observations (request_id, kind) VALUES ('second', 'kb_tool')`,
	} {
		if db.Exec(statement).Error == nil {
			t.Errorf("expected constraint error for %s", statement)
		}
	}
}
