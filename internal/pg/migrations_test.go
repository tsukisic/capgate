package pg_test

import (
	"testing"

	"github.com/tsukisic/gateway/internal/pg/pgtest"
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
	applied, err := migration.Up(ctx)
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
