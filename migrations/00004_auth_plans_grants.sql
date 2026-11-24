-- +goose Up
CREATE TABLE gw.plans (
    id text PRIMARY KEY,
    project_id text NOT NULL REFERENCES gw.projects(id),
    name text NOT NULL,
    capabilities jsonb NOT NULL,
    max_concurrency int NOT NULL,
    tpm int,
    enforce_balance bool NOT NULL DEFAULT true,
    version bigint NOT NULL DEFAULT 1
);

INSERT INTO gw.plans (id, project_id, name, capabilities, max_concurrency, enforce_balance)
VALUES
    ('default', 'default', 'default',
     '{"chat-default":{},"responses-default":{},"embed-default":{},"search_knowledge":{},"grep_knowledge":{},"read_document":{},"list_knowledge":{},"save_knowledge":{}}',
     10, false),
    ('svc:kb', 'default', 'svc:kb', '{"embed-default":{}}', 1, false);

-- v1.0 provisions only the two built-in consumers. Retain any locally added
-- consumers with a project-owned plan that starts with no permissions.
INSERT INTO gw.plans (id, project_id, name, capabilities, max_concurrency)
SELECT 'legacy:' || id, project_id, name, '{}'::jsonb, 1
FROM gw.consumers
WHERE id NOT IN ('me', 'svc:kb');

UPDATE gw.consumers
SET plan_id = CASE id WHEN 'me' THEN 'default' WHEN 'svc:kb' THEN 'svc:kb' ELSE 'legacy:' || id END;
ALTER TABLE gw.consumers
    ALTER COLUMN plan_id SET NOT NULL,
    ADD FOREIGN KEY (plan_id) REFERENCES gw.plans(id);

CREATE TABLE gw.api_keys (
    id text PRIMARY KEY,
    consumer_id text NOT NULL REFERENCES gw.consumers(id),
    key_hash bytea NOT NULL UNIQUE,
    key_prefix text NOT NULL,
    revoked_at timestamptz,
    created_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE gw.kb_grants (
    id bigserial PRIMARY KEY,
    project_id text NOT NULL REFERENCES gw.projects(id),
    consumer_id text NOT NULL REFERENCES gw.consumers(id),
    mode text NOT NULL CHECK (mode IN ('read', 'write')),
    prefix text,
    tag text,
    CHECK (prefix IS NOT NULL OR tag IS NOT NULL),
    CHECK (mode = 'read' OR tag IS NULL)
);
CREATE INDEX ON gw.kb_grants (consumer_id);

ALTER TABLE gw.requests
    ADD COLUMN cached_tokens bigint,
    ADD COLUMN reasoning_tokens bigint,
    ADD COLUMN tool_call_id text;
