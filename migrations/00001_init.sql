-- +goose Up
CREATE SCHEMA gw;
CREATE TABLE gw.projects (
    id text PRIMARY KEY,
    name text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE gw.consumers (
    id text PRIMARY KEY,
    project_id text NOT NULL REFERENCES gw.projects(id),
    kind text NOT NULL,
    name text NOT NULL,
    plan_id text,
    disabled_at timestamptz,
    version bigint NOT NULL DEFAULT 1,
    created_at timestamptz NOT NULL DEFAULT now()
);
INSERT INTO gw.projects (id, name) VALUES ('default', 'default');
INSERT INTO gw.consumers (id, project_id, kind, name) VALUES
    ('me', 'default', 'client', 'me'),
    ('svc:kb', 'default', 'service', 'svc:kb');
