-- +goose Up
CREATE EXTENSION IF NOT EXISTS pg_search;
CREATE EXTENSION IF NOT EXISTS vector;
CREATE EXTENSION IF NOT EXISTS pg_trgm;

CREATE SCHEMA kb;

CREATE TABLE kb.documents (
    id text PRIMARY KEY,
    project_id text NOT NULL,
    path text NOT NULL,
    title text,
    tags text[] NOT NULL DEFAULT '{}',
    active_version_id text,
    created_by text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    deleted_at timestamptz,
    UNIQUE (project_id, path)
);
CREATE INDEX ON kb.documents (project_id, path text_pattern_ops);
CREATE INDEX ON kb.documents USING gin (tags);

CREATE TABLE kb.document_versions (
    id text PRIMARY KEY,
    document_id text NOT NULL REFERENCES kb.documents(id),
    seq int NOT NULL,
    content_sha256 bytea NOT NULL,
    blob_path text NOT NULL,
    embedding_model text NOT NULL,
    status text NOT NULL,
    error text,
    created_by text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    ready_at timestamptz,
    UNIQUE (document_id, seq)
);

CREATE TABLE kb.chunks (
    id bigserial PRIMARY KEY,
    version_id text NOT NULL REFERENCES kb.document_versions(id),
    ord int NOT NULL,
    heading_path text,
    text text NOT NULL,
    page_start int,
    page_end int,
    embedding vector(1024) NOT NULL
);
CREATE INDEX ON kb.chunks (version_id, ord);
CREATE INDEX chunks_text_bm25_idx ON kb.chunks
    USING paradedb (id, (text::pdb.jieba)) WITH (key_field = 'id');
CREATE INDEX ON kb.chunks USING gin (text gin_trgm_ops);
CREATE INDEX ON kb.chunks USING hnsw (embedding vector_cosine_ops);

CREATE TABLE kb.ingest_jobs (
    id text PRIMARY KEY,
    version_id text NOT NULL UNIQUE REFERENCES kb.document_versions(id),
    state text NOT NULL,
    tries int NOT NULL DEFAULT 0,
    lease_until timestamptz,
    next_run_at timestamptz NOT NULL DEFAULT now(),
    parent_request_id text NOT NULL,
    delegation text,
    last_error text,
    created_at timestamptz NOT NULL DEFAULT now()
);
