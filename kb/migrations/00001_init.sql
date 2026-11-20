-- +goose Up
CREATE EXTENSION IF NOT EXISTS pg_search;
CREATE EXTENSION IF NOT EXISTS vector;
CREATE EXTENSION IF NOT EXISTS pg_trgm;

CREATE SCHEMA kb;

CREATE TABLE kb.documents (
    id text PRIMARY KEY,
    project_id text NOT NULL,          -- v1.0 恒为 'default'
    path text NOT NULL,                -- 'runbooks/redis/high-memory.md'，对外 URI 为 kb://runbooks/redis/high-memory.md
    title text,
    tags text[] NOT NULL DEFAULT '{}',
    active_version_id text,            -- 检索只看这一版
    created_by text NOT NULL,          -- consumer_id
    created_at timestamptz NOT NULL DEFAULT now(),
    deleted_at timestamptz,            -- 删除后不再被检索，块由清理任务延后删除
    UNIQUE (project_id, path)
);
CREATE INDEX ON kb.documents (project_id, path text_pattern_ops);
CREATE INDEX ON kb.documents USING gin (tags);

CREATE TABLE kb.document_versions (
    id text PRIMARY KEY,
    document_id text NOT NULL REFERENCES kb.documents(id),
    seq int NOT NULL,
    content_sha256 bytea NOT NULL,
    blob_path text NOT NULL,           -- 原文件在存储卷上的位置
    embedding_model text NOT NULL,     -- 检索时查询向量必须用同一模型
    status text NOT NULL,              -- pending | indexing | ready | failed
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
    page_start int,                    -- PDF 页码，非分页格式为空
    page_end int,
    embedding vector(1024) NOT NULL    -- 维度随 embed-default 确定（bge-m3 为 1024）
);
CREATE INDEX ON kb.chunks (version_id, ord);
CREATE INDEX chunks_text_bm25_idx ON kb.chunks
    USING paradedb (id, (text::pdb.jieba)) WITH (key_field = 'id');
CREATE INDEX ON kb.chunks USING gin (text gin_trgm_ops);
CREATE INDEX ON kb.chunks USING hnsw (embedding vector_cosine_ops);

CREATE TABLE kb.ingest_jobs (
    id text PRIMARY KEY,
    version_id text NOT NULL UNIQUE REFERENCES kb.document_versions(id),
    state text NOT NULL,               -- pending | running | done | failed；任务状态的唯一来源
    tries int NOT NULL DEFAULT 0,
    lease_until timestamptz,
    next_run_at timestamptz NOT NULL DEFAULT now(),
    parent_request_id text NOT NULL,   -- 上传请求的 ID，回调网关时作为子调用的归属
    delegation text,                   -- 入库令牌（v1.2 起）
    last_error text,
    created_at timestamptz NOT NULL DEFAULT now()
);
