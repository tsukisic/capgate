-- +goose Up
ALTER TABLE kb.document_versions
    ADD COLUMN source_type text NOT NULL DEFAULT 'markdown';

-- 已发布或已按重复跳过的最高版本序号。版本序号不高于它的任务不能再移动生效指针。
ALTER TABLE kb.documents
    ADD COLUMN published_seq int NOT NULL DEFAULT 0;

COMMENT ON COLUMN kb.document_versions.status IS 'pending | indexing | ready | skipped | failed';

CREATE INDEX ingest_jobs_pending_idx ON kb.ingest_jobs (next_run_at)
    WHERE state = 'pending';
CREATE INDEX ingest_jobs_expired_idx ON kb.ingest_jobs (lease_until)
    WHERE state = 'running';
