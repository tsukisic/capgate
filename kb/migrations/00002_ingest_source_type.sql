-- +goose Up
ALTER TABLE kb.document_versions
    ADD COLUMN source_type text NOT NULL DEFAULT 'markdown';

COMMENT ON COLUMN kb.document_versions.status IS 'pending | indexing | ready | skipped | failed';

CREATE INDEX ingest_jobs_pending_idx ON kb.ingest_jobs (next_run_at)
    WHERE state = 'pending';
CREATE INDEX ingest_jobs_expired_idx ON kb.ingest_jobs (lease_until)
    WHERE state = 'running';
