-- +goose Up
ALTER TABLE kb.document_versions
    ADD COLUMN scanned_page_count integer CHECK (scanned_page_count >= 0);
