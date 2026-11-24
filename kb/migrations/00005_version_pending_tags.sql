-- +goose Up
ALTER TABLE kb.document_versions
    ADD COLUMN pending_tags text[];
