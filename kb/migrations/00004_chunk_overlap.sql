-- +goose Up
ALTER TABLE kb.chunks ADD COLUMN overlap_chars integer;
