-- +goose Up
ALTER TABLE capgate.usage_daily
    ADD COLUMN cached_tokens bigint NOT NULL DEFAULT 0,
    ADD COLUMN reasoning_tokens bigint NOT NULL DEFAULT 0,
    ADD COLUMN rerouted_calls bigint NOT NULL DEFAULT 0,
    ADD COLUMN first_output_ms_sum bigint NOT NULL DEFAULT 0,
    ADD COLUMN first_output_samples bigint NOT NULL DEFAULT 0;
