-- +goose Up
ALTER SCHEMA gw RENAME TO capgate;

-- +goose Down
ALTER SCHEMA capgate RENAME TO gw;
