-- +goose Up
CREATE TABLE gw.wallets (
    consumer_id text PRIMARY KEY REFERENCES gw.consumers(id),
    balance bigint NOT NULL,
    version bigint NOT NULL DEFAULT 0,
    updated_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE gw.wallet_entries (
    id bigserial PRIMARY KEY,
    consumer_id text NOT NULL REFERENCES gw.consumers(id),
    kind text NOT NULL CHECK (kind IN ('topup', 'charge', 'adjust')),
    amount bigint NOT NULL,
    request_id text UNIQUE,
    idempotency_key text,
    created_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE (consumer_id, idempotency_key)
);

CREATE INDEX ON gw.wallet_entries (consumer_id, id);

INSERT INTO gw.wallets (consumer_id, balance)
SELECT id, 0
FROM gw.consumers
ON CONFLICT DO NOTHING;

CREATE INDEX ON gw.requests (status, started_at) WHERE status IN ('admitting', 'running');
