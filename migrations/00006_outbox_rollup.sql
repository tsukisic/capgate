-- +goose Up
CREATE TABLE gw.outbox (
    id bigserial PRIMARY KEY,
    topic text NOT NULL,
    key text NOT NULL,
    payload jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    published_at timestamptz
);

CREATE INDEX gw_outbox_unpublished_idx ON gw.outbox (id) WHERE published_at IS NULL;

CREATE TABLE gw.usage_daily (
    consumer_id text NOT NULL,
    day date NOT NULL,
    capability text NOT NULL,
    calls bigint NOT NULL DEFAULT 0,
    input_tokens bigint NOT NULL DEFAULT 0,
    output_tokens bigint NOT NULL DEFAULT 0,
    cost bigint NOT NULL DEFAULT 0,
    PRIMARY KEY (consumer_id, day, capability)
);

CREATE TABLE gw.processed_events (
    consumer_group text NOT NULL,
    event_id text NOT NULL,
    processed_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (consumer_group, event_id)
);

CREATE TABLE gw.dlq_messages (
    id bigserial PRIMARY KEY,
    dlq_topic text NOT NULL,
    source_topic text NOT NULL,
    source_partition int NOT NULL,
    source_offset bigint NOT NULL,
    consumer_group text NOT NULL,
    message_key text NOT NULL,
    payload text NOT NULL,
    reason text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    replayed_at timestamptz,
    replay_count int NOT NULL DEFAULT 0,
    last_replay_request_id text,
    UNIQUE (source_topic, source_partition, source_offset, consumer_group)
);

CREATE SEQUENCE gw.entitlement_epoch_seq START 1;

ALTER TABLE gw.consumers ADD COLUMN entitlement_epoch bigint NOT NULL DEFAULT 0;
ALTER TABLE gw.plans ADD COLUMN entitlement_epoch bigint NOT NULL DEFAULT 0;
