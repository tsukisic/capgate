-- +goose Up
CREATE TABLE gw.requests (
  id                 text PRIMARY KEY,        -- 响应头 X-Request-Id
  parent_request_id  text,
  trace_id           text,
  project_id         text NOT NULL,
  consumer_id        text NOT NULL,           -- 承担费用的消费者
  caller_id          text NOT NULL,           -- 发起调用的身份；服务身份代父请求调用时两者不同
  client             text,                    -- X-Client 请求头，区分 pi、Codex 等客户端
  kind               text NOT NULL,           -- chat | embedding | tool
  capability         text NOT NULL,
  protocol_in        text,                    -- chat | responses | mcp
  stream             bool NOT NULL DEFAULT false,
  status             text NOT NULL,           -- running | ok | rejected | upstream_failed
                                              -- | broken_after_output | client_canceled | abandoned
  reject_reason      text,
  reserved_amount    bigint NOT NULL DEFAULT 0,
  input_tokens       bigint,
  output_tokens      bigint,
  usage_status       text,                    -- reported | estimated | unknown
  cost               bigint,                  -- 结束时按价格算出，unknown 时取预留额
  first_output_ms    int,
  duration_ms        int,
  started_at         timestamptz NOT NULL,
  finished_at        timestamptz
);
CREATE INDEX ON gw.requests (consumer_id, started_at);
CREATE INDEX ON gw.requests (status, started_at) WHERE status = 'running';

CREATE TABLE gw.attempts (
  request_id         text NOT NULL REFERENCES gw.requests(id),
  seq                int NOT NULL,
  upstream_id        text NOT NULL,
  upstream_model     text,
  protocol_out       text,
  outcome            text NOT NULL,           -- ok | retryable_error | fatal_error | timeout
                                              -- | broken_after_output | canceled
  http_status        int,
  error              text,                    -- 错误摘要，不含请求正文
  first_byte_ms      int,
  duration_ms        int,
  started_at         timestamptz NOT NULL,
  PRIMARY KEY (request_id, seq)
);

CREATE INDEX ON gw.requests (started_at DESC, id DESC);
CREATE INDEX ON gw.requests (trace_id, started_at DESC, id DESC);
