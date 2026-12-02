import type { RequestDetail } from "../index";
export default {
  "attempts": [
    {
      "duration_ms": 1000,
      "error": "",
      "first_byte_ms": 0,
      "http_status": 200,
      "outcome": "ok",
      "protocol_out": "chat",
      "seq": 1,
      "started_at": "2026-01-01T00:00:00Z",
      "upstream_id": "test",
      "upstream_model": "flash"
    },
    {
      "duration_ms": 1000,
      "error": "",
      "first_byte_ms": 0,
      "http_status": 200,
      "outcome": "ok",
      "protocol_out": "chat",
      "seq": 2,
      "started_at": "2026-01-01T00:00:00Z",
      "upstream_id": "test",
      "upstream_model": "flash"
    }
  ],
  "children": [
    {
      "cached_tokens": null,
      "caller_id": "svc:kb",
      "capability": "embed-default",
      "client": "kb",
      "consumer_id": "me",
      "cost": 0,
      "duration_ms": 1000,
      "finished_at": "2026-01-01T00:00:03Z",
      "first_output_ms": null,
      "id": "embed-child",
      "input_tokens": 4,
      "kind": "embedding",
      "output_tokens": 0,
      "parent_request_id": "c",
      "project_id": "default",
      "protocol_in": "embedding",
      "reasoning_tokens": null,
      "reject_reason": null,
      "started_at": "2026-01-01T00:00:02Z",
      "status": "upstream_failed",
      "stream": false,
      "trace_id": "trace",
      "usage_status": "reported"
    }
  ],
  "request": {
    "cached_tokens": null,
    "caller_id": "me",
    "capability": "chat-default",
    "client": "pi",
    "consumer_id": "me",
    "cost": null,
    "duration_ms": 1000,
    "finished_at": "2026-01-01T00:00:01Z",
    "first_output_ms": 0,
    "id": "c",
    "input_tokens": 3,
    "kind": "chat",
    "output_tokens": 7,
    "parent_request_id": null,
    "project_id": "default",
    "protocol_in": "chat",
    "reasoning_tokens": null,
    "reject_reason": null,
    "started_at": "2026-01-01T00:00:00Z",
    "status": "ok",
    "stream": false,
    "trace_id": "trace",
    "usage_status": "reported"
  }
} satisfies RequestDetail;
