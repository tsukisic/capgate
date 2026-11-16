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
      "started_at": "2026-01-01T08:00:00+08:00",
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
      "started_at": "2026-01-01T08:00:00+08:00",
      "upstream_id": "test",
      "upstream_model": "flash"
    }
  ],
  "request": {
    "capability": "chat-default",
    "client": "pi",
    "consumer_id": "me",
    "duration_ms": 1000,
    "finished_at": "2026-01-01T08:00:01+08:00",
    "first_output_ms": 0,
    "id": "c",
    "input_tokens": 3,
    "output_tokens": 7,
    "protocol_in": "chat",
    "started_at": "2026-01-01T08:00:00+08:00",
    "status": "ok",
    "stream": false,
    "trace_id": "trace",
    "usage_status": "reported"
  }
} satisfies RequestDetail;
