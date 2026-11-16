import type { RequestList } from "../index";
export default {
  "items": [
    {
      "capability": "chat-default",
      "client": "curl",
      "consumer_id": "me",
      "duration_ms": 1000,
      "finished_at": "2026-01-01T08:00:01+08:00",
      "first_output_ms": 0,
      "id": "a",
      "input_tokens": 3,
      "output_tokens": 7,
      "protocol_in": "chat",
      "started_at": "2026-01-01T08:00:00+08:00",
      "status": "ok",
      "stream": false,
      "trace_id": "other",
      "usage_status": "reported"
    }
  ],
  "next_cursor": ""
} satisfies RequestList;
