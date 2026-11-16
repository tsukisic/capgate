import type { Capabilities } from "../index";
export default {
  "capabilities": [
    {
      "candidates": [
        {
          "model": "flash",
          "upstream": "test"
        }
      ],
      "kind": "chat",
      "name": "chat-default"
    }
  ],
  "upstreams": [
    {
      "api_key_env": "ADMIN_TEST_KEY",
      "base_url": "https://example.com/v1",
      "id": "test",
      "max_concurrency": 2,
      "protocol": "chat"
    }
  ]
} satisfies Capabilities;
