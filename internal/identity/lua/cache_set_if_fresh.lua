-- cache_set_if_fresh.lua atomically writes an L2 cache entry only when every
-- associated monotonic watermark is <= incoming_epoch, preventing stale in-flight
-- PostgreSQL reads from resurrecting revoked keys or disabled consumers.
--
-- KEYS[1]: target cache key (e.g. ent:{cid} or key:{sha256})
-- KEYS[2..N]: watermark keys (e.g. ent:wm:consumer:{cid}, ent:wm:plan:{plan_id}, ent:wm:key:{sha256})
-- ARGV[1]: serialized payload
-- ARGV[2]: ttl_ms (positive integer)
-- ARGV[3]: incoming_epoch (integer)
--
-- Returns 1 if written, 0 if rejected due to a higher watermark or invalid arguments.

local target_key = KEYS[1]
local payload = ARGV[1]
local ttl_ms = tonumber(ARGV[2])
local incoming_epoch = tonumber(ARGV[3])

if ttl_ms == nil or ttl_ms <= 0 or incoming_epoch == nil then
  return 0
end

for i = 2, #KEYS do
  local raw = redis.call('GET', KEYS[i])
  if raw then
    local wm = tonumber(raw)
    if wm ~= nil and wm > incoming_epoch then
      return 0
    end
  end
end

redis.call('SET', target_key, payload, 'PX', ttl_ms)
return 1
