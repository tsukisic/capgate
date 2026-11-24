-- upstream_acquire.lua acquires a bounded ZSET concurrency lease using Redis TIME.
-- Used for upstream slots (lease:up:{uid}), delegated service slots (lease:c:{svc:kb}),
-- and non-v1 consumer slots (/mcp, /api/kb).
--
-- KEYS[1]: lease ZSET key
-- ARGV[1]: lease_id
-- ARGV[2]: limit
-- ARGV[3]: ttl_ms

local key = KEYS[1]
local lease_id = ARGV[1]
local limit = tonumber(ARGV[2])
local ttl_ms = tonumber(ARGV[3])

if ttl_ms == nil or ttl_ms <= 0 then
  return redis.error_reply('ERR invalid ttl')
end

local t = redis.call('TIME')
local now_ms = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)

redis.call('ZREMRANGEBYSCORE', key, '-inf', now_ms)

if redis.call('ZSCORE', key, lease_id) ~= false then
  redis.call('ZADD', key, 'XX', now_ms + ttl_ms, lease_id)
  redis.call('PEXPIRE', key, math.max(ttl_ms * 2, 60000))
  return 1
end

if limit == nil or limit <= 0 or redis.call('ZCARD', key) >= limit then
  return 0
end

redis.call('ZADD', key, now_ms + ttl_ms, lease_id)
redis.call('PEXPIRE', key, math.max(ttl_ms * 2, 60000))
return 1
