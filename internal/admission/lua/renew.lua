-- renew.lua extends an active lease only if ZSCORE exists and is strictly greater than
-- Redis server TIME (ms). Expired or missing leases return 0 and are never resurrected.
--
-- KEYS[1]: lease ZSET key
-- ARGV[1]: lease_id
-- ARGV[2]: ttl_ms

local key = KEYS[1]
local lease_id = ARGV[1]
local ttl_ms = tonumber(ARGV[2])

if ttl_ms == nil or ttl_ms <= 0 then
  return redis.error_reply('ERR invalid ttl')
end

local t = redis.call('TIME')
local now_ms = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)

local score = redis.call('ZSCORE', key, lease_id)
if score == false or tonumber(score) <= now_ms then
  return 0
end

redis.call('ZADD', key, 'XX', now_ms + ttl_ms, lease_id)
redis.call('PEXPIRE', key, math.max(ttl_ms * 2, 60000))
return 1
