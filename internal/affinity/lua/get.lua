-- get.lua reads a non-expired soft affinity binding using Redis server TIME.
--
-- KEYS[1]: aff:{global}:lru (ZSET)
-- KEYS[2]: aff:{global}:val (HASH)
-- ARGV[1]: member

local lru_key = KEYS[1]
local val_key = KEYS[2]
local member = ARGV[1]

local score = redis.call('ZSCORE', lru_key, member)
if score == false then
  return nil
end

local t = redis.call('TIME')
local now_ms = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
if tonumber(score) <= now_ms then
  redis.call('ZREM', lru_key, member)
  redis.call('HDEL', val_key, member)
  return nil
end

return redis.call('HGET', val_key, member)
