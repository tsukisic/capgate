-- set.lua stores a soft prompt-cache affinity binding in a globally bounded
-- LRU hash+zset pair sharing the {global} hash tag so repeated unique keys
-- cannot exhaust Redis memory under --maxmemory-policy noeviction.
--
-- KEYS[1]: aff:{global}:lru (ZSET member=<cid>:<hash>, score=expires_at_ms)
-- KEYS[2]: aff:{global}:val (HASH field=<cid>:<hash>, value=<upstream>\0<model>)
-- ARGV[1]: member
-- ARGV[2]: value
-- ARGV[3]: ttl_ms
-- ARGV[4]: max_entries

local lru_key = KEYS[1]
local val_key = KEYS[2]
local member = ARGV[1]
local value = ARGV[2]
local ttl_ms = tonumber(ARGV[3])
local max_entries = tonumber(ARGV[4])

if ttl_ms == nil or ttl_ms <= 0 or max_entries == nil or max_entries <= 0 then
  return 0
end

local t = redis.call('TIME')
local now_ms = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)

-- Prune a bounded batch of expired entries first to reclaim capacity.
local expired = redis.call('ZRANGEBYSCORE', lru_key, '-inf', now_ms, 'LIMIT', 0, 128)
if #expired > 0 then
  redis.call('ZREM', lru_key, unpack(expired))
  redis.call('HDEL', val_key, unpack(expired))
end

redis.call('HSET', val_key, member, value)
redis.call('ZADD', lru_key, now_ms + ttl_ms, member)

local count = redis.call('ZCARD', lru_key)
if count > max_entries then
  local excess = count - max_entries
  local evicted = redis.call('ZRANGE', lru_key, 0, excess - 1)
  if #evicted > 0 then
    redis.call('ZREMRANGEBYRANK', lru_key, 0, excess - 1)
    redis.call('HDEL', val_key, unpack(evicted))
  end
end

local key_ttl = math.max(ttl_ms * 2, 60000)
redis.call('PEXPIRE', lru_key, key_ttl)
redis.call('PEXPIRE', val_key, key_ttl)
return 1
