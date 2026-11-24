-- neg_key_set.lua stores a negative API key marker ("none") with a bounded
-- LRU eviction set so repeated invalid keys cannot exhaust Redis memory under
-- --maxmemory-policy noeviction.
--
-- KEYS[1]: key:neg:lru (ZSET member=sha256_hex, score=expires_at_ms)
-- KEYS[2]: key:<sha256_hex>
-- ARGV[1]: sha256_hex
-- ARGV[2]: ttl_ms
-- ARGV[3]: max_entries

local lru_key = KEYS[1]
local entry_key = KEYS[2]
local member = ARGV[1]
local ttl_ms = tonumber(ARGV[2])
local max_entries = tonumber(ARGV[3])

if ttl_ms == nil or ttl_ms <= 0 or max_entries == nil or max_entries <= 0 then
  return 0
end

local t = redis.call('TIME')
local now_ms = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)

-- Prune already-expired tracking entries.
redis.call('ZREMRANGEBYSCORE', lru_key, '-inf', now_ms)

-- Write the negative cache entry and record its expiry in the bounded LRU ZSET.
redis.call('SET', entry_key, 'none', 'PX', ttl_ms)
redis.call('ZADD', lru_key, now_ms + ttl_ms, member)

local count = redis.call('ZCARD', lru_key)
if count > max_entries then
  local excess = count - max_entries
  local evicted = redis.call('ZRANGE', lru_key, 0, excess - 1)
  if #evicted > 0 then
    redis.call('ZREMRANGEBYRANK', lru_key, 0, excess - 1)
    for _, m in ipairs(evicted) do
      local k = 'key:' .. m
      if redis.call('GET', k) == 'none' then
        redis.call('DEL', k)
      end
    end
  end
end

return 1
