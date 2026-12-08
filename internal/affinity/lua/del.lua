-- del.lua removes a soft affinity binding from both the bounded LRU ZSET and
-- value HASH atomically. When ARGV[2] is non-empty, the entry is removed only
-- if the stored value still equals ARGV[2] (preventing a concurrent writer's
-- newer binding from being deleted).
--
-- KEYS[1]: aff:{global}:lru (ZSET)
-- KEYS[2]: aff:{global}:val (HASH)
-- ARGV[1]: member
-- ARGV[2]: expected_value (optional)

local lru_key = KEYS[1]
local val_key = KEYS[2]
local member = ARGV[1]
local expected = ARGV[2]

if expected ~= nil and expected ~= '' then
  local cur = redis.call('HGET', val_key, member)
  if cur ~= expected then
    return 0
  end
end

redis.call('ZREM', lru_key, member)
redis.call('HDEL', val_key, member)
return 1
