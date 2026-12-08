-- del.lua removes a soft affinity binding from both the bounded LRU ZSET and
-- value HASH atomically.
--
-- KEYS[1]: aff:{global}:lru (ZSET)
-- KEYS[2]: aff:{global}:val (HASH)
-- ARGV[1]: member

local lru_key = KEYS[1]
local val_key = KEYS[2]
local member = ARGV[1]

redis.call('ZREM', lru_key, member)
redis.call('HDEL', val_key, member)
return 1
