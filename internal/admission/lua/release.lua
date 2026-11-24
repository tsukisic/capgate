-- release.lua removes only the caller's own lease_id from the lease ZSET.
--
-- KEYS[1]: lease ZSET key
-- ARGV[1]: lease_id

return redis.call('ZREM', KEYS[1], ARGV[1])
