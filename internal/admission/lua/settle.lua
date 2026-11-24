-- settle.lua atomically removes settled p:<rid> entries from wal:{cid}, subtracts their
-- amounts from pending, and monotonically updates balance/version when new_version > 0
-- and wal:{cid} already has a loaded balance. Concurrent p:* entries for other requests
-- remain intact.
--
-- KEYS[1]: wal:{cid}
-- ARGV[1]: new_balance (int64, applied only when new_version > 0)
-- ARGV[2]: new_version (int64; 0 skips balance refresh and only clears p:<rid>)
-- ARGV[3..N]: request_ids to remove (optional; empty for topup balance refresh)

local MAX_SAFE = 9007199254740991

local wal_key = KEYS[1]
local new_balance = tonumber(ARGV[1])
local new_version = tonumber(ARGV[2])

if new_version == nil or new_version < 0 or new_version > MAX_SAFE then
  return {'err', 'invalid_version'}
end
if new_balance == nil or new_balance < -MAX_SAFE or new_balance > MAX_SAFE then
  return {'err', 'invalid_balance'}
end

local removed_count = 0
local removed_amount = 0

for i = 3, #ARGV do
  local field = 'p:' .. ARGV[i]
  local raw = redis.call('HGET', wal_key, field)
  if raw ~= false then
    redis.call('HDEL', wal_key, field)
    removed_count = removed_count + 1
    local sep = string.find(raw, ':', 1, true)
    if sep ~= nil then
      local amt = tonumber(string.sub(raw, sep + 1))
      if amt ~= nil and amt > 0 then
        removed_amount = removed_amount + amt
      end
    end
  end
end

if removed_amount > 0 then
  local raw_pending = redis.call('HGET', wal_key, 'pending')
  if raw_pending ~= false then
    local next_pending = tonumber(raw_pending) - removed_amount
    if next_pending < 0 then
      next_pending = 0
    end
    redis.call('HSET', wal_key, 'pending', string.format('%.0f', next_pending))
  end
end

local balance_updated = 0
if new_version > 0 and redis.call('HEXISTS', wal_key, 'balance') == 1 then
  local raw_ver = redis.call('HGET', wal_key, 'version')
  local cur_ver = 0
  if raw_ver ~= false then
    cur_ver = tonumber(raw_ver)
  end
  if new_version > cur_ver then
    redis.call('HSET', wal_key,
      'balance', string.format('%.0f', new_balance),
      'version', string.format('%.0f', new_version)
    )
    balance_updated = 1
  end
end

return {removed_count, balance_updated}
