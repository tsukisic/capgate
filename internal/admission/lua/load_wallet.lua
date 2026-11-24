-- load_wallet.lua atomically installs a PostgreSQL wallet snapshot into wal:{cid}
-- only if balance is still absent. Existing concurrent p:<rid> entries are preserved
-- and never overwritten, and pending is recomputed across all p:* entries.
--
-- KEYS[1]: wal:{cid}
-- ARGV[1]: balance (int64)
-- ARGV[2]: version (int64)
-- ARGV[3..N]: pairs of (request_id, "<state>:<amount>")

local MAX_SAFE = 9007199254740991

local wal_key = KEYS[1]
local balance = tonumber(ARGV[1])
local version = tonumber(ARGV[2])

if balance == nil or balance < -MAX_SAFE or balance > MAX_SAFE then
  return {'err', 'invalid_balance'}
end
if version == nil or version < 0 or version > MAX_SAFE then
  return {'err', 'invalid_version'}
end

if redis.call('HEXISTS', wal_key, 'balance') == 1 then
  return {'already_loaded', '0'}
end

for i = 3, #ARGV, 2 do
  local rid = ARGV[i]
  local state_val = ARGV[i + 1]
  if rid ~= nil and state_val ~= nil then
    local field = 'p:' .. rid
    if redis.call('HEXISTS', wal_key, field) == 0 then
      redis.call('HSET', wal_key, field, state_val)
    end
  end
end

local total_pending = 0
local all = redis.call('HGETALL', wal_key)
for i = 1, #all, 2 do
  local k = all[i]
  local v = all[i + 1]
  if string.sub(k, 1, 2) == 'p:' then
    local sep = string.find(v, ':', 1, true)
    if sep ~= nil then
      local amt = tonumber(string.sub(v, sep + 1))
      if amt ~= nil and amt > 0 then
        if total_pending > MAX_SAFE - amt then
          return {'err', 'pending_overflow'}
        end
        total_pending = total_pending + amt
      end
    end
  end
end

redis.call('HSET', wal_key,
  'balance', string.format('%.0f', balance),
  'version', string.format('%.0f', version),
  'pending', string.format('%.0f', total_pending)
)

return {'loaded', string.format('%.0f', total_pending)}
