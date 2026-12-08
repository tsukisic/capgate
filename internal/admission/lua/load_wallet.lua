-- load_wallet.lua atomically installs a PostgreSQL wallet snapshot into wal:{cid}
-- only if balance is still absent. Existing concurrent p:<rid> entries are preserved
-- and never overwritten, already-settled requests in settled:{cid} are skipped so
-- stale PG snapshots never resurrect settled reservations, and walver:{cid} ensures
-- a newer settled/refreshed balance watermark is never downgraded.
--
-- KEYS[1]: wal:{cid}
-- KEYS[2]: settled:{cid}
-- KEYS[3]: walver:{cid}
-- ARGV[1]: balance (int64)
-- ARGV[2]: version (int64)
-- ARGV[3..N]: pairs of (request_id, "<state>:<amount>")

local MAX_SAFE = 9007199254740991

local wal_key = KEYS[1]
local settled_key = KEYS[2]
local walver_key = KEYS[3]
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

local t = redis.call('TIME')
local now_ms = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)

for i = 3, #ARGV, 2 do
  local rid = ARGV[i]
  local state_val = ARGV[i + 1]
  if rid ~= nil and state_val ~= nil then
    local settled_until = redis.call('ZSCORE', settled_key, rid)
    if settled_until == false or tonumber(settled_until) <= now_ms then
      local field = 'p:' .. rid
      if redis.call('HEXISTS', wal_key, field) == 0 then
        redis.call('HSET', wal_key, field, state_val)
      end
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

local raw_wv = redis.call('HGET', walver_key, 'version')
local raw_wb = redis.call('HGET', walver_key, 'balance')
if raw_wv ~= false and raw_wb ~= false then
  local wv = tonumber(raw_wv)
  local wb = tonumber(raw_wb)
  if wv ~= nil and wb ~= nil and wv > version then
    version = wv
    balance = wb
  end
end

redis.call('HSET', wal_key,
  'balance', string.format('%.0f', balance),
  'version', string.format('%.0f', version),
  'pending', string.format('%.0f', total_pending)
)

return {'loaded', string.format('%.0f', total_pending)}
