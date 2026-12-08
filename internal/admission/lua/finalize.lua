-- finalize.lua implements the unidirectional p:<rid> transition reserved -> finalized
-- and performs at-most-once TPM token bucket adjustment guarded by an independent
-- short-lived idempotency key (tpmadj:{cid}:<rid>).
-- If p:<rid> was already deleted (settled) or already finalized, wal:{cid} is never
-- modified or resurrected; TPM adjustment still executes at most once even if a
-- zero-cost async settle cleared p:<rid> before hot-path Complete ran.
--
-- KEYS[1]: wal:{cid}
-- KEYS[2]: rl:{cid}
-- KEYS[3]: tpmadj:{cid}:<rid>
-- ARGV[1]: request_id
-- ARGV[2]: actual_cost (int >= 0)
-- ARGV[3]: tpm (int >= 0; 0 disables TPM adjustment)
-- ARGV[4]: est_tokens (int >= 0)
-- ARGV[5]: actual_tokens (int >= 0; < 0 skips TPM adjustment)
-- ARGV[6]: had_reserve (optional, default 1; 0 skips wal:{cid} when no reserve was written)

local MAX_SAFE = 9007199254740991

local wal_key = KEYS[1]
local rl_key = KEYS[2]
local tpm_adj_key = KEYS[3]

local rid = ARGV[1]
local actual_cost = tonumber(ARGV[2])
local tpm = tonumber(ARGV[3])
local est_tokens = tonumber(ARGV[4])
local actual_tokens = tonumber(ARGV[5])
local had_reserve = 1
if ARGV[6] ~= nil then
  had_reserve = tonumber(ARGV[6])
end

if actual_cost == nil or actual_cost < 0 or actual_cost > MAX_SAFE then
  return {'err', 'invalid_cost'}
end

local wal_updated = false
if had_reserve == 1 then
  local p_field = 'p:' .. rid
  local raw = redis.call('HGET', wal_key, p_field)
  if raw ~= false and string.sub(raw, 1, 9) == 'reserved:' then
    local reserved_amt = tonumber(string.sub(raw, 10))
    if reserved_amt ~= nil then
      local cur_pending = 0
      local raw_pending = redis.call('HGET', wal_key, 'pending')
      if raw_pending ~= false then
        cur_pending = tonumber(raw_pending)
      end
      local diff = actual_cost - reserved_amt
      local next_pending = cur_pending + diff
      if next_pending < 0 then
        next_pending = 0
      end
      if next_pending > MAX_SAFE then
        return {'err', 'pending_overflow'}
      end
      redis.call('HSET', wal_key,
        p_field, 'finalized:' .. string.format('%.0f', actual_cost),
        'pending', string.format('%.0f', next_pending)
      )
      wal_updated = true
    end
  end
end

local tpm_updated = false
if tpm ~= nil and tpm > 0 and actual_tokens ~= nil and actual_tokens >= 0 and est_tokens ~= nil and est_tokens >= 0 then
  if redis.call('EXISTS', tpm_adj_key) == 0 then
    local t = redis.call('TIME')
    local now_ms = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
    local raw_tokens = redis.call('HGET', rl_key, 'tokens')
    local raw_ts = redis.call('HGET', rl_key, 'ts')
    local cur_tokens = tpm
    if raw_tokens ~= false and raw_ts ~= false then
      cur_tokens = tonumber(raw_tokens)
      local last_ts = tonumber(raw_ts)
      local elapsed = now_ms - last_ts
      if elapsed > 0 then
        cur_tokens = math.min(tpm, cur_tokens + (elapsed * tpm) / 60000.0)
      end
    end
    local delta = actual_tokens - est_tokens
    local adjusted = cur_tokens - delta
    if adjusted < 0 then
      adjusted = 0
    elseif adjusted > tpm then
      adjusted = tpm
    end
    redis.call('HSET', rl_key, 'tokens', string.format('%.6f', adjusted), 'ts', string.format('%.0f', now_ms))
    redis.call('PEXPIRE', rl_key, 120000)
    redis.call('SET', tpm_adj_key, '1', 'PX', 120000)
    tpm_updated = true
  end
end

if wal_updated then
  return {'finalized'}
end
if tpm_updated then
  return {'tpm_adjusted'}
end
return {'noop'}
