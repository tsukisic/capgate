-- admit.lua atomically checks consumer concurrency, TPM token bucket, and wallet balance
-- reservation across keys sharing the {cid} hash tag. Writes happen only after every
-- check passes, and retries with the same request_id are idempotent.
--
-- KEYS[1]: lease:c:{cid}   (ZSET member=lease_id, score=expires_at_ms)
-- KEYS[2]: rl:{cid}        (HASH tokens, ts)
-- KEYS[3]: wal:{cid}       (HASH balance, version, pending, p:<rid>="<state>:<amount>")
-- KEYS[4]: settled:{cid}   (ZSET member=request_id, score=expires_at_ms)
--
-- ARGV[1]: lease_id
-- ARGV[2]: check_concurrency (0 or 1)
-- ARGV[3]: max_concurrency
-- ARGV[4]: lease_ttl_ms
-- ARGV[5]: tpm (0 disables TPM check)
-- ARGV[6]: est_tokens
-- ARGV[7]: request_id
-- ARGV[8]: reserve (micro-units, >= 0)
-- ARGV[9]: enforce_balance (0 or 1)

local MAX_SAFE = 9007199254740991

local lease_key = KEYS[1]
local rl_key = KEYS[2]
local wal_key = KEYS[3]
local settled_key = KEYS[4]

local lease_id = ARGV[1]
local check_conc = tonumber(ARGV[2])
local max_conc = tonumber(ARGV[3])
local lease_ttl_ms = tonumber(ARGV[4])
local tpm = tonumber(ARGV[5])
local est_tokens = tonumber(ARGV[6])
local rid = ARGV[7]
local reserve = tonumber(ARGV[8])
local enforce_balance = tonumber(ARGV[9])

if reserve == nil or reserve < 0 or reserve > MAX_SAFE then
  return {'err', 'invalid_reserve'}
end
if est_tokens == nil or est_tokens < 0 or est_tokens > MAX_SAFE then
  return {'err', 'invalid_tokens'}
end
if lease_ttl_ms == nil or lease_ttl_ms <= 0 then
  return {'err', 'invalid_ttl'}
end

local t = redis.call('TIME')
local now_ms = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)

-- Reject delayed admission for a request_id already settled or released by worker/cleanup,
-- preventing orphaned p:<rid> entries in wal:{cid}.
if rid ~= '' then
  local settled_until = redis.call('ZSCORE', settled_key, rid)
  if settled_until ~= false and tonumber(settled_until) > now_ms then
    return {'reject', 'already_settled', 0}
  end
end

local p_field = 'p:' .. rid
local existing_p = redis.call('HGET', wal_key, p_field)
local existing_lease = false
if check_conc == 1 then
  redis.call('ZREMRANGEBYSCORE', lease_key, '-inf', now_ms)
  existing_lease = redis.call('ZSCORE', lease_key, lease_id)
end

-- Idempotency: if this request already has a wallet reservation or an active lease,
-- return ok without deducting TPM or pending a second time.
if existing_p ~= false or existing_lease ~= false then
  if check_conc == 1 and existing_lease ~= false then
    redis.call('ZADD', lease_key, 'XX', now_ms + lease_ttl_ms, lease_id)
    redis.call('PEXPIRE', lease_key, math.max(lease_ttl_ms * 2, 60000))
  end
  return {'ok', 'idempotent'}
end

-- Step 1: concurrency check.
if check_conc == 1 then
  if max_conc == nil or max_conc <= 0 then
    return {'reject', 'consumer_concurrency', 0}
  end
  if redis.call('ZCARD', lease_key) >= max_conc then
    return {'reject', 'consumer_concurrency', 0}
  end
end

-- Step 2: TPM token bucket check (read-only until all checks succeed).
local new_tokens = nil
if tpm ~= nil and tpm > 0 and est_tokens > 0 then
  if est_tokens > tpm then
    return {'reject', 'tpm_exceeded', 60000}
  end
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
  if cur_tokens < est_tokens then
    local deficit = est_tokens - cur_tokens
    local wait_ms = math.ceil((deficit * 60000.0) / tpm)
    if wait_ms < 1 then
      wait_ms = 1
    end
    return {'reject', 'tpm_exceeded', wait_ms}
  end
  new_tokens = cur_tokens - est_tokens
end

-- Step 3: wallet balance reservation check (read-only until all checks succeed).
local cur_pending = 0
if reserve > 0 then
  local raw_pending = redis.call('HGET', wal_key, 'pending')
  if raw_pending ~= false then
    cur_pending = tonumber(raw_pending)
  end
  if cur_pending > MAX_SAFE - reserve then
    return {'err', 'pending_overflow'}
  end
  if enforce_balance == 1 then
    local raw_balance = redis.call('HGET', wal_key, 'balance')
    if raw_balance == false then
      return {'need_load'}
    end
    local balance = tonumber(raw_balance)
    if balance - cur_pending < reserve then
      return {'reject', 'insufficient_balance', 0}
    end
  end
end

-- All checks passed: commit mutations atomically.
if check_conc == 1 then
  redis.call('ZADD', lease_key, now_ms + lease_ttl_ms, lease_id)
  redis.call('PEXPIRE', lease_key, math.max(lease_ttl_ms * 2, 60000))
end

if new_tokens ~= nil then
  redis.call('HSET', rl_key, 'tokens', string.format('%.6f', new_tokens), 'ts', string.format('%.0f', now_ms))
  redis.call('PEXPIRE', rl_key, 120000)
end

if reserve > 0 then
  local next_pending = cur_pending + reserve
  redis.call('HSET', wal_key,
    p_field, 'reserved:' .. string.format('%.0f', reserve),
    'pending', string.format('%.0f', next_pending)
  )
end

return {'ok', 'admitted'}
