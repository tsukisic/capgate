-- advance_watermark.lua atomically advances one or more monotonic entitlement
-- watermarks (never regressing an existing higher watermark) with retention >= L2 TTL,
-- and deletes stale target cache keys whose stored version/entitlement_epoch is
-- strictly below the effective watermark (never issuing a bare DEL without a watermark).
--
-- KEYS[1..wm_count]: watermark keys (ent:wm:consumer:{cid}, ent:wm:plan:{plan_id}, ent:wm:key:{sha256})
-- KEYS[wm_count+1..#KEYS]: optional target cache keys to evict if stale (ent:{cid}, key:{sha256})
-- ARGV[1]: wm_count (number of watermark keys at the head of KEYS)
-- ARGV[2]: incoming_epoch (int64)
-- ARGV[3]: watermark_ttl_ms (int64, >= L2 TTL)
--
-- Returns: {advanced_count, deleted_count, effective_watermark}

local wm_count = tonumber(ARGV[1])
local incoming_epoch = tonumber(ARGV[2])
local wm_ttl_ms = tonumber(ARGV[3])

if wm_count == nil or wm_count < 1 or wm_count > #KEYS or incoming_epoch == nil or wm_ttl_ms == nil or wm_ttl_ms <= 0 then
  return {0, 0, 0}
end

local advanced = 0
local effective_wm = incoming_epoch

for i = 1, wm_count do
  local wm_key = KEYS[i]
  local cur_raw = redis.call('GET', wm_key)
  local cur = tonumber(cur_raw) or 0
  if incoming_epoch > cur then
    redis.call('SET', wm_key, tostring(incoming_epoch), 'PX', wm_ttl_ms)
    advanced = advanced + 1
  else
    -- Never regress watermark; still ensure retention covers at least wm_ttl_ms.
    local cur_ttl = redis.call('PTTL', wm_key)
    if cur_ttl >= 0 and cur_ttl < wm_ttl_ms then
      redis.call('PEXPIRE', wm_key, wm_ttl_ms)
    end
    if cur > effective_wm then
      effective_wm = cur
    end
  end
end

local deleted = 0
for i = wm_count + 1, #KEYS do
  local cache_key = KEYS[i]
  local val = redis.call('GET', cache_key)
  if val and val ~= 'none' then
    local ok, parsed = pcall(cjson.decode, val)
    local cached_ver = nil
    if ok and type(parsed) == 'table' then
      if parsed['version'] ~= nil then
        cached_ver = tonumber(parsed['version'])
      elseif parsed['entitlement_epoch'] ~= nil then
        cached_ver = tonumber(parsed['entitlement_epoch'])
      end
    end
    if cached_ver == nil or cached_ver < effective_wm then
      redis.call('DEL', cache_key)
      deleted = deleted + 1
    end
  end
end

return {advanced, deleted, effective_wm}
