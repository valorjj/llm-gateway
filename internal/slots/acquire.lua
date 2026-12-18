-- KEYS[1..N]:   slot ZSETs of the candidates (SlotKey).
-- KEYS[N+1..2N]: load hashes of the same candidates, same order (LoadKey).
-- ARGV[1] lease in ms, ARGV[2] token, ARGV[3] mode (0 slots, 1 score),
-- ARGV[4..6] weights a, b, c, then (tier, limit) pairs from ARGV[7], one per candidate.
-- Returns {index, scored}: 1-based index of the chosen candidate (0 = none has
-- room) and 1 when the choice was made by score, 0 when by free slots.
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local n = #KEYS / 2
local mode = tonumber(ARGV[3])
local wa, wb, wc = tonumber(ARGV[4]), tonumber(ARGV[5]), tonumber(ARGV[6])

local tiers, limits, frees, useds = {}, {}, {}, {}
local minTier = nil
for i = 1, n do
  tiers[i] = tonumber(ARGV[5 + 2 * i])
  limits[i] = tonumber(ARGV[6 + 2 * i])
  redis.call('ZREMRANGEBYSCORE', KEYS[i], '-inf', now)
  useds[i] = redis.call('ZCARD', KEYS[i])
  frees[i] = limits[i] - useds[i]
  if frees[i] > 0 and (minTier == nil or tiers[i] < minTier) then
    minTier = tiers[i]
  end
end
if minTier == nil then
  return {0, 0}
end

-- finite number or nil
local function num(v)
  if not v then return nil end
  local x = tonumber(v)
  if x == nil or x ~= x or x == math.huge or x == -math.huge then return nil end
  return x
end

-- Returns waiting, kv, used snapshot for candidate i, or nil when the metrics
-- are missing, malformed, out of range or stale (contract: internal/slots/load.go).
local function load(i)
  local h = redis.call('HMGET', KEYS[n + i], 'waiting', 'kv', 'used', 'at', 'max_age')
  local waiting, kv, used, at, maxAge = num(h[1]), num(h[2]), num(h[3]), num(h[4]), num(h[5])
  if waiting == nil or kv == nil or used == nil or at == nil or maxAge == nil then return nil end
  if waiting < 0 or used < 0 or maxAge <= 0 then return nil end
  if at > now or now - at > maxAge then return nil end
  if kv < 0 then kv = 0 elseif kv > 1 then kv = 1 end
  return waiting, kv, used
end

local best, bestFree, bestScore = 0, 0, 0
local scored = 0
local useScore = (mode == 1)
local waitings, kvs, snaps = {}, {}, {}
if useScore then
  for i = 1, n do
    if frees[i] > 0 and tiers[i] == minTier then
      local w, k, u = load(i)
      if w == nil then
        useScore = false
        break
      end
      waitings[i], kvs[i], snaps[i] = w, k, u
    end
  end
end

if useScore then
  scored = 1
  for i = 1, n do
    if frees[i] > 0 and tiers[i] == minTier then
      -- Requests sent since the snapshot are not in "waiting" yet.
      local west = waitings[i] + math.max(0, useds[i] - snaps[i])
      local q = math.min(1, west / limits[i])
      local score = wa * frees[i] / limits[i] + wb * (1 - q) + wc * (1 - kvs[i])
      if best == 0 or score > bestScore + 1e-9 then
        best, bestScore = i, score
      end
    end
  end
else
  for i = 1, n do
    if frees[i] > 0 and tiers[i] == minTier and (best == 0 or frees[i] > bestFree) then
      best, bestFree = i, frees[i]
    end
  end
end

redis.call('ZADD', KEYS[best], now + tonumber(ARGV[1]), ARGV[2])
-- Keep the key from outliving its leases if the backend is retired.
redis.call('PEXPIRE', KEYS[best], tonumber(ARGV[1]) * 2)
return {best, scored}
