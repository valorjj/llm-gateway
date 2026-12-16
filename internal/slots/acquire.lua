-- KEYS[i]: slot ZSET of candidate i.
-- ARGV[1]: lease in ms. ARGV[2]: token. Then (tier, limit) pairs, one per KEY.
-- Returns the 1-based index of the chosen candidate, or 0 when none has room.
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local best, bestTier, bestFree = 0, 0, 0
for i = 1, #KEYS do
  local tier = tonumber(ARGV[1 + 2 * i])
  local limit = tonumber(ARGV[2 + 2 * i])
  redis.call('ZREMRANGEBYSCORE', KEYS[i], '-inf', now)
  local free = limit - redis.call('ZCARD', KEYS[i])
  if free > 0 and (best == 0 or tier < bestTier or (tier == bestTier and free > bestFree)) then
    best, bestTier, bestFree = i, tier, free
  end
end
if best == 0 then
  return 0
end
redis.call('ZADD', KEYS[best], now + tonumber(ARGV[1]), ARGV[2])
-- Keep the key from outliving its leases if the backend is retired.
redis.call('PEXPIRE', KEYS[best], tonumber(ARGV[1]) * 2)
return best
