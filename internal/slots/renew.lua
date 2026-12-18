-- KEYS[1]: slot ZSET. ARGV[1]: lease in ms. ARGV[2]: token.
-- Extends the token's expiry to now + lease only if it is still held (its
-- score is in the future). Returns 1 when renewed, 0 when it is gone.
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local score = redis.call('ZSCORE', KEYS[1], ARGV[2])
if not score or tonumber(score) <= now then
  return 0
end
redis.call('ZADD', KEYS[1], 'XX', now + tonumber(ARGV[1]), ARGV[2])
redis.call('PEXPIRE', KEYS[1], tonumber(ARGV[1]) * 2)
return 1
