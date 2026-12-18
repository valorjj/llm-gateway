-- KEYS[1]: slot ZSET of the backend. KEYS[2]: load hash of the backend.
-- ARGV[1]: waiting (integer >= 0). ARGV[2]: kv (float in [0,1]). ARGV[3]: max_age in ms (> 0).
-- Writes the load snapshot of load.go in one step and returns the stored "used".
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', now)
local used = redis.call('ZCARD', KEYS[1])
redis.call('HSET', KEYS[2], 'waiting', ARGV[1], 'kv', ARGV[2], 'used', used, 'at', now, 'max_age', ARGV[3])
redis.call('PEXPIRE', KEYS[2], tonumber(ARGV[3]))
return used
