-- KEYS[1]=stream ARGV[1]=group ARGV[2]=consumer ARGV[3]=stream id
-- Refreshes idle time only if this consumer still owns the entry.
-- Returns 1 if owned (idle reset), 0 otherwise.
local p = redis.call('XPENDING', KEYS[1], ARGV[1], ARGV[3], ARGV[3], 1)
if #p == 0 then return 0 end
if p[1][2] ~= ARGV[2] then return 0 end
redis.call('XCLAIM', KEYS[1], ARGV[1], ARGV[2], 0, ARGV[3], 'JUSTID')
return 1
