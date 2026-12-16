-- KEYS[1]=stream ARGV[1]=group ARGV[2]=consumer
-- Deletes the consumer only when it has no pending entries. Returns 1 if deleted.
local p = redis.call('XPENDING', KEYS[1], ARGV[1], '-', '+', 1, ARGV[2])
if #p > 0 then return 0 end
redis.call('XGROUP', 'DELCONSUMER', KEYS[1], ARGV[1], ARGV[2])
return 1
