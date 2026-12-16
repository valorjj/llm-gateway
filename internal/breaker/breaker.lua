-- KEYS[1]: fail counter, KEYS[2]: open flag.
-- ARGV: failures threshold, open_for ms, window ms.
-- Returns 1 when this failure opened the circuit.
local n = redis.call('INCR', KEYS[1])
redis.call('PEXPIRE', KEYS[1], tonumber(ARGV[3]))
if n >= tonumber(ARGV[1]) then
  redis.call('SET', KEYS[2], '1', 'PX', tonumber(ARGV[2]))
  redis.call('DEL', KEYS[1])
  return 1
end
return 0
