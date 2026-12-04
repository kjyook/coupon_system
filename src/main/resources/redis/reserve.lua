-- An event is published only after its initial stock has been durably prepared.
local config = redis.call('HMGET', KEYS[1], 'open', 'start', 'finish', 'remaining')
if config[1] ~= '1' then return 'MISSING' end
local clock = redis.call('TIME')
local now = tonumber(clock[1]) * 1000 + math.floor(tonumber(clock[2]) / 1000)
if now < tonumber(config[2]) or now >= tonumber(config[3]) then return 'PERIOD' end
if redis.call('HEXISTS', KEYS[2], ARGV[1]) == 1 then return 'DUPLICATE' end
if tonumber(config[4]) <= 0 then return 'EXHAUSTED' end
redis.call('XADD', KEYS[3], '*', 'couponId', ARGV[2], 'userId', ARGV[1],
           'allocationId', ARGV[3], 'allocatedAt', tostring(now))
redis.call('HINCRBY', KEYS[1], 'remaining', -1)
redis.call('HSET', KEYS[2], ARGV[1], ARGV[3])
return 'OK'
