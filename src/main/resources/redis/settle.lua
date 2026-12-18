-- After a model call: swap the estimates for what was really used.
-- KEYS: token bucket, spent this month, holds, sum of the holds.
-- ARGV: tpm (-1 = none), tokens to give back (negative = used more than estimated), hold id, real cost, hold (both in nano-USD).
-- The bucket may go below zero: a long answer is paid for by waiting longer afterwards.
local tpm = tonumber(ARGV[1])
if tpm >= 0 then
    local time = redis.call('TIME')
    local now = time[1] * 1000 + math.floor(time[2] / 1000)
    local rate = tpm / 60000
    local b = redis.call('HMGET', KEYS[1], 't', 'at')
    local t = math.min(tpm, (tonumber(b[1]) or tpm) + math.max(0, now - (tonumber(b[2]) or now)) * rate)
    t = math.min(tpm, t + tonumber(ARGV[2]))
    redis.call('HSET', KEYS[1], 't', tostring(t), 'at', string.format('%.0f', now))
    redis.call('PEXPIRE', KEYS[1], math.ceil((tpm - t) / rate) + 60000)
end
-- Only if the hold is still there: an expired one has already been taken off the sum.
if redis.call('ZREM', KEYS[3], ARGV[3] .. '|' .. ARGV[5]) == 1 then redis.call('DECRBY', KEYS[4], ARGV[5]) end
if redis.call('EXISTS', KEYS[2]) == 1 then redis.call('INCRBY', KEYS[2], ARGV[4]) end
return { 0 }
