-- Before a model call: take the estimated tokens from the bucket and hold the estimated cost against the budget.
-- Either both happen or neither.
-- KEYS: token bucket, spent this month, holds (sorted set: "id|amount" by expiry time), sum of the holds.
--   The sum is kept separately so the check costs the same with 1 or 1,000 requests in progress.
-- ARGV: tpm (-1 = none), tokens, budget (-1 = none), hold, hold id, hold lifetime ms.  Money in nano-USD (integers).
-- Returns {0, tokensLeft} ok | {1, tokensLeft, retryMs} rate limited | {2, committed} over budget | {3} spent unknown: seed it
local time = redis.call('TIME')
local now = time[1] * 1000 + math.floor(time[2] / 1000)
local tpm, tokens = tonumber(ARGV[1]), tonumber(ARGV[2])
local budget, hold = tonumber(ARGV[3]), tonumber(ARGV[4])
local budgeted = budget >= 0 and hold > 0

if budgeted then
    local spent = redis.call('GET', KEYS[2])
    if not spent then return { 3 } end
    -- Holds whose gateway died before settling them.
    for _, dead in ipairs(redis.call('ZRANGEBYSCORE', KEYS[3], '-inf', string.format('%.0f', now), 'LIMIT', 0, 100)) do
        redis.call('ZREM', KEYS[3], dead)
        redis.call('DECRBY', KEYS[4], string.match(dead, '|(%d+)$'))
    end
    local held = 0
    if redis.call('ZCARD', KEYS[3]) == 0 then
        redis.call('DEL', KEYS[4]) -- no holds, so whatever the sum says is a leftover
    else
        held = math.max(0, tonumber(redis.call('GET', KEYS[4]) or 0))
    end
    local committed = tonumber(spent) + held
    if committed + hold > budget then return { 2, committed } end
end

local left = -1
if tpm >= 0 then
    local rate = tpm / 60000
    local b = redis.call('HMGET', KEYS[1], 't', 'at')
    local t = math.min(tpm, (tonumber(b[1]) or tpm) + math.max(0, now - (tonumber(b[2]) or now)) * rate)
    if t < tokens then return { 1, math.max(0, math.floor(t)), math.ceil((tokens - t) / rate) } end
    t = t - tokens
    redis.call('HSET', KEYS[1], 't', tostring(t), 'at', string.format('%.0f', now))
    redis.call('PEXPIRE', KEYS[1], math.ceil((tpm - t) / rate) + 60000)
    left = math.max(0, math.floor(t))
end

if budgeted then
    redis.call('ZADD', KEYS[3], string.format('%.0f', now + tonumber(ARGV[6])), ARGV[5] .. '|' .. ARGV[4])
    redis.call('INCRBY', KEYS[4], ARGV[4])
    redis.call('PEXPIRE', KEYS[3], ARGV[6])
    redis.call('PEXPIRE', KEYS[4], ARGV[6])
end
return { 0, left }
