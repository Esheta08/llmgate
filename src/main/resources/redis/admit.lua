-- Request bucket: take 1, or say how long to wait.
-- KEYS: bucket.  ARGV: capacity (also the refill per minute).  Returns {allowed, remaining, retryMs}.
-- Redis runs a script atomically, so concurrent requests on any number of gateways can't both take the last token.
local cap = tonumber(ARGV[1])
local rate = cap / 60000
local time = redis.call('TIME') -- Redis's clock, so gateways with skewed clocks still agree
local now = time[1] * 1000 + math.floor(time[2] / 1000)
local b = redis.call('HMGET', KEYS[1], 't', 'at')
local t = math.min(cap, (tonumber(b[1]) or cap) + math.max(0, now - (tonumber(b[2]) or now)) * rate)
local ok = t >= 1
if ok then t = t - 1 end
redis.call('HSET', KEYS[1], 't', tostring(t), 'at', string.format('%.0f', now))
redis.call('PEXPIRE', KEYS[1], 120000) -- untouched for 2 minutes = full again
return { ok and 1 or 0, math.floor(t), ok and 0 or math.ceil((1 - t) / rate) }
