-- Token bucket: one request costs one token; tokens refill at a steady rate up
-- to a cap (the burst). Redis runs a script to completion before serving any
-- other command, so the read, the refill and the write below are atomic: two
-- API instances can never both spend the same last token.
--
-- KEYS[1]  the bucket: a hash {tokens, ts}
-- ARGV[1]  refill rate, tokens per second
-- ARGV[2]  burst: the bucket's capacity
--
-- Returns {allowed (1|0), seconds until a token is available, tokens left},
-- the two numbers as strings: Redis would truncate a Lua float to an integer.

local rate  = tonumber(ARGV[1])
local burst = tonumber(ARGV[2])

-- Redis's clock, not the caller's: every API instance shares it.
local t   = redis.call('TIME')
local now = tonumber(t[1]) + tonumber(t[2]) / 1000000

local state  = redis.call('HMGET', KEYS[1], 'tokens', 'ts')
local tokens = tonumber(state[1])
local ts     = tonumber(state[2])
if tokens == nil or ts == nil then
  tokens, ts = burst, now -- a new (or expired) bucket starts full
end

-- Refill for the time since the last request, never above the cap.
tokens = math.min(burst, tokens + math.max(0, now - ts) * rate)

local allowed, wait = 0, 0
if tokens >= 1 then
  allowed, tokens = 1, tokens - 1
else
  wait = (1 - tokens) / rate
end

redis.call('HSET', KEYS[1], 'tokens', tostring(tokens), 'ts', tostring(now))
-- After this long idle the bucket would be full anyway, which is exactly what
-- a missing key means, so let Redis delete it.
redis.call('PEXPIRE', KEYS[1], math.ceil(burst / rate * 1000) + 1000)

return {allowed, tostring(wait), tostring(tokens)}
