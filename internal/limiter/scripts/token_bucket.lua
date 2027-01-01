-- token_bucket.lua
--
-- Atomic token bucket with burst capacity and continuous refill.
--
-- KEYS[1] = state key (Redis hash), e.g. rl:{redirect:203.0.113.7}:tb
-- ARGV[1] = capacity (burst, whole tokens, >= 1)
-- ARGV[2] = refill rate (tokens per second, > 0)
-- ARGV[3] = cost of this request (whole tokens, >= 1; the middleware uses 1)
--
-- Returns { allowed, remaining, reset_unix_s, retry_after_ms } where:
--   allowed       1 if the request is admitted, 0 otherwise
--   remaining     whole tokens left after this request (floor)
--   reset_unix_s  Unix second at which the bucket will be full again
--   retry_after_ms milliseconds until a request of this cost would be admitted (0 if allowed)
--
-- The clock is Redis server TIME, so every API replica shares one time source.
-- State is kept in integer milli-tokens so no floating-point drift accumulates.
-- The key expires once the bucket would be full again, so expiry is equivalent
-- to a fresh, full bucket and idle keys do not consume memory.

local key = KEYS[1]
local capacity = tonumber(ARGV[1])
local rate = tonumber(ARGV[2])
local cost = tonumber(ARGV[3])

local cap_milli = capacity * 1000
local cost_milli = cost * 1000

local t = redis.call('TIME')
local now_ms = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)

local state = redis.call('HMGET', key, 'tokens', 'ts')
local tokens_milli
local last_ms
if state[1] == false or state[2] == false then
  tokens_milli = cap_milli
  last_ms = now_ms
else
  tokens_milli = tonumber(state[1])
  last_ms = tonumber(state[2])
end

local elapsed = now_ms - last_ms
if elapsed < 0 then elapsed = 0 end

-- elapsed_ms * (tokens/second) == milli-tokens added, because
-- (ms / 1000) * rate * 1000 == ms * rate.
local added = elapsed * rate
if added > cap_milli then added = cap_milli end
tokens_milli = tokens_milli + added
if tokens_milli > cap_milli then tokens_milli = cap_milli end

local allowed = 0
local retry_ms = 0
if tokens_milli >= cost_milli then
  allowed = 1
  tokens_milli = tokens_milli - cost_milli
else
  local deficit = cost_milli - tokens_milli
  retry_ms = math.ceil(deficit / rate)
  if retry_ms < 1 then retry_ms = 1 end
end

local remaining = math.floor(tokens_milli / 1000)
local refill_to_full_ms = math.ceil((cap_milli - tokens_milli) / rate)
if refill_to_full_ms < 0 then refill_to_full_ms = 0 end
local reset_unix = math.ceil((now_ms + refill_to_full_ms) / 1000)

local ttl_ms = refill_to_full_ms + 1000
if ttl_ms < 1000 then ttl_ms = 1000 end

redis.call('HSET', key, 'tokens', tokens_milli, 'ts', now_ms)
redis.call('PEXPIRE', key, ttl_ms)

return { allowed, remaining, reset_unix, retry_ms }
