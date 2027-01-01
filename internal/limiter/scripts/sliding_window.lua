-- sliding_window.lua
--
-- Atomic weighted two-window (sliding window counter) rate limiter.
--
-- KEYS[1] = base key containing the Redis Cluster hash tag,
--           e.g. rl:{shorten:203.0.113.7}:sw
-- ARGV[1] = window duration in milliseconds (>= 1)
-- ARGV[2] = request limit per window (>= 1)
-- ARGV[3] = cost of this request (>= 1; the middleware uses 1)
--
-- The script derives the current and previous window keys from KEYS[1] and
-- the Redis server clock:
--   <base>:<windowIndex>       requests admitted in the current window
--   <base>:<windowIndex - 1>   requests admitted in the previous window
-- Both keys carry the same "{route:subject}" hash tag, so they always map to
-- the same Redis Cluster slot. The clock is Redis server TIME, so no replica
-- clock skew is involved and only one round trip is required.
--
-- Weighted estimate, scaled by window_ms to stay in exact integer arithmetic:
--   estimate * W = prev * (W - elapsed) + curr * W
-- A request is admitted when estimate + cost <= limit. Only admitted requests
-- are counted, so under contention at most `limit` requests can pass per
-- fresh window regardless of how many clients race.
--
-- Returns { allowed, remaining, reset_unix_s, retry_after_ms } where:
--   allowed        1 if admitted, 0 otherwise
--   remaining      whole requests still available right now (floor, >= 0)
--   reset_unix_s   Unix second at which the current window ends
--   retry_after_ms minimum milliseconds until a request of this cost fits
--                  under the weighted estimate (0 when allowed)

local base = KEYS[1]
local window_ms = tonumber(ARGV[1])
local limit = tonumber(ARGV[2])
local cost = tonumber(ARGV[3])

local t = redis.call('TIME')
local now_ms = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)

local window_index = math.floor(now_ms / window_ms)
local elapsed = now_ms - window_index * window_ms
local cur_key = base .. ':' .. window_index
local prev_key = base .. ':' .. (window_index - 1)

local prev = tonumber(redis.call('GET', prev_key) or '0')
local curr = tonumber(redis.call('GET', cur_key) or '0')

local est_num = prev * (window_ms - elapsed) + curr * window_ms
local cost_num = cost * window_ms
local limit_num = limit * window_ms

local allowed = 0
local retry_ms = 0

if est_num + cost_num <= limit_num then
  allowed = 1
  curr = curr + cost
  redis.call('INCRBY', cur_key, cost)
  -- The key is read as "previous" during the whole next window, so keep it
  -- for two windows plus a one second safety margin.
  redis.call('PEXPIRE', cur_key, 2 * window_ms + 1000)
else
  -- Time until a request of this cost would be admitted.
  --
  -- Phase 1: still inside the current window. At t ms from now the previous
  -- window's weight shrinks linearly while the current count is fixed:
  --   prev * (W - elapsed - t) + (curr + cost) * W <= limit * W
  --   t >= (prev * (W - elapsed) + (curr + cost - limit) * W) / prev
  -- Phase 2: after the window rolls over, the old curr becomes prev:
  --   curr * (W - u) + cost * W <= limit * W  =>  u >= W * (curr + cost - limit) / curr
  local solved = false
  if prev > 0 then
    local numer = prev * (window_ms - elapsed) + (curr + cost - limit) * window_ms
    if numer <= 0 then
      retry_ms = 1
      solved = true
    else
      local t_needed = math.ceil(numer / prev)
      if t_needed <= window_ms - elapsed then
        retry_ms = t_needed
        solved = true
      end
    end
  end
  if not solved then
    local u_needed = 0
    if curr > 0 then
      local numer2 = (curr + cost - limit) * window_ms
      if numer2 > 0 then
        u_needed = math.ceil(numer2 / curr)
      end
    end
    retry_ms = (window_ms - elapsed) + u_needed
  end
  if retry_ms < 1 then retry_ms = 1 end
end

local after_num = est_num
if allowed == 1 then
  after_num = est_num + cost_num
end
local remaining = math.floor((limit_num - after_num) / window_ms)
if remaining < 0 then remaining = 0 end
if remaining > limit then remaining = limit end

local reset_unix = math.ceil(((window_index + 1) * window_ms) / 1000)

return { allowed, remaining, reset_unix, retry_ms }
