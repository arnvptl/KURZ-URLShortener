# ADR 0001: Atomic Redis Lua Rate Limiter

- **Status:** Accepted
- **Date:** 2027-01-01

## Context

The API runs as 3 stateless replicas behind NGINX and must enforce per-route rate limits shared by
all replicas. The hot path is `GET /{code}` (redirects; load gates up to 10,000 rps);
`POST /api/v1/shorten` is the write path that creates codes, aliases and TTLs. Every limiter
decision must be globally consistent across replicas, atomic under concurrency, cheap (one Redis
round trip), resilient to Redis failures with an explicit per-route policy, and observable via
Prometheus.

The limiter supports two algorithms, selectable per route:

- `token_bucket` — burst capacity plus continuous refill.
- `sliding_window_counter` — a weighted two-window approximation of a sliding window.

Redis 7 is the shared store for limiter state. It may be slow or unavailable, and the system must
not silently fall back to unmetered behaviour on the write path.

## Decision

### One atomic Lua script per decision (EVALSHA first)

- Each limit check executes entirely inside a pre-loaded Redis Lua script (`token_bucket.lua`,
  `sliding_window.lua`). The Go wrapper caches each script's SHA-1 and calls `EVALSHA`. On a
  `NOSCRIPT` reply (Redis restarted, flushed, or failed over without the script cache) it falls
  back to `EVAL` with the full source, which also repopulates the cache so subsequent calls use
  `EVALSHA` again.
- No limit is ever enforced with a separate `GET` followed by `INCR` or `SET`. Read-modify-write
  outside Lua is a race: two concurrent requests can read the same count or token balance and both
  be allowed, overshooting the limit. It also costs two round trips with a failure window between
  them. Inside Lua, the read, integer arithmetic, write and TTL update run as a single atomic Redis
  operation, so no other request can interleave between the check and the state update.
- Both scripts obtain the current time from Redis server `TIME` inside the script rather than
  trusting a timestamp supplied by an API replica. All 3 replicas therefore share one clock, so
  refill and window-boundary math cannot drift with replica clock skew.

### Algorithms

- **`token_bucket`** (used on `GET /{code}`): the bucket holds up to `burst` tokens and refills at
  the configured rate; each allowed request consumes one token. Token balances are stored as
  integer milli-tokens so refill per elapsed millisecond stays integral, and all arithmetic is
  integer-only to avoid floating-point rounding drift at high request rates. The script returns
  allowed/denied plus remaining tokens and the time until the next request would be allowed.
- **`sliding_window_counter`** (used on `POST /api/v1/shorten`): two counters per subject, the
  current window and the previous window. The estimated count is
  `current + previous * weight`, where `weight` is the remaining fraction of the current window
  scaled by the window length in milliseconds so the comparison stays in integer arithmetic. A
  request is allowed only when the weighted estimate is below the limit; the current counter is
  then incremented. This avoids the 2x boundary burst of a naive fixed window, at the cost of being
  an approximation: it assumes the previous window's requests were spread evenly across it.
- Both scripts return the same four-field reply (`allowed`, `remaining`, `reset_unix_s`,
  `retry_after_ms`); the configured limit is added from the route config, so headers, error
  handling and metrics do not depend on which algorithm a route uses.

### Keying, hash tags and TTLs

- A limit is keyed by route and subject. For the public routes the subject is the caller identity
  (the client IP as seen by the API; `X-Real-IP` is honoured only when `TRUST_PROXY_HEADERS=true`).
  The key embeds a Redis Cluster hash tag around that pair and appends the algorithm suffix:
  `rl:{<route>:<subject>}:tb` for the token bucket and `rl:{<route>:<subject>}:sw` for the
  sliding-window base key, e.g. `rl:{redirect:203.0.113.10}:tb`. The subject is
  `url.QueryEscape`d so it cannot contain braces or whitespace, and subjects longer than 128
  bytes are replaced by a SHA-256 hash so keys stay bounded.
- `sliding_window_counter` reads and writes two keys (current and previous window). Each script
  invocation receives the single `:sw` base key and derives the window keys from it inside Lua by
  appending `:<windowIndex>` and `:<windowIndex-1>`. Both derived keys keep the
  `{route:subject}` hash tag, so they always hash to the same Redis Cluster slot and the
  multi-key script is cluster-safe without declaring multiple keys.
- Keys carry finite TTLs so idle subjects do not accumulate memory. Sliding-window keys live long
  enough to serve as the previous-window input and then expire. For the token bucket, an expired
  key is indistinguishable from a fresh, full bucket, which is exactly the state an idle bucket
  refills to, so expiry never loosens the limit.

### Per-route failure policy

When a limiter call cannot be evaluated (Redis error, timeout, or breaker open), the route's
configured policy decides the outcome:

- **`GET /{code}` — `token_bucket` + `fail_open`**: the redirect is served even though it could
  not be counted. Redirect availability is preferred over strict metering.
- **`POST /api/v1/shorten` — `sliding_window_counter` + `fail_closed`**: the request is rejected
  with a structured `503` JSON error. Writes are never admitted unmetered.

### Circuit breaker

The limiter in each API replica is guarded by one circuit breaker shared across routes (Redis is
the shared dependency; failure policy, algorithm and key namespace stay per route):

- A Redis call counts as a failure on a Redis error, a reply that does not match the script
  contract, or when the call exceeds the **50 ms** per-call timeout (the call's context deadline is
  capped at 50 ms).
- After **5 consecutive failures** the breaker opens. While open, limiter calls short-circuit
  without touching Redis and the route's failure policy applies immediately.
- Open time backs off exponentially: starting at **250 ms, doubling per failed reopen, capped at
  8 s, with ±20% jitter** so replicas do not probe in lockstep.
- When the backoff elapses the breaker goes **half-open** and admits a **single probe** request
  (other concurrent calls are degraded immediately without touching Redis). If the probe succeeds
  the breaker closes and the failure count resets; if it fails the breaker reopens with the next
  doubled, jittered backoff.
- Client cancellations do not trip the breaker. If the caller disconnects (request context
  canceled), the request is still answered by the route's failure policy, but the breaker records a
  neutral result: it neither counts as a failure nor releases the probe slot, and stale outcomes
  from calls that started before the breaker opened are ignored.

### Response contract

- Every limiter-evaluated response (including degraded ones) carries `X-RateLimit-Limit`,
  `X-RateLimit-Remaining` and `X-RateLimit-Reset` (Unix seconds at which the limit resets). A
  degraded `fail_open` response advertises a full allowance (`Remaining = Limit`).
- A denied request returns `429` with a structured JSON body (`{"error":{"code":"rate_limited",...}}`)
  and `Retry-After` in whole seconds (rounded up from the script's millisecond hint, minimum 1).
- A fail-closed rejection returns `503` with a structured JSON body (`rate_limiter_unavailable`) and
  `Retry-After` in whole seconds (until the breaker will probe again, minimum 1). No request bodies
  or stack traces are logged on these paths.

### Observability

- `rate_limit_exceeded_total{route,algorithm}` increments on every denied request.
- `limiter_degraded_total{route,policy}` increments when a failure policy (not Redis) produced the
  decision, i.e. the limiter was bypassed or rejected due to Redis being unavailable.
- `redis_circuit_breaker_state{route}` is a gauge exported on `GET /metrics` with values `0`
  (closed), `1` (open), `2` (half-open). It reports the breaker's state at scrape time so closed,
  open and probing can be told apart on dashboards and alerts.

## Consequences

### Positive

- Limits are exact across all 3 replicas under concurrency: one atomic Redis operation per
  decision, one shared clock (`TIME`), integer arithmetic.
- One Redis round trip per decision on the hot path, using `EVALSHA` after startup pre-loading.
- Failure behaviour is explicit and route-appropriate: redirects stay available, writes stay
  protected.
- The breaker stops hammering a failing Redis and recovers with bounded, jittered probing.
- Hash tags make the two-key sliding-window script cluster-safe; TTLs bound key growth.

### Negative

- `fail_open` can over-admit during a Redis outage: redirect traffic temporarily exceeds its
  configured limit. This is the deliberate price of keeping redirects available.
- `fail_closed` rejects legitimate writes with `503` while Redis is unavailable or the breaker is
  open. This is the deliberate price of preventing unmetered abuse during an outage.
- The sliding-window counter is an approximation, not an exact log of requests in the last
  window; a burst late in the previous window is still partly counted through its weight.
- Circuit breaker state is per API replica: one replica can be open while another is still closed.
- The Lua scripts, header logic and breaker are bespoke code that must be maintained and tested,
  and changes to key or TTL layout must preserve the single-slot hash-tag invariant.

## Alternatives considered

- **Client-side `GET` then `INCR` (or `INCR` + `EXPIRE`)**: rejected; non-atomic (overshoot under
  concurrency), multiple round trips, and a race on TTL setup. Rejected: every limit decision must
  be a single atomic Redis operation.
- **Redis transactions (`WATCH`/`MULTI`/`EXEC`)**: atomic, but requires optimistic retry loops
  under contention and more round trips; strictly worse than a single script for this pattern.
- **In-process per-replica buckets**: no shared state; the effective limit becomes 3x the
  configured value and resets on deploy. Rejected.
- **Fixed window counter**: simplest, but allows up to 2x the limit across a window boundary.
  Rejected in favour of the weighted two-window approximation.
- **Sliding-window log (sorted set per subject)**: exact, but memory and CPU grow with the limit,
  which is in the tens of thousands for the redirect route. Rejected.
- **Floating-point token math**: simpler, but accumulates rounding drift; integer milli-tokens
  keep refill exact.
- **Client-supplied timestamps**: rejected; replica clock skew would make replicas disagree about
  refill and window boundaries. Redis `TIME` gives one shared clock.
- **Uniform 503 on any limiter failure**: simpler, but turns a Redis blip into a redirect outage.
  Rejected in favour of per-route policies.

## Verification / Evidence

- **Unit and concurrency tests (executed):** `go test ./internal/limiter/` verifies the EVALSHA →
  EVAL-on-NOSCRIPT fallback, key/hash-tag invariants (`internal/limiter/keys_test.go`), breaker
  state machine and failure policies, header contract and a 50-goroutine EVALSHA/EVAL fallback
  race against an in-process fake `ScriptRunner`. `internal/breaker` and `internal/app` tests cover
  the breaker transitions and the 429/503 response contract. Run them with `go test ./...`; the
  race detector needs `go test -race ./...` on a machine with a C toolchain.
- **Live Redis contention tests (run when Redis is available):**
  `internal/limiter/live_test.go` runs the real Lua scripts against Redis 7 when
  `REDIS_TEST_ADDR` is set. It covers the real `NOSCRIPT` fallback after `SCRIPT FLUSH`, a
  50-goroutine token-bucket race across two `Limiter` instances (two Redis clients, standing in for
  two API replicas) asserting exactly `Burst` admissions, the equivalent 100-attempt sliding-window
  race asserting exactly `Limit` admissions, and token refill over time. Command:
  `REDIS_TEST_ADDR=127.0.0.1:6379 go test -race -v -run TestLive ./internal/limiter/`.
- **Load gates (once the stack is running):** `loadtest/smoke.js`, `loadtest/stable.js` and
  `loadtest/stress.js` exercise the limiter end to end through NGINX with compose-raised redirect
  limits; teardown reports the `rate_limit_exceeded_total` delta and the run's `http_req_failed`
  threshold catches unexpected 429/503 responses. Benchmark numbers are not yet captured; see
  `docs/BENCHMARKS.md` (tables pending capture).
