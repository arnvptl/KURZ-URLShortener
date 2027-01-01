<h1 align="center">KURZ · URL Shortener + Distributed Rate Limiter</h1>

<p align="center">
  <b>A high-throughput link shortener in Go with an embedded Redis Lua rate limiter, consistent-hashed PostgreSQL shards, asynchronous click analytics, Prometheus metrics and open-model k6 load gates.</b>
</p>

<p align="center">
  <img alt="Go 1.26" src="https://img.shields.io/badge/Go-1.26-00ADD8?style=flat-square&logo=go&logoColor=white">
  <img alt="Zero third-party dependencies" src="https://img.shields.io/badge/dependencies-0%20(stdlib)-0B0B0B?style=flat-square">
  <img alt="Redis 7" src="https://img.shields.io/badge/Redis-7-DC382D?style=flat-square&logo=redis&logoColor=white">
  <img alt="PostgreSQL 16" src="https://img.shields.io/badge/PostgreSQL-16%20%C3%973-4169E1?style=flat-square&logo=postgresql&logoColor=white">
  <img alt="NGINX" src="https://img.shields.io/badge/NGINX-1.27-009639?style=flat-square&logo=nginx&logoColor=white">
  <img alt="k6" src="https://img.shields.io/badge/k6-open--model%20gates-7D64FF?style=flat-square">
  <br/>
  <img alt="Tests passing" src="https://img.shields.io/badge/go%20test-14%20packages%20passing-2E7D32?style=flat-square">
  <img alt="MIT License" src="https://img.shields.io/badge/license-MIT-0B0B0B?style=flat-square">
  <img alt="Docker Compose" src="https://img.shields.io/badge/docker%20compose-8%20services-2496ED?style=flat-square&logo=docker&logoColor=white">
</p>

<p align="center">
  <a href="images/kurz_overview/screen.png"><img src="images/kurz_overview/screen.png" alt="KURZ overview dashboard — Swiss Minimalism × Bento Grid concept" width="100%"></a>
  <br/>
  <sub><b>Concept UI</b> — <i>Swiss Minimalism × Bento Grid</i> study for this service.
  The API is headless; see <a href="#design-previews">Design previews ↓</a></sub>
</p>

---

## Contents

- [Why this project](#why-this-project)
- [Design previews](#design-previews)
- [Architecture](#architecture)
- [Quickstart](#quickstart)
- [API](#api)
- [Configuration](#configuration)
- [How it works](#how-it-works)
- [Testing](#testing)
- [Load tests and benchmarks](#load-tests-and-benchmarks)
- [Project status](#project-status)
- [Design questions and trade-offs](#design-questions-and-trade-offs)
- [Project layout](#project-layout)
- [Documentation](#documentation)

---

## Why this project

A complete edge URL shortener with the distributed-systems pieces implemented end to end.

| | |
|:--|:--|
| **Atomic rate limiter**<br/>Two Redis Lua scripts — `token_bucket` and `sliding_window_counter` — executed as one `EVALSHA` per decision, with a single `EVAL` retry on `NOSCRIPT` and never a separate `GET` + `INCR`. Keys use a `{route:subject}` Redis Cluster hash tag so every key of a decision maps to one slot. `GET /{code}` is `fail_open`; writes are `fail_closed`. | **Consistent-hashed storage**<br/>Every code is routed to one of **3 PostgreSQL shards** by a hash ring with **150 virtual nodes per shard** (SHA-256, order-independent, never `hash(code) % n`). A uniformity test checks each shard's share of 60,000 keys stays within ±15% of 1/3. |
| **Redis cache & takedown**<br/>Read-through cache `url:{code}` with a 7-day TTL capped by the URL's expiry, plus a 60 s negative cache for 404s. `DELETE` disables the row in Postgres first, then actively purges both cache keys — and returns `503` if the purge fails so the takedown is retried, not silently left live. | **Async click analytics**<br/>Redirects never wait on analytics. Clicks enter a bounded 8192-slot queue without blocking; a background worker flushes every **1 s or 500 events**, grouped by owning shard, with chunked multi-row inserts. A full queue drops events and increments `analytics_dropped_total`. |
| **Observability**<br/>Prometheus text exposition at `GET /metrics`: `http_requests_total`, `http_request_duration_seconds`, `cache_hits_total`, `cache_misses_total`, `rate_limit_exceeded_total`, `redis_circuit_breaker_state`, `limiter_degraded_total`, and the three analytics metrics. Structured JSON errors and logs with no request bodies or stack traces. | **Open-model load gates**<br/>`smoke.js` (500 rps × 20 s), `stable.js` (3,000 rps × 60 s) and `stress.js` (5k → 7.5k → 10k rps) use `constant-arrival-rate`, `dropped_iterations: ['count==0']` and an 80/20 hot-key mix so the reported p99 describes the server, not the generator. |

---

## Design previews

> [!NOTE]
> The four screens shown in this README — the overview at the top and the three below — are **UI concept mockups** in the *Swiss Minimalism × Bento Grid* direction, kept for presentation. The service in this repository is headless (JSON API + `302` redirects, no HTML dashboard), and the figures shown in the mockups are illustrative. The concept uses the product name **KURZ.** (German for "short"); the Go module is `shortener`. Each folder under [`images/`](images) holds the source `code.html` next to its `screen.png`.

<table>
<tr>
<td width="50%" valign="top">
<a href="images/kurz_links/screen.png"><img src="images/kurz_links/screen.png" alt="KURZ links registry — route table with per-link limits, TTL, status and copy action" width="100%"></a>
<br/>
<sub><b>Links registry</b> — the full route table: code, destination, clicks, per-link rate limit, TTL, status and copy action. Disabled rows are struck through and tagged in red.</sub>
</td>
<td width="50%" valign="top">
<a href="images/kurz_public_landing/screen.png"><img src="images/kurz_public_landing/screen.png" alt="KURZ public landing page — hero headline, live sandbox, token bucket, sliding window, API sample and tiers" width="100%"></a>
<br/>
<sub><b>Public landing</b> — hero statement, live sandbox, bento tiles for the token bucket, cache hit rate and sliding window, a single-call API sample and transparent tiers.</sub>
</td>
</tr>
</table>

<p align="center">
  <a href="images/kurz_overview_mobile/screen.png"><img src="images/kurz_overview_mobile/screen.png" alt="KURZ overview on mobile — bento tiles stacked into a single column" width="300"></a>
  <br/>
  <sub><b>Overview · mobile</b> — the bento tiles collapse into one column; the primary "Shorten a link." tile stays solid black.</sub>
</p>

**Design system in one line:** 12-column modular grid, paper `#F7F6F2` + ink `#0B0B0B` + one signal red `#E5261F`, flat hairline-bordered tiles with 4 px corners and no shadows, flush-left grotesk typography with oversized tabular numerals, monospace for codes and values, and whitespace treated as a feature.

---

## Architecture

```mermaid
flowchart LR
    C["k6 · curl · browser"] --> N["NGINX :8080<br/>X-Real-IP · /metrics pinned to api-1"]

    N --> A1["api-1"]
    N --> A2["api-2"]
    N --> A3["api-3"]

    A1 --> R[("Redis 7<br/>rl:{route:subject}:tb / :sw<br/>url:{code} · neg:{code}")]
    A2 --> R
    A3 --> R

    A1 --> H["Consistent hash ring<br/>150 vnodes per shard (in-process)"]
    A2 --> H
    A3 --> H

    H --> S0[("Postgres shard-0<br/>urls · id_allocator · click_events")]
    H --> S1[("Postgres shard-1<br/>urls · click_events")]
    H --> S2[("Postgres shard-2<br/>urls · click_events")]

    A1 -. async click batches, every 1 s or 500 events .-> H
```

**Request paths**

- **Create** — `POST /api/v1/shorten` → limiter (`sliding_window_counter`, `fail_closed`) → validate → take an id from the shard-0 range allocator → Feistel-encode to a 7-char code (or use the custom alias) → hash the code onto the ring → insert on the owning shard → write-through cache `url:{code}` with TTL `min(7d, time to expiry)` and clear any `neg:{code}` → `201 Created`.
- **Redirect** — `GET /{code}` → limiter (`token_bucket`, `fail_open`) → Redis `url:{code}` → on a miss Redis `neg:{code}` → on a miss the owning shard. Missing, disabled or expired codes become `404` plus a 60 s negative cache; active URLs fill Redis with the capped TTL and return `302 Found` + `Cache-Control: no-store`. The click is enqueued without blocking. A Redis error falls back to Postgres.
- **Takedown** — `DELETE /api/v1/urls/{code}` → limiter (`sliding_window_counter`, `fail_closed`) → mark the row disabled on the owning shard → purge `url:{code}` and `neg:{code}`. Purge failure returns `503 cache_purge_failed`; the DELETE is idempotent and safe to retry.
- **Background** — the analytics worker drains the click queue, groups events by owning shard and inserts them in batches (chunked at 250 rows) every 1 s or 500 events.

---

## Quickstart

**Prerequisites:** Docker with Compose v2. Optional: `k6` on the host for the load gates, `make`, Go 1.26 for tests. The first `docker compose up --build` pulls `golang:1.26-alpine`, `alpine:3.20`, `postgres:16`, `redis:7-alpine` and `nginx:1.27-alpine`.

### 1. Configure secrets

```bash
cp .env.example .env
```

PowerShell: `Copy-Item .env.example .env`

Edit `.env` and replace every `change-me` value (`POSTGRES_PASSWORD`, `REDIS_PASSWORD`, `CODE_PERMUTATION_KEY`, `IP_HASH_SALT`). `POSTGRES_PASSWORD` must match the password in the three `POSTGRES_SHARD_*_DSN` URLs — keep it URL-safe or percent-encode it in the DSNs. `.env` is git-ignored; no credentials are hard-coded in the repository.

### 2. Start the stack

```bash
docker compose up -d --build       # or: make up
docker compose ps                  # wait until api-1/2/3, nginx and dependencies are healthy
curl -fsS http://localhost:8080/readyz
```

`docker compose up` waits for Redis and all three Postgres shards to become healthy before starting the API replicas. On startup each replica creates the schema on every shard (idempotent), preloads the Lua scripts (a warning is logged if Redis is unreachable; the limiter then uses `EVAL` on first use and applies its failure policies until Redis returns) and starts the analytics worker.

<details>
<summary><b>Make targets</b></summary>

| Target | What it does |
|---|---|
| `make up` / `make down` | Build & start the stack / stop it and delete volumes (clean state) |
| `make ps` / `make logs` | Container health / follow structured JSON logs |
| `make test` / `make test-race` | `go test -count=1 ./...` / with the race detector (needs cgo) |
| `make test-live-redis` | Live Redis Lua tests (`REDIS_TEST_ADDR=host:port`) |
| `make lint` | `go vet ./...` + `golangci-lint run ./...` |
| `make wait` | Block until `GET /readyz` returns 200 |
| `make smoke` | `k6 run loadtest/smoke.js` against a running stack |
| `make benchmark-stable` | `down -v` → `up -d --build` → wait `/readyz` → `k6 run loadtest/stable.js` |
| `make benchmark-stress` | Same clean-state wrapper for `k6 run loadtest/stress.js` |

</details>

### 3. Try it

```bash
# Create a short link
curl -sS -i -X POST http://localhost:8080/api/v1/shorten \
  -H 'Content-Type: application/json' \
  -d '{"url":"https://example.com/some/very/long/path?utm_source=demo"}'
# -> 201 Created
#    Location: http://localhost:8080/Ab3xY9z
#    {"code":"Ab3xY9z","short_url":"http://localhost:8080/Ab3xY9z","long_url":"https://example.com/...","expires_at":...}

# Follow the redirect (302 Found, not 301; Cache-Control: no-store)
curl -sS -i http://localhost:8080/Ab3xY9z

# Custom alias with a 1-hour TTL
curl -sS -X POST http://localhost:8080/api/v1/shorten \
  -H 'Content-Type: application/json' \
  -d '{"url":"https://example.com/promo","alias":"promo-2027","ttl_seconds":3600}'

# Takedown: disable in Postgres, purge the Redis cache (204 No Content)
curl -sS -i -X DELETE http://localhost:8080/api/v1/urls/promo-2027

# After a takedown the redirect is 404 and is negatively cached for 60 s
curl -sS -i http://localhost:8080/promo-2027

# Metrics, health, readiness
curl -sS http://localhost:8080/metrics | grep -E '^(http_requests_total|cache_hits_total|cache_misses_total|rate_limit_exceeded_total|redis_circuit_breaker_state)'
curl -sS http://localhost:8080/healthz
curl -sS http://localhost:8080/readyz
```

Trigger a rate limit on the write path (default `SHORTEN_RATE_LIMIT=30` per minute per client IP):

```bash
for i in $(seq 1 35); do curl -sS -o /dev/null -w '%{http_code}\n' -X POST http://localhost:8080/api/v1/shorten \
  -H 'Content-Type: application/json' -d '{"url":"https://example.com/rate"}'; done
```

Requests after the 30th return `429` with `Retry-After` and `X-RateLimit-Limit`, `X-RateLimit-Remaining`, `X-RateLimit-Reset` headers (these headers are also present on allowed responses), and `rate_limit_exceeded_total` increases.

To stop: `docker compose down` (add `-v` to also delete the Postgres volumes for a clean state).

---

## API

| Method & path | Purpose | Rate limit policy |
|---|---|---|
| `POST /api/v1/shorten` | Create a short link | `sliding_window_counter`, `fail_closed` (default 30 / 1m per IP) |
| `GET /{code}` | Redirect (`302 Found`) | `token_bucket`, `fail_open` (default 200 burst, 100/s refill per IP; 100,000 / 100,000 in `.env.example` for k6) |
| `DELETE /api/v1/urls/{code}` | Takedown: disable + purge cache | `sliding_window_counter`, `fail_closed` (default 30 / 1m per IP) |
| `GET /metrics` | Prometheus text exposition (0.0.4) | none |
| `GET /healthz` | Liveness; never touches Redis or Postgres | none |
| `GET /readyz` | Readiness: Redis ping + ping on all 3 shards, 2 s timeout; `200` or `503` with per-dependency `ok` flags (no hostnames) | none |

### `POST /api/v1/shorten`

- Requires `Content-Type: application/json` (parameters like `; charset=utf-8` allowed), otherwise `415 unsupported_media_type`. Body is limited to 8 KiB (`413 request_too_large`) and must be a single JSON object (`400 invalid_json`).
- Body fields: `url` (required; absolute `http`/`https` URL with a host, no whitespace or control characters, max 2048 bytes), `alias` (optional; 3–32 chars of `A-Za-z0-9_-`, not a reserved route name), `ttl_seconds` (optional; 1 to 315,360,000, i.e. 10 years). Validation failures return `400 invalid_request`.
- Success: `201 Created`, `Location: <short_url>`, body `{"code","short_url","long_url","expires_at"?}` (`expires_at` is omitted when no TTL was given).
- Duplicate alias or code: `409 alias_taken`.

### `GET /{code}`

- `302 Found` with `Location: <long URL>` and `Cache-Control: no-store`.
- Unknown, disabled or expired codes: `404 not_found` (negatively cached for 60 s).
- Postgres lookup failure: `503 service_unavailable` (never negatively cached).
- Codes are case-sensitive Base62, 1–32 chars of `A-Za-z0-9_-` (generated codes are 7).

### `DELETE /api/v1/urls/{code}`

- `204 No Content` after the row is disabled and both cache keys are purged.
- Unknown code: `404 not_found`.
- Disabled in Postgres but cache purge failed: `503 cache_purge_failed` — retry the same DELETE.

### Response headers and error shape

All rate-limited responses (allowed, `429` and fail-closed `503`) carry `X-RateLimit-Limit`, `X-RateLimit-Remaining` and `X-RateLimit-Reset` (Unix seconds). `429` and fail-closed `503` also carry `Retry-After` in whole seconds (minimum 1).

Every error is JSON with the same envelope — no stack traces, no internal error strings:

```json
{"error":{"code":"rate_limited","message":"rate limit exceeded; retry later"}}
```

| Status | `error.code` | When |
|---|---|---|
| `400` | `invalid_request`, `invalid_json` | Validation failure / malformed body |
| `404` | `not_found` | Unknown, disabled or expired code; unmatched routes |
| `405` | `method_not_allowed` | Known path, wrong method (`Allow` header preserved) |
| `409` | `alias_taken` | Custom alias or code already exists |
| `413` | `request_too_large` | Shorten body exceeds 8 KiB |
| `415` | `unsupported_media_type` | Shorten `Content-Type` is not `application/json` |
| `429` | `rate_limited` | Limiter denied the request (`Retry-After` set) |
| `503` | `rate_limiter_unavailable` | Fail-closed route while Redis is unavailable or the breaker is open |
| `503` | `cache_purge_failed` | Row disabled but Redis purge failed — retry DELETE |
| `503` | `service_unavailable` | Redirect lookup failed in Postgres |
| `500` | `internal_error` | Unexpected failure or recovered panic |

### Metrics (`GET /metrics`)

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `http_requests_total` | counter | `method`, `route`, `status` | Every handled request (`route` is a bounded label: `redirect`, `shorten`, `delete`, `metrics`, `healthz`, `readyz`, `not_found`) |
| `http_request_duration_seconds` | histogram | `method`, `route` | Request latency (`_bucket`, `_sum`, `_count`) |
| `cache_hits_total` | counter | `route` | Redirect lookups served from Redis (positive or negative cache) |
| `cache_misses_total` | counter | `route` | Redirect lookups that had to consult Postgres (or Redis failed) |
| `rate_limit_exceeded_total` | counter | `route`, `algorithm` | Requests rejected with `429` by the limiter |
| `limiter_degraded_total` | counter | `route`, `policy` | Limiter decisions made by the failure policy because Redis failed, timed out or the breaker was open |
| `redis_circuit_breaker_state` | gauge | `route` | Breaker state at scrape time: `0` closed, `1` open, `2` half-open |
| `analytics_dropped_total` | counter | — | Clicks dropped because the bounded queue was full |
| `analytics_events_written_total` | counter | — | Clicks persisted to Postgres |
| `analytics_queue_depth` | gauge | — | Current click queue occupancy |

Metrics are in-process per API replica; families with no observations yet are omitted. NGINX pins `/metrics` to `api-1` so the k6 scripts' baseline and teardown scrapes read the same counters (they cover `api-1`'s share of traffic). For fleet totals scrape each replica directly: `docker compose exec api-2 wget -qO- http://127.0.0.1:8080/metrics`.

---

## Configuration

All configuration comes from environment variables; required variables have no default. Invalid values are reported together at startup without echoing secret values.

<details>
<summary><b>Environment variable reference</b></summary>

| Variable | Default | Notes |
|---|---|---|
| `CODE_PERMUTATION_KEY` | **required** | ≥ 16 bytes; keys the 4-round Feistel code permutation (use 32+ random bytes). Changing it changes all future generated codes |
| `POSTGRES_SHARD_0_DSN`, `POSTGRES_SHARD_1_DSN`, `POSTGRES_SHARD_2_DSN` | **required** | Postgres URLs for ring nodes `shard-0`, `shard-1`, `shard-2`. `shard-0` hosts the short-code id allocator |
| `HTTP_ADDR` | `:8080` | Listen address |
| `PUBLIC_BASE_URL` | `http://localhost:8080` | Origin used in `short_url`; must start with `http(s)://` and have no trailing slash |
| `LOG_LEVEL` | `info` | `debug`, `info`, `warn`, `error`; logs are JSON on stdout |
| `TRUST_PROXY_HEADERS` | `false` | When `true`, the client IP (rate-limit subject and hashed click IP) is taken from `X-Real-IP` if it parses as an IP. Enable only behind NGINX, which overwrites the header |
| `IP_HASH_SALT` | `shortener-default-ip-salt` | Salt for the SHA-256 hash of click IPs; override in any real deployment |
| `POSTGRES_MAX_OPEN_CONNS` | `16` | Per shard |
| `POSTGRES_CONNECT_TIMEOUT` / `POSTGRES_OP_TIMEOUT` | `2s` / `5s` | Per shard |
| `REDIS_ADDR` | `localhost:6379` | Redis host:port |
| `REDIS_USERNAME` / `REDIS_PASSWORD` / `REDIS_DB` | empty / empty / `0` | Credentials and database index |
| `REDIS_POOL_SIZE` | `32` | Max pooled Redis connections per replica |
| `REDIRECT_RATE_LIMIT_BURST` / `REDIRECT_RATE_LIMIT_REFILL_PER_SEC` | `200` / `100` | `GET /{code}` token bucket (per client IP) |
| `SHORTEN_RATE_LIMIT` / `SHORTEN_RATE_WINDOW` | `30` / `1m` | `POST /api/v1/shorten` sliding window (per client IP) |
| `DELETE_RATE_LIMIT` / `DELETE_RATE_WINDOW` | `30` / `1m` | `DELETE /api/v1/urls/{code}` sliding window (per client IP) |
| `ANALYTICS_QUEUE_CAPACITY` | `8192` | Bounded click queue per replica |
| `ANALYTICS_BATCH_SIZE` | `500` | Flush when this many events are pending (must be ≤ queue capacity) |
| `ANALYTICS_FLUSH_INTERVAL` | `1s` | Flush at least this often |
| `ANALYTICS_WRITE_TIMEOUT` | `5s` | Timeout per batch write |

</details>

Compose-only credentials in `.env`: `POSTGRES_USER`, `POSTGRES_PASSWORD`, `POSTGRES_DB`, `REDIS_PASSWORD` (the Postgres and Redis containers use the same values the API DSNs point at). HTTP server timeouts are fixed: read-header 5 s, read 10 s, write 15 s, idle 60 s, graceful shutdown 15 s followed by up to 15 s of analytics queue draining.

---

## How it works

### Rate limiter

- Two Lua scripts in `internal/limiter/scripts/`: `token_bucket.lua` (integer milli-token state, burst capacity, continuous refill) and `sliding_window.lua` (weighted two-window counter, integer arithmetic scaled by the window length). Both use Redis server `TIME`, so all replicas share one clock, and both return `{allowed, remaining, reset_unix_s, retry_after_ms}`.
- Each decision is a single atomic `EVALSHA`; a `NOSCRIPT` reply triggers one `EVAL` with the source, which repopulates Redis's script cache. There is no `GET`-then-`INCR` anywhere.
- Keys: `rl:{<route>:<subject>}:tb` for the token bucket; `rl:{<route>:<subject>}:sw` is the sliding-window base key, and the script appends `:<windowIndex>` / `:<windowIndex-1>` inside Lua. The `{route:subject}` hash tag keeps all keys of a decision in one Redis Cluster slot. Subjects are `url.QueryEscape`d and long subjects are hashed; every key has a finite TTL.
- Per-call timeout is 50 ms. The breaker is shared by all routes in a replica: 5 consecutive failures open it; open time backs off 250 ms × 2 per failed probe, capped at 8 s, with ±20% jitter; a half-open breaker admits a single probe, closing on success and reopening on failure. While open, calls short-circuit without touching Redis. Caller cancellation is neutral (not a failure, does not release the probe); stale outcomes from calls that started before the breaker opened are ignored.
- Failure policies: redirect is `fail_open` (served, with a full-allowance `X-RateLimit-*` header set), shorten and delete are `fail_closed` (`503 rate_limiter_unavailable` + `Retry-After`). Degraded decisions increment `limiter_degraded_total{route,policy}`.

### Sharding and codes

- **Ring:** each shard contributes 150 virtual nodes at `SHA-256("<shardID>#<i>")`; a code is placed by `SHA-256(code)` at the first vnode clockwise. Shard input order does not affect placement. The uniformity test asserts each shard's share of 60,000 keys stays within ±15% of 1/3.
- **Codes:** a range allocator on `shard-0` hands out id blocks of 1000 with one atomic upsert; `base62.Generator` maps ids in `[0, 62^7)` through a keyed 4-round Feistel network over 42 bits plus cycle-walking, giving a bijection onto 7-character Base62 codes with an exact inverse.
- **Drivers:** `internal/pg` is a stdlib-only Postgres driver (simple query protocol with literal interpolation of `$1..$n` placeholders, cleartext/MD5/SCRAM-SHA-256 auth, transactions, pooled connection with lazy dial and per-operation timeouts). `internal/redisclient` is a bounded-pool RESP2 client.
- **Schema** (created by `EnsureSchema` on every shard at startup): `urls` (PK `code`, `long_url`, `expires_at`, `disabled`, `custom_alias`, `created_at`), `id_allocator` (`name` PK, `next_id`), `click_events` (`id`, `code`, `clicked_at`, `referrer`, `user_agent`, `ip_hash`). Click rows are written to the shard that owns the code.

### Analytics and shutdown

- The redirect handler only enqueues into a bounded channel — `Enqueue` never blocks. When the queue is full the event is dropped and `analytics_dropped_total` is incremented.
- The worker flushes when 500 events are pending or on each 1 s tick, whichever comes first. Each flush is detached from request contexts, has its own timeout, groups events by owning shard and writes per shard (chunks of 250 rows). A failed batch is dropped, one structured warning (event count + error) is logged, and the worker continues.
- Click metadata: referrer (≤ 512 bytes) and user agent (≤ 256 bytes) are stripped of control characters and truncated; the client IP is stored only as a 32-hex-character salted SHA-256 hash.
- On SIGINT/SIGTERM: stop accepting connections, let in-flight requests finish (`srv.Shutdown`), drain the analytics queue with a final flush, then close Redis and Postgres.
- Panics in handlers are recovered, logged without the panic value or stack, and returned as JSON `500 internal_error` (or nothing further if the response already started). Request bodies are never logged.

---

## Testing

```bash
go test -count=1 ./...                 # unit + concurrency tests; live tests skip without env vars
go test -race -count=1 ./...           # same with the race detector (needs a C toolchain / cgo)
go vet ./... && gofmt -l .             # static checks (golangci-lint config in .golangci.yml)
```

Every package has tests except `cmd/api` (the entrypoint is exercised indirectly through `internal/app`). `internal/cache` is tested against a tiny in-test RESP server, and `internal/store` is covered by live-Postgres tests. Optional integration tests skip unless their environment variables are set:

```bash
# Live Redis 7: real Lua scripts (NOSCRIPT fallback, 50-goroutine contention races on both
# algorithms across two Limiter instances, token refill over time).
REDIS_TEST_ADDR=127.0.0.1:6379 go test -race -count=1 -v -run TestLive ./internal/limiter/

# Live Postgres: driver auth/transactions/pool and store schema/range-allocator/click batches.
# WARNING: these tests truncate tables — point TEST_POSTGRES_DSN at a database they may clear.
TEST_POSTGRES_DSN='postgres://user:pass@127.0.0.1:5432/shortener?sslmode=disable' \
  go test -count=1 -v -run TestLive ./internal/pg/ ./internal/store/
```

`TestLiveEvalFallbackOnColdScriptCache` runs `SCRIPT FLUSH`, so make sure `REDIS_TEST_ADDR` points at a Redis instance dedicated to testing.

| Suite | Covers |
|---|---|
| `internal/limiter` | `EVALSHA` → `EVAL` on `NOSCRIPT`, key/hash-tag slot invariants, 50-goroutine fallback race, degraded decisions, breaker integration, header contract |
| `internal/breaker` | Closed → open → half-open transitions, jittered backoff, single-probe semantics, neutral results, stale outcomes |
| `internal/app` | All routes end to end over fakes: `201`/alias/TTL, 14 request-error cases, redirect miss→hit with cache metrics and click hashing, negative cache, DB failure `503`, Redis failure fallback, degraded `fail_open`/`fail_closed`, `429` headers + metrics, DELETE and purge-retry, `/healthz`, `/readyz`, `/metrics`, JSON `404`/`405`, panic recovery |
| `internal/service` | Shorten/resolve/delete rules, TTL capping, collision retry, negative caching, takedown ordering, click sanitisation, IP hashing |
| `internal/cache` | Positive/negative/purge key names, TTL truncation, per-operation timeout, caller cancellation, error propagation |
| `internal/hashing`, `internal/base62` | 150-vnode ring, uniformity within ±15%, minimal key movement; Base62 codec, Feistel bijection/inverse/cycle-walking, key sensitivity, range allocator concurrency |
| `internal/analytics` | Non-blocking enqueue, drop accounting, size/interval flushes, failed-batch logging, drain on close, per-shard grouping |
| `internal/metrics`, `httpx`, `config`, `redisclient` | Exposition format/labels, JSON error envelope, env parsing/validation, RESP2 client |
| `internal/pg`, `internal/store` (live) | Auth, transactions, unique-violation mapping, pool concurrency; schema, URL round trips, idempotent disable, atomic `NextRange`, chunked `InsertClicks` |

---

## Load tests and benchmarks

The three k6 scripts use the open (`constant-arrival-rate`) model, disable redirect following (`redirects: 0`), check every redirect for `302`, create 20 codes (smoke/stable) or 50 (stress), and send 80% of redirects to `codes[0]` and 20% to the remaining pool. All three set `dropped_iterations: ['count==0']` as a hard gate, and `setup()`/`teardown()` scrape `/metrics` around the run to report cache hit rate and deltas.

| Script | Offered load | VUs (preAllocated / max) | Latency thresholds |
|---|---|---|---|
| `loadtest/smoke.js` | 500 rps × 20 s | 100 / 400 | p95 < 100 ms, p99 < 250 ms; errors < 1% |
| `loadtest/stable.js` | 3,000 rps × 60 s | 300 / 1500 | p95 < 150 ms, p99 < 400 ms; errors < 1% |
| `loadtest/stress.js` | 5,000 → 7,500 → 10,000 rps × 30 s each | 400/2000, 600/3000, 800/4000 | p95 < 300 ms, p99 < 800 ms; errors < 2% |

```bash
docker compose up -d --build && bash scripts/wait-for-stack.sh
k6 run loadtest/smoke.js            # 500 rps x 20s

make benchmark-stable               # down -v -> up -d --build -> wait /readyz -> k6 stable.js
make benchmark-stress               # same clean-state wrapper for stress.js
# direct:  k6 run loadtest/stable.js   /   k6 run loadtest/stress.js
# override target:  BASE_URL=http://localhost:8080 k6 run loadtest/stable.js
```

The scripts rely on `.env.example`'s raised redirect limits (100,000 burst / 100,000 tokens/s) so a single generator IP is not throttled; the write path keeps its fail-closed sliding-window limit and is only used by `setup()` (which retries `429`s with a 0.5 s backoff). Record results in [`docs/BENCHMARKS.md`](docs/BENCHMARKS.md) following its clean-state protocol and environment table.

---

## Project status

> [!IMPORTANT]
> **Benchmark numbers have not been captured yet.** `docs/BENCHMARKS.md` is a capture template with `TBD` values — nothing in it is a measured result. The Docker Compose stack and the k6 scripts still need to be run on a machine with Docker and k6 to fill in the tables.

**Verified**

- `gofmt -l .` (clean), `go vet ./...` (clean), `go build ./...`.
- `go test -count=1 ./...` on Go 1.26: all 14 tested packages pass. The `pg` and `store` live tests skip in that command without a DSN.
- Live Postgres tests against a `postgres:16` container (`TEST_POSTGRES_DSN` set): `internal/pg` (SCRAM auth, parameterised queries, transactions, unique-violation mapping, pool concurrency, timeout handling, bad-DSN fail-fast) and `internal/store` (idempotent schema, URL round trips, duplicate-code error, idempotent disable, concurrent non-overlapping `NextRange`, 600-event chunked `InsertClicks`) — all passed. This exercised one Postgres instance, not the 3-shard compose topology.
- `docker compose config -q` validates the compose file against `.env.example`.

**Not run yet**

- **Full Docker Compose stack** (`api-1..3`, NGINX, Redis 7): run `docker compose up -d --build` and `bash scripts/wait-for-stack.sh`. The Dockerfile, NGINX config and compose wiring are provided and the compose file is schema-validated.
- **k6 benchmarks** (smoke/stable/stress): need k6 and a running stack; see [Load tests and benchmarks](#load-tests-and-benchmarks).
- **Live Redis limiter tests** (`internal/limiter/live_test.go`): run the real Lua scripts against Redis 7 when `REDIS_TEST_ADDR` is set. Without it, the limiter is covered by in-process fakes that model the scripts, `NOSCRIPT`, latency and failures, plus a 50-goroutine `EVALSHA`/`EVAL` fallback race.
- **Race detector** (`go test -race`): run on a machine with a C toolchain (cgo). The concurrency tests are written to be race-clean.
- **`golangci-lint`**: config is in `.golangci.yml`; run `golangci-lint run ./...`.

---

## Design questions and trade-offs

### If Redis goes down, does the limiter fail open or fail closed?

Both — the policy is per route, and the circuit breaker decides when to stop asking Redis.

- `GET /{code}` (redirects) is `token_bucket` with **`fail_open`**: availability matters more than strict metering, so during a Redis outage redirects are still served. The degraded response still carries `X-RateLimit-*` (full allowance) and `limiter_degraded_total{route="redirect",policy="fail_open"}` increments, so the bypass is visible rather than silent. The cost is that redirect traffic can exceed its configured limit for the duration of the outage.
- `POST /api/v1/shorten` and `DELETE /api/v1/urls/{code}` are `sliding_window_counter` with **`fail_closed`**: writes are never admitted unmetered, so the API returns `503 rate_limiter_unavailable` with `Retry-After`. The cost is that legitimate writes are refused while Redis is unavailable.
- To keep an outage from costing a 50 ms timeout on every request, a shared breaker opens after 5 consecutive failures (error, bad reply or > 50 ms). While open, limiter calls short-circuit immediately and the policy applies without touching Redis. It probes one request after an exponential backoff (250 ms doubling to 8 s, ±20% jitter) and closes when the probe succeeds. Caller disconnects do not trip it. A Redis outage also does not take redirects down through the cache: cache reads treat Redis errors as misses and fall back to Postgres.

### Why `302 Found` instead of `301 Moved Permanently`?

Because both click analytics and takedowns need the browser to ask the API every time. A `301` is cacheable indefinitely: repeat visitors go straight to the target, so their clicks never reach the API (analytics would count only first visits), and a link disabled through `DELETE /api/v1/urls/{code}` keeps resolving from browser caches for anyone who visited it before the takedown. `302 Found` plus `Cache-Control: no-store` forbids that caching, so every click is counted and every redirect observes the current disabled/expired state. The trade-off is more origin traffic than a permanently cached redirect; Redis cache-first lookup is what makes that cheap. The cache TTL is capped at the URL's expiry and a takedown purges both cache keys; if the purge fails the DELETE returns `503` so the caller retries instead of assuming the link is gone.

### How do you know k6's p99 is the server's latency and not the load generator's?

By using an open model and making generator saturation a hard failure. All three scripts use `constant-arrival-rate` scenarios: k6 starts iterations on a fixed schedule (e.g. one every 1/3000 s for stable) regardless of how long earlier requests take. If the server slows down, in-flight requests pile up and the reported latency rises — k6 does not quietly send fewer requests the way `ramping-vus` would, because a closed-model generator's think time absorbs the slowdown.

The other way p99 gets masked is the generator running out of VUs: when no VU is free and `maxVUs` is reached, k6 *drops* the scheduled iteration, increments `dropped_iterations`, and still exits 0 unless a threshold fails. Every script sets `dropped_iterations: ['count==0']`, so a run where the generator could not issue the offered load fails the gate rather than reporting the surviving requests' latency. VUs are sized from Little's law with headroom (e.g. 10k rps needs ~800 VUs at 40 ms; stress allocates up to 4,000), and because `dropped_iterations == 0`, every scheduled request was issued. The remaining caveat is recorded rather than hidden: if k6 runs on the same host as the stack, the generator competes for CPU with the containers, so numbers are a lower bound and `docs/BENCHMARKS.md` requires recording that.

### Other trade-offs worth knowing

- **Sliding-window counter is an approximation** (weighted previous window), not an exact log: it avoids the 2× boundary burst of a fixed window at the cost of assuming the previous window's traffic was evenly spread.
- **Takedown is not atomic across Postgres and Redis**: the row is disabled first, then the cache is purged; a redirect racing between the two can still be served from cache, and after a failed purge that window lasts until the retry succeeds. Returning `503` makes the incomplete takedown visible.
- **Analytics is best-effort**: in-memory per-replica queue; clicks are lost on crash and dropped (with `analytics_dropped_total`) under overload or a shard outage. That is deliberate — analytics never slows redirects.
- **`shard-0`'s allocator is a single dependency for creates**: if `shard-0` is unavailable, new short codes cannot be allocated, while existing codes on shards 1 and 2 still resolve.
- **Feistel codes are obfuscated, not secret**: a keyed permutation defeats sequential enumeration, but anyone holding a code can use it and random guessing remains possible (blunted by the 60 s negative cache). They are not authentication.
- **Circuit breaker state is per replica**: one replica can be open while another is still closed; `redis_circuit_breaker_state` is exported per replica.
- **Compose raises the redirect limit for k6**: `.env.example` uses 100,000 burst / 100,000 tokens/s so one generator IP can offer 10,000 rps. Lower it (e.g. 200 / 100) for a realistic public deployment.

---

## Project layout

```text
cmd/api/                 process entrypoint: config, bootstrap, HTTP server, graceful shutdown
internal/
  analytics/             bounded click queue, batch writer, per-shard sink
  app/                   wiring, routes, handlers, middleware, metrics endpoint
  base62/                Base62 codec, keyed 4-round Feistel generator, range allocator
  breaker/               circuit breaker (closed / open / half-open, jittered backoff)
  cache/                 Redis URL cache, negative cache, purge, TTL capping
  config/                environment configuration and validation
  hashing/               consistent hash ring (150 vnodes per shard)
  httpx/                 JSON/error response helpers
  limiter/               limiter core, Lua scripts, EVALSHA/EVAL runner, middleware, keys
  metrics/               in-process Prometheus registry and text exposition
  pg/                    stdlib-only Postgres driver and pool
  redisclient/           stdlib-only RESP2 client and pool
  service/               shorten/resolve/delete use cases, validation, click hashing
  store/                 per-shard SQL: schema, urls, id_allocator, click_events
deploy/nginx/nginx.conf  reverse proxy / load balancer
images/                  KURZ concept UI screens (HTML + PNG)
  kurz_overview/         overview dashboard (desktop)
  kurz_overview_mobile/  overview dashboard (mobile)
  kurz_links/            links registry
  kurz_public_landing/   public landing page
loadtest/                k6 scripts: smoke.js, stable.js, stress.js
docs/                    BENCHMARKS.md, adrs/0001..0003
scripts/wait-for-stack.sh  waits for /readyz
Dockerfile               multi-stage build -> static binary on non-root alpine
docker-compose.yml       nginx + 3 api + redis + 3 postgres shards
Makefile                 up, down, logs, test, test-race, test-live-redis, lint, smoke, benchmarks
.env.example             every setting with placeholder secrets (copy to .env)
LICENSE                  MIT
```

---

## Documentation

| Document | What it covers |
|---|---|
| [ADR 0001 — Atomic Redis Lua rate limiter](docs/adrs/0001-atomic-redis-lua-rate-limiter.md) | Why one Lua script per decision, `EVALSHA` with `EVAL` fallback, Redis `TIME`, hash tags, per-route failure policies, breaker parameters |
| [ADR 0002 — Consistent-hashing sharded PostgreSQL](docs/adrs/0002-consistent-hashing-sharded-postgres.md) | 150-vnode ring, code-scoped routing, cache-aside + negative caching, takedown ordering and `503`, keyed Feistel codes |
| [ADR 0003 — 302 redirect and async analytics](docs/adrs/0003-302-redirect-and-async-analytics.md) | `302` vs `301`, bounded queue and batch writer, graceful drain, best-effort analytics limits |
| [docs/BENCHMARKS.md](docs/BENCHMARKS.md) | Load-gate definitions, open-model rationale, environment table, clean-state protocol, capture tables (pending) |
| [LICENSE](LICENSE) | MIT License |

<p align="center"><sub>Built as a systems-design portfolio project — Go standard library only, no third-party modules.<br/>MIT Licensed · © 2027 Arnav Patil</sub></p>
