# Benchmarks — Load Gates and Capture Template

> **Status: capture template; no benchmark numbers have been captured.** Every figure in the tables
> below is `TBD` on purpose. k6 and a running Docker stack are required to capture them, so nothing
> here is a measured result. Fill the tables on a machine with Docker and k6 using the steps
> below, and keep the raw k6 summaries alongside the numbers.

## What is measured

- **Target**: `GET /{code}` redirects through NGINX to one of 3 API replicas, then Redis 7, then (only
  on a miss) the Postgres shard owning the code. Click analytics goes to an in-memory queue and never
  blocks the redirect; the batch writer flushes in the background. NGINX access logs are off.
- **Latency boundary**: k6 measures at the client, so `http_req_duration` is NGINX + API + Redis on
  a hit, plus the Postgres lookup on a miss; it is not isolated API processing time.
- **80/20 hot-key distribution**: `setup()` creates 20 codes (smoke, stable) or 50 (stress);
  `codes[0]` is hot and gets 80% of redirects, the remaining warm codes share 20% (chosen at random
  per iteration). The mix is fixed in proportion, not in exact per-code counts.
- **Single-IP generator**: `.env.example` raises the redirect `token_bucket` limits to 100,000
  burst and 100,000 tokens/s refill so one k6 host can offer 10k rps without 429s.
  `POST /api/v1/shorten` keeps its fail-closed `sliding_window_counter` limit and is only called by
  `setup()` (20–50 requests, brief retry backoff on 429).
- **Baseline**: `setup()` scrapes `/metrics` *after* creating codes; `teardown()` scrapes again and
  logs deltas, so setup traffic is excluded from cache, rate-limit and analytics counters.
- **Fresh vs warm**: *Fresh* = first run after the clean-state protocol below; *Warm* = an immediate
  second k6 run on the same stack. `POST /api/v1/shorten` write-through caches each new code
  (`url:{code}`), so even a fresh run's codes may already be in Redis; a fresh-run hit rate below
  100% is a finding to investigate (write-through gap, expiry, eviction), not a cold start.

## Open model and why `dropped_iterations: ['count==0']` matters

All three scripts use `constant-arrival-rate` scenarios: k6 starts an iteration on a fixed schedule
regardless of how long earlier ones take. When the server slows, latency rises in the report instead
of the generator quietly offering less load (as closed models like `ramping-vus` do). `stress.js`
uses three stepped scenarios (`redirect_5k` at 0s, `redirect_7_5k` at 30s, `redirect_10k` at 60s;
30s each) for the same reason.

If no VU is free and `maxVUs` is reached, k6 skips the scheduled iteration, increments
`dropped_iterations`, and still exits 0 unless a threshold fails. Every script sets
`dropped_iterations: ['count==0']`. Zero dropped iterations proves k6 issued every scheduled request
(the VU pool never saturated), so latency and error rate describe the offered load. Non-zero drops
mean "no result": the run measured the generator's ceiling and must not be recorded as a server
result.

Gate thresholds (pass/fail tripwires for this local stack, not SLO guarantees):

| Script | Offered load | VUs (preAllocated / max) | `dropped_iterations` | `http_req_failed` | `checks` | Redirect p95 / p99 |
|---|---|---|---|---|---|---|
| `smoke.js` | 500 rps × 20s | 100 / 400 | `count==0` | `< 1%` | `> 99%` | `< 100 ms` / `< 250 ms` |
| `stable.js` | 3,000 rps × 60s | 300 / 1500 | `count==0` | `< 1%` | `> 99%` | `< 150 ms` / `< 400 ms` |
| `stress.js` (each step) | 5k, 7.5k, 10k rps × 30s | 400/2000, 600/3000, 800/4000 | `count==0` | `< 2%` | `> 98%` | `< 300 ms` / `< 800 ms` |

k6 counts 2xx and 3xx as non-failed for `http_req_failed`; with `redirects: 0` the 302 returns to the
script instead of being followed. 404/429/503 and network errors do count as failures, and every
redirect is checked explicitly for 302. If a first capture misses these gates, record the real
numbers and change the gate in a separate commit with a stated reason; never loosen a gate silently.

## Environment to record (fill in before capturing)

| Field | Value |
|---|---|
| CPU model / cores · RAM | TBD |
| OS / kernel | TBD |
| Docker Engine / Compose version · Go version · k6 version | TBD |
| Commit (`git rev-parse --short HEAD`) · Date/time (UTC) | TBD |
| Generator host (same machine as stack? CPU contention?) | TBD |

## Clean-state protocol (`make benchmark-stable`)

1. `docker compose down -v` (drops Postgres/Redis volumes and all prior state).
2. `docker compose up -d --build`.
3. Wait for readiness: `curl -fsS --retry 30 --retry-delay 2 --retry-all-errors http://localhost:8080/readyz`.
4. `k6 run loadtest/stable.js` (this is what `make benchmark-stable` wraps).
5. Optional warm row: immediately run `k6 run loadtest/stable.js` again, restarting nothing.

## Commands

```bash
k6 run loadtest/smoke.js            # smoke gate: 500 rps x 20s
make benchmark-stable               # clean-state wrapper for stable: 3,000 rps x 60s
make benchmark-stress               # stress: 5k (30s) -> 7.5k (30s) -> 10k (30s)
k6 run loadtest/stable.js           # direct stable run (after the clean-state steps above)
k6 run loadtest/stress.js           # direct stress run
BASE_URL=http://localhost:8080 k6 run loadtest/stable.js   # override base URL

# Manual /metrics snapshots (one after setup, one after the run) for deltas
curl -s http://localhost:8080/metrics | grep -E '^(cache_hits_total|cache_misses_total|rate_limit_exceeded_total|analytics_dropped_total|analytics_events_written_total|analytics_queue_depth)'
curl -s http://localhost:8080/metrics | grep -E '^http_requests_total\{[^}]*route="redirect"'
```

**Cache hit rate** comes from the `teardown()` line, e.g.
`CACHE_HIT_RATE=<pct>% hits_delta=<h> misses_delta=<m> rate_limit_exceeded_delta=<rl> analytics_dropped_delta=<ad>`
(missing metrics log a `WARN` and print `n/a`; teardown never throws). Manually it is
`Δcache_hits_total / (Δcache_hits_total + Δcache_misses_total) × 100` between two scrapes.

**Caveat — per-replica counters**: `/metrics` is served per API process, and NGINX load-balances
redirects across 3 replicas. `deploy/nginx/nginx.conf` pins `location = /metrics` to **api-1** so
the setup and teardown scrapes (both sent to `http://localhost:8080/metrics`) read the same
counters. The deltas therefore cover only api-1's share of the traffic (roughly a third); the cache
hit rate is still representative because every replica takes the same 80/20 key mix, while raw
counter deltas are per replica rather than fleet totals. For fleet-wide figures, scrape each API
container directly and sum before subtracting:
`docker compose exec api-1 wget -qO- http://127.0.0.1:8080/metrics` (repeat for api-2, api-3).
If you change NGINX to round-robin `/metrics` instead, setup and teardown scrapes can land on
different replicas and the delta is meaningless.

## How to fill these tables

1. Fill the environment table and note the commit.
2. Run the clean-state protocol + stable; fill the **Fresh** row from the k6 summary (`med` = p50,
   `p(95)`, `p(99)`, `http_req_failed`) and the teardown line. Re-run at once for the **Warm** row.
3. Clean state again, run smoke, record the same columns.
4. Restart clean, run stress. Per-step latency and error rate come from the scenario-tagged summary
   sub-metrics (`http_req_duration{scenario:redirect_5k}`, `redirect_7_5k`, `redirect_10k`, and the
   matching `http_req_failed{scenario:...}` lines). Achieved step rate = completed redirects in that
   30s step ÷ 30 (with zero drops it equals the target). The teardown line gives only whole-run
   deltas; for per-step cache / rate-limit / analytics figures, snapshot `/metrics` at each 30s
   boundary (same per-replica caveat), or label those cells "whole run".
5. Paste the teardown line and the k6 threshold pass/fail block verbatim under each table.
6. If `dropped_iterations > 0`, mark the row invalid and do not compare it.

## Smoke — 500 rps × 20s (gate)

| Target rps | Achieved http_reqs rate | dropped_iterations | p50 (ms) | p95 (ms) | p99 (ms) | Error rate | Cache hit rate | rate_limit_exceeded delta | analytics dropped delta |
|---|---|---|---|---|---|---|---|---|---|
| 500 | TBD (pending capture) | TBD | TBD | TBD | TBD | TBD | TBD | TBD | TBD |

## Stable — 3,000 rps × 60s, clean state (gate)

| Run | Target rps | Achieved http_reqs rate | dropped_iterations | p50 (ms) | p95 (ms) | p99 (ms) | Error rate | Cache hit rate | rate_limit_exceeded delta | analytics dropped delta |
|---|---|---|---|---|---|---|---|---|---|---|
| Fresh (clean state) | 3,000 | TBD (pending capture) | TBD | TBD | TBD | TBD | TBD | TBD | TBD | TBD |
| Warm (immediate re-run, same stack) | 3,000 | TBD (pending capture) | TBD | TBD | TBD | TBD | TBD | TBD | TBD | TBD |

## Stress — stepped 5,000 → 7,500 → 10,000 rps (30s per step)

| Step (scenario) | Target rps | Achieved http_reqs rate | dropped_iterations | p50 (ms) | p95 (ms) | p99 (ms) | Error rate | Cache hit rate | rate_limit_exceeded delta | analytics dropped delta |
|---|---|---|---|---|---|---|---|---|---|---|
| 5k (`redirect_5k`) | 5,000 | TBD (pending capture) | TBD | TBD | TBD | TBD | TBD | TBD | TBD | TBD |
| 7.5k (`redirect_7_5k`) | 7,500 | TBD (pending capture) | TBD | TBD | TBD | TBD | TBD | TBD | TBD | TBD |
| 10k (`redirect_10k`) | 10,000 | TBD (pending capture) | TBD | TBD | TBD | TBD | TBD | TBD | TBD | TBD |

## What would invalidate these numbers

- **`dropped_iterations > 0`**: k6 could not issue the offered load; the row describes the generator.
- **`rate_limit_exceeded_total` delta > 0 or 429s in the error rate**: redirect limits were too low
  for single-IP generation; the figures then describe throttling, not capacity.
- **k6 on the same host as the stack**: the generator competes for CPU with NGINX, API replicas,
  Redis and Postgres. Record that; treat results as a lower bound on dedicated hardware.
- **Dirty state**: leftover rows, Redis keys or an analytics backlog change cache and DB behaviour.
- **Any non-302 status**: 404 (expired/disabled/missing code), 429, or 503 (fail-closed path, Redis
  down, or a failed cache purge) means the redirect path did not take the intended branch.
- **Silently edited thresholds**, a removed `dropped_iterations` gate, a different commit,
  hardware, Docker/Go/k6 version or container limit than recorded.
- **Treating a fresh row and a warm row as the same condition**, or reporting a single run as stable.

## Reading the results

- Cache-miss redirects include the synchronous Postgres shard lookup; analytics never blocks. The
  batch writer flushes every 1s or 500 events off the request path; latency spikes aligned with
  flushes are a defect to record, not noise.
- `analytics_dropped_total` delta > 0 means the bounded 8192-slot click queue overflowed and clicks
  were dropped by design; redirects still succeeded.
- A teardown `WARN` or `n/a` means the metrics scrape failed or counters were missing/reset: latency
  results stand, cache and delta columns do not.
