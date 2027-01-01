# ADR 0003: 302 Redirect and Asynchronous Click Analytics

- **Status:** Accepted
- **Date:** 2027-01-01

## Context

`GET /{code}` is the hot path: it must be fast and available, served from Redis on a cache hit
(under 2 ms is the target) and from the owning Postgres shard on a miss. Every
redirect is also a click that analytics wants recorded. Writing that click synchronously to
Postgres would put a database round trip (and its availability) on every redirect.

Two further constraints shape the response:

- `DELETE /api/v1/urls/{code}` must stop a link from resolving immediately (e.g. malware or abuse
  takedown), without depending on clients to clear anything.
- Click counts must reflect repeat visitors, not only first-time visitors.

## Decision

### Respond `302 Found`, not `301 Moved Permanently`

- `GET /{code}` returns `302 Found` with `Location: <long URL>` and `Cache-Control: no-store`.
  Unknown, disabled or expired codes return a structured `404` JSON error.
- `301 Moved Permanently` invites browsers and some intermediary caches to remember the redirect
  and skip the origin on later requests. That would (a) hide every repeat click from analytics,
  because the browser never asks the server again, and (b) defeat takedowns for anyone who has
  already cached the redirect: a disabled or malware link would keep resolving from the browser
  cache without consulting the API. `302 Found` marks the redirect as temporary, and
  `Cache-Control: no-store` explicitly forbids storing it, so every click reaches the API, is
  counted, and sees the current state including a takedown immediately.
- Accepted cost: repeat visitors hit the origin every time instead of being short-circuited by a
  browser cache. Cache-first Redis is what keeps those origin hits cheap.

### Bounded in-memory click queue (non-blocking enqueue)

- After a successful redirect lookup, the handler enqueues a click event (short code, timestamp
  and the click metadata available to the API) into a bounded buffered channel: the click queue,
  **default capacity 8192** per API replica.
- Enqueue is non-blocking. If the queue is full the event is dropped and
  `analytics_dropped_total` is incremented. The redirect response is never delayed, failed or
  blocked by analytics backpressure.

### Batch writer (1 s or 500 events)

- A background writer drains the queue and flushes to Postgres **every 1 second or as soon as 500
  events have accumulated**, whichever comes first. The batch size, flush
  interval, queue capacity (8192) and write timeout are configurable via `ANALYTICS_*` env vars;
  the defaults are 1 s / 500.
- Each flush groups events by the owning shard (consistent hash of the code, ADR 0002) and writes
  one batch per shard (multi-row INSERTs chunked at 250 rows), so click rows land on the same
  shard as the URL they belong to. A failure on one shard does not stop the others; the failed
  batch is dropped by design, one structured warning (event count and error only, no payloads) is
  logged, and the worker continues with the next batch.
- The API exposes three analytics metrics on `GET /metrics`:
  `analytics_events_written_total` (events persisted), `analytics_dropped_total` (events dropped
  because the queue was full) and `analytics_queue_depth` (current queue occupancy).

### Graceful shutdown

- On graceful shutdown the API stops accepting redirects, drains the queue and performs a final
  flush of buffered events before exiting. Normal deploys and restarts therefore do not discard
  clicks already accepted into the queue.
- A crash or forced kill skips the drain.

### Limits: analytics is best-effort

- The queue is in memory and per replica. Events buffered in a replica that crashes are lost.
- Under sustained overload, or while a Postgres shard is slow or unavailable, the queue fills and
  clicks are dropped by design, with `analytics_dropped_total` recording the loss. Redirects
  continue to succeed.
- This is deliberate: analytics is operational telemetry, not a billing or audit ledger. Click
  counts are approximate, and losing clicks under overload is preferred over slowing redirects.

## Consequences

### Positive

- Redirect latency is decoupled from Postgres analytics writes: after the target is resolved, the
  redirect does at most an in-memory enqueue.
- Click counts include repeat visitors, and takedowns take effect immediately, because nothing is
  served from a browser cache.
- Memory is bounded at 8192 queued events per replica; overload degrades analytics rather than
  redirects and is visible in metrics.
- Batching amortises Postgres write cost and routes each batch to the shard that owns the codes.

### Negative

- Analytics lag by up to about one second (the flush interval), longer under load.
- Clicks are lost on crash, and are dropped under overload or shard outage; there is no durable
  buffer or replay.
- Counts are best-effort and can drift; they are unsuitable as a system of record.
- `302` plus `no-store` sends every repeat click to the origin, unlike `301`, so redirect request
  volume is higher than with a permanently cached design.
- More machinery to maintain and test: queue, batch writer, drain logic and analytics metrics.
- Queue depth and drop counters are per replica and must be aggregated to describe the fleet.

## Alternatives considered

- **Synchronous Postgres write in the redirect handler**: lossless and simple to reason about,
  but adds a database round trip and shard dependency to every redirect, coupling redirect
  availability to analytics. Rejected.
- **`301 Moved Permanently`**: fewer origin hits, but browsers cache it indefinitely, so click
  counts collapse after the first visit and takedowns cannot recall cached redirects. Rejected.
- **External durable stream (Kafka, Kinesis)**: durable, replayable and naturally asynchronous,
  but introduces a large stateful system, extra operational cost and another network hop. Out of
  scope for this single-host Compose stack and rejected for now.
- **NGINX access-log analytics**: NGINX access logs are off; enabling them and shipping parsed
  logs would still require batch writes to Postgres, adds log volume on the hot path and gives no
  in-process drop metrics. Rejected.
- **Unbounded queue**: avoids drops in the short term but lets memory grow without bound during a
  Postgres outage, eventually crashing the API and turning an analytics failure into a redirect
  outage. Rejected.
- **Rejecting redirects when the queue is full**: makes loss explicit but couples redirect
  availability to analytics capacity, which is exactly what this ADR forbids. Rejected.

## Verification / Evidence

- **Behavioural contract (executed):** `internal/analytics` unit tests cover non-blocking enqueue
  and drop counting when the queue is full at capacity, batch flush on size and on the interval,
  drop reporting, failed-batch logging (event count and error only), and the final drain on
  `Close`. `internal/analytics/sink_test.go` verifies events are grouped per owning shard and a
  failing shard does not block the others. `internal/service` tests verify that a full queue drops
  the click without failing the resolve, that click metadata is sanitised (referrer/user-agent
  truncated and control characters stripped, client IP stored only as a salted hash), and that
  clicks are enqueued for both cache-hit and database-hit redirects. The live Postgres store test
  inserts a 600-event batch spanning three chunks.
- **Go test suite:** `go test ./...` runs the unit and concurrency tests; `go test -race -v ./...`
  adds the race detector on a machine with a C toolchain.
- **Load gates (once the stack is running):** `loadtest/smoke.js`, `loadtest/stable.js` and
  `loadtest/stress.js` run redirects with analytics active and report the
  `analytics_dropped_total` delta from teardown; a synchronous analytics write on the hot path
  would surface in the redirect latency thresholds. No benchmark numbers are claimed here: the
  tables in `docs/BENCHMARKS.md` are pending capture.
