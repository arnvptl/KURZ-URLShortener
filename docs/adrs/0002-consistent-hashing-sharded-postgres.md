# ADR 0002: Consistent-Hashing Sharded PostgreSQL

- **Status:** Accepted
- **Date:** 2027-01-01

## Context

URL records (code to long URL, expiry, disabled flag) and click analytics live in PostgreSQL. A
single instance is a scaling and failure bottleneck for writes and for cache-miss reads, so the
stack runs 3 PostgreSQL shards (shard 0, 1, 2 in Docker Compose). Placement must be deterministic:
given a short code, any API replica must know which shard owns it without asking another service.
Distribution must be even enough to avoid hotspots, and resharding must not move most of the data
the way `hash(code) % num_shards` does. Takedowns (`DELETE /api/v1/urls/{code}`) must stop
redirects immediately, and short codes must not be trivially enumerable. Non-goals: cross-shard
transactions, global list queries, automatic rebalancing, multi-region replication.

## Decision

### Consistent hash ring with 150 virtual nodes per shard

- The shard for a key is chosen by a consistent hash ring. Each of the 3 shards is represented on
  the ring by **150 virtual nodes** whose positions are derived with SHA-256; a short code is
  hashed with SHA-256 and assigned to the first virtual node at or after its position (wrapping
  around).
- Virtual nodes smooth the distribution. With one ring position per shard a 3-shard ring is
  easily lopsided; 150 positions per shard gives every shard many small arcs, so each shard's
  expected share is 1/3 with low variance. This is verified by a uniformity test requiring each
  shard's share of a large sample of keys to stay within **±15%** of the uniform share.
- `hash(code) % num_shards` is rejected: when the shard count changes from N to N+1, roughly
  N/(N+1) of all keys change shard (3 to 4 moves about 75%), and modulo offers no mechanism to
  move only the affected keys. On the ring, adding a shard only moves keys that fall in the arcs
  adjacent to the new shard's virtual nodes, roughly 1/(N+1) of keys (about 25% for 3 to 4).

### Routing: every operation is scoped by code

The owning shard is always derived from the **short code**, never from the long URL, the client,
or insertion order:

- **Create (`POST /api/v1/shorten`)**: a unique integer id is taken from the range-allocated id
  allocator, which lives on **shard 0**. The id is turned into a 7-character Base62 code (below),
  the ring maps that code to its owning shard, and the URL row is written to that shard. The
  allocator stays on shard 0 regardless of which shard ends up owning the URL.
- **Read (`GET /{code}`)**: Redis is consulted first (cache-aside, below). On a miss, the API hashes
  the code onto the ring and reads the row from the owning shard. The ring lookup is in-process
  arithmetic with no extra network hop.
- **Click analytics**: each click event carries the code; the batch writer groups events by the
  shard that owns the code and writes each group to that shard (see ADR 0003).
- **Takedown (`DELETE /api/v1/urls/{code}`)**: the owning shard marks the row disabled, then the
  Redis cache entry is purged (below).

Because every request is scoped to one code, every request touches exactly one shard; the API
needs no cross-shard transactions or scatter-gather queries.

### Redis cache-aside and negative caching

- `url:{code}` in Redis holds the resolved redirect target. Its TTL is 7 days, capped by the URL's
  own expiry: `min(7 days, expires_at - now)`. An already-expired URL is not cached.
- On a cache miss, the API reads the owning shard. A valid URL is written back to Redis with the
  TTL above and served as a 302. A missing, expired or disabled URL produces a 404 JSON error and
  a **negative cache entry for 60 seconds** so enumeration scans hit Redis instead of Postgres.
- `POST /api/v1/shorten` caches newly created URLs in Redis (write-through) on create as well.

### Takedown: disable in shard first, then purge cache; 503 if purge fails

1. Route the code to its shard and mark the row disabled in Postgres (the source of truth).
2. Purge `url:{code}` from Redis.
3. Return `204 No Content` only if both steps succeeded.

If the purge fails, the API returns **`503`** rather than `204`. The disable is already durable,
so a retry is safe and idempotent; returning `503` tells the caller the takedown is incomplete and
must be retried. Returning `204` after a failed purge would silently leave a live cache entry
serving a disabled link for up to the 7-day TTL. Once the purge succeeds (or on any later cache
miss) reads go to Postgres, see the disabled row and return `404`.

The two steps are not atomic across Postgres and Redis. A redirect racing between step 1 and step
2 can still be answered from cache, and after a failed step 2 that window lasts until a retry
succeeds (or the entry expires). The `503` makes that failure visible to the caller instead of
hiding it.

### Non-enumerable 7-character Base62 codes

- Codes are 7 characters of Base62, giving `62^7 = 3,521,614,606,208` possible values. Sequential
  ids from the shard-0 range allocator (ids are handed out in blocks of 1000 and reserved in
  Postgres with a single atomic upsert, so ids are never reused) are mapped into that space by a
  **keyed 4-round balanced Feistel permutation with cycle-walking**. Round keys are derived from
  `CODE_PERMUTATION_KEY` (a required secret of at least 16 bytes) with SHA-256; the network works
  on a 42-bit domain (`2^42 > 62^7`), and cycle walking re-applies the permutation to out-of-range
  outputs until the value falls below `62^7`. That makes Encode a bijection on `[0, 62^7)` with an
  exact inverse (Decode), so unique ids yield unique codes.
- The range allocator guarantees uniqueness without a distributed lock per code; the keyed
  permutation makes consecutive ids produce scattered codes, so codes cannot be enumerated by
  incrementing or decrementing a known code, and allocation order is not visible in the code.
  Changing `CODE_PERMUTATION_KEY` changes every generated code, so it is treated as long-lived
  deployment secret (existing codes are stored as-is and still resolve).
- Limit of the guarantee: this is a keyed permutation, not authenticated encryption. It defeats
  sequential enumeration and scanning patterns; it does not make a code secret from anyone who
  already has it, and random guessing remains possible (blunted by the 60 s negative cache).
  Non-enumerability here means "not walkable in order", not "unguessable".

## Consequences

### Positive

- Every request is single-shard: no distributed transactions or cross-shard joins on the request
  path.
- Resharding moves only roughly 1/(N+1) of keys instead of nearly all of them.
- 150 virtual nodes per shard give even distribution within the tested ±15% tolerance.
- Cache-aside keeps hot redirects in Redis with a 7-day TTL capped by URL expiry; negative caching
  shields Postgres from enumeration scans.
- Takedown fails loudly (`503`) instead of silently serving a disabled link from cache.
- Codes are unique, non-sequential and compact without a per-request global lock.

### Negative

- Ring placement is probabilistic: uniformity holds over large samples (tested) but is not a
  hard per-key-set guarantee, and tiny code sets can still be lopsided.
- Changing the shard count still requires a migration to move the keys in the affected arcs; there
  is no automatic resharding or rebalancing tool in this project.
- Cross-shard features (listing all URLs, fleet-wide counts, multi-URL transactions) are not
  supported without a new scatter-gather layer.
- Takedown spans two systems and is not atomic; concurrent redirects during the gap can still be
  served from cache, and a failed purge depends on the caller retrying after the `503`.
- The id allocator on shard 0 is a single logical dependency for creating new URLs: if shard 0 is
  unavailable, creation stops even though existing codes on shards 1 and 2 still resolve.
- The Feistel permutation provides obfuscation, not cryptographic secrecy.

## Alternatives considered

- **`hash(code) % num_shards`**: trivial, but moves about 75% of keys on a 3 to 4 shard change and
  has no partial rebalancing. Rejected: placement must come from the consistent hash ring.
- **Range or prefix sharding (e.g. by first character of the code)**: easy range scans, but needs
  manual split points and a routing table, and is prone to hot ranges with skewed keys. Rejected.
- **Single Postgres instance**: simplest, supports cross-URL queries, but no horizontal write
  headroom and a single failure domain. Rejected: three shards spread write load and failure domains.
- **Rendezvous (highest-random-weight) hashing**: comparable resharding behaviour without a ring,
  but the ring with 150 virtual nodes is simpler to reason about and compare across implementations. Not chosen.
- **Directory service mapping code to shard (in Redis or a database)**: flexible placement and
  easy moves, but adds a lookup hop and another stateful dependency on the hot path. Rejected.
- **Sequential, unpermuted codes**: simplest generator, but enumerable by anyone who creates one
  URL. Rejected in favour of the range-allocated id plus Feistel permutation.

## Verification / Evidence

- **Ring tests (executed):** `internal/hashing` unit tests verify deterministic placement (same
  code maps to the same shard, independent of shard input order), 150 virtual nodes per shard,
  minimal key movement when a shard is added, and a distribution-uniformity test over 60,000 keys
  asserting each shard's share stays within ±15% of the uniform share.
- **Generator tests (executed):** `internal/base62` tests check Base62 round trips, the Feistel
  permutation's bijectivity and inverse, key sensitivity, non-sequential output, and the range
  allocator's exact-source-call accounting, failure handling and concurrency behaviour against an
  in-memory allocator source. `internal/service` tests cover generated-code collision retry and
  allocation via the ring.
- **Live Postgres tests (executed against one local Postgres 16 container; gated by
  `TEST_POSTGRES_DSN`):** `internal/pg/live_test.go` covers connect/SCRAM auth, parameterised
  queries, transactions, unique-violation mapping and pool concurrency; `internal/store/live_test.go`
  covers idempotent `EnsureSchema`, URL insert/get round trips (including expiry and custom alias),
  duplicate-code `ErrCodeExists`, idempotent disable, atomic non-overlapping `NextRange` under 16
  concurrent workers, and chunked `InsertClicks` of 600 events. The 3-shard Compose topology
  itself is started by `docker compose up`; the service layer (ring routing, cache-first
  resolve, takedown ordering, negative caching) is covered by `internal/service` tests with
  in-memory fakes. `go test ./...` runs the full suite; `go test -race -v ./...` adds the race
  detector on a machine with a C toolchain.
- **Load gates (once the stack is running):** redirect cache hit rate and latency on hits versus misses are
  measured only by `loadtest/*.js` through NGINX; the benchmark tables in `docs/BENCHMARKS.md` are
  pending capture.
