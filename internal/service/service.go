// Package service implements the URL shortener use cases on top of the
// consistent hash ring, the sharded stores, the Redis cache, the Base62 code
// generator and the click analytics queue. It contains no HTTP or SQL details,
// which keeps the rules (validation, TTLs, takedown ordering) unit-testable.
package service

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"shortener/internal/analytics"
	"shortener/internal/base62"
	"shortener/internal/cache"
	"shortener/internal/hashing"
	"shortener/internal/store"
)

// Sentinel errors returned by Service methods.
var (
	// ErrNotFound means the code does not exist, is disabled, or has expired.
	ErrNotFound = errors.New("service: url not found")
	// ErrAliasTaken means the requested custom alias already exists.
	ErrAliasTaken = errors.New("service: alias already taken")
	// ErrCachePurgeFailed means the URL was disabled in Postgres but the Redis
	// cache could not be purged. Callers should surface 503 so the client can
	// retry the idempotent DELETE until the cache entry is definitely gone.
	ErrCachePurgeFailed = errors.New("service: cache purge failed")
)

// Defaults for Service configuration.
const (
	// DefaultCacheTTL is the positive Redis cache TTL (7 days).
	DefaultCacheTTL = 7 * 24 * time.Hour
	// DefaultRangeSize is how many ids are reserved from Postgres per round trip.
	DefaultRangeSize = 1000
	// maxCodeAttempts bounds retries when a generated code is reserved or
	// (theoretically) collides with an existing row.
	maxCodeAttempts = 5
)

// Store is the subset of store.Shard used by the service. It exists so the
// service can be unit-tested with in-memory fakes.
type Store interface {
	InsertURL(ctx context.Context, u store.URL) error
	GetURL(ctx context.Context, code string) (*store.URL, error)
	DisableURL(ctx context.Context, code string) (bool, error)
	NextRange(ctx context.Context, size int64) (int64, error)
}

// Cache is the subset of cache.Cache used by the service.
type Cache interface {
	GetURL(ctx context.Context, code string) (value string, found bool, err error)
	SetURL(ctx context.Context, code, longURL string, ttl time.Duration) error
	GetNegative(ctx context.Context, code string) (bool, error)
	SetNegative(ctx context.Context, code string) error
	DeleteNegative(ctx context.Context, code string) error
	Purge(ctx context.Context, code string) error
}

// ClickSink accepts click events without blocking (analytics.Queue).
type ClickSink interface {
	Enqueue(ev analytics.Event) bool
}

// Config configures a Service.
type Config struct {
	// Ring maps every code to its shard. Required.
	Ring *hashing.Ring
	// Shards holds one Store per shard ID in Ring.Shards(). Required.
	Shards map[string]Store
	// Cache is the Redis read-through cache. Required.
	Cache Cache
	// Queue receives click events on redirect. Optional (nil disables analytics).
	Queue ClickSink
	// Generator produces 7-character codes from unique ids. Required.
	Generator *base62.Generator
	// CacheTTL caps positive cache entries. Default 7 days.
	CacheTTL time.Duration
	// RangeSize is the id block reserved per allocator round trip. Default 1000.
	RangeSize int64
	// Now is the clock (tests). Defaults to time.Now.
	Now func() time.Time
	// Logger receives structured debug/warn messages. Defaults to a discard logger.
	Logger *slog.Logger
}

// Service is safe for concurrent use.
type Service struct {
	ring      *hashing.Ring
	shards    map[string]Store
	generator *base62.Generator
	allocator *base62.Allocator
	cache     Cache
	queue     ClickSink
	cacheTTL  time.Duration
	now       func() time.Time
	log       *slog.Logger
}

// New validates cfg and builds the service. The range allocator reserves ids
// from the first shard in ring order (shard-0 in the deployment).
func New(cfg Config) (*Service, error) {
	if cfg.Ring == nil {
		return nil, errors.New("service: nil hash ring")
	}
	if cfg.Generator == nil {
		return nil, errors.New("service: nil code generator")
	}
	if cfg.Cache == nil {
		return nil, errors.New("service: nil cache")
	}
	shardIDs := cfg.Ring.Shards()
	if len(shardIDs) == 0 {
		return nil, errors.New("service: hash ring has no shards")
	}
	shards := make(map[string]Store, len(shardIDs))
	for _, id := range shardIDs {
		st, ok := cfg.Shards[id]
		if !ok || st == nil {
			return nil, fmt.Errorf("service: no store for shard %q", id)
		}
		shards[id] = st
	}
	if cfg.CacheTTL < 0 {
		return nil, errors.New("service: CacheTTL must be >= 0")
	}
	if cfg.CacheTTL == 0 {
		cfg.CacheTTL = DefaultCacheTTL
	}
	if cfg.RangeSize < 0 {
		return nil, errors.New("service: RangeSize must be >= 1")
	}
	if cfg.RangeSize == 0 {
		cfg.RangeSize = DefaultRangeSize
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.New(slog.DiscardHandler)
	}
	allocator, err := base62.NewAllocator(shards[shardIDs[0]], cfg.RangeSize)
	if err != nil {
		return nil, fmt.Errorf("service: allocator: %w", err)
	}
	return &Service{
		ring:      cfg.Ring,
		shards:    shards,
		generator: cfg.Generator,
		allocator: allocator,
		cache:     cfg.Cache,
		queue:     cfg.Queue,
		cacheTTL:  cfg.CacheTTL,
		now:       cfg.Now,
		log:       cfg.Logger,
	}, nil
}

// CreateInput is the validated input for Shorten.
type CreateInput struct {
	LongURL    string
	Alias      string
	TTLSeconds *int64
}

// CreateResult is returned by Shorten. ShortURL is assembled by the HTTP layer
// because it depends on the public base URL.
type CreateResult struct {
	Code      string
	LongURL   string
	ExpiresAt *time.Time
}

// Shorten validates the input, inserts the URL on the shard that owns its code
// (custom alias or generated 7-char code) and warms the Redis cache.
//
// Validation failures are *ValidationError; a duplicate alias is ErrAliasTaken.
func (s *Service) Shorten(ctx context.Context, in CreateInput) (CreateResult, error) {
	longURL, err := ValidateLongURL(in.LongURL)
	if err != nil {
		return CreateResult{}, err
	}
	if err := ValidateTTLSeconds(in.TTLSeconds); err != nil {
		return CreateResult{}, err
	}
	now := s.now().UTC()
	var expiresAt *time.Time
	if in.TTLSeconds != nil {
		t := now.Add(time.Duration(*in.TTLSeconds) * time.Second)
		expiresAt = &t
	}

	if in.Alias != "" {
		if err := ValidateAlias(in.Alias); err != nil {
			return CreateResult{}, err
		}
		if err := s.insert(ctx, in.Alias, longURL, expiresAt, true); err != nil {
			return CreateResult{}, err
		}
		s.warmCache(ctx, in.Alias, longURL, now, expiresAt)
		return CreateResult{Code: in.Alias, LongURL: longURL, ExpiresAt: expiresAt}, nil
	}

	for attempt := 0; attempt < maxCodeAttempts; attempt++ {
		id, err := s.allocator.Next(ctx)
		if err != nil {
			return CreateResult{}, fmt.Errorf("service: allocate short code id: %w", err)
		}
		if id < 0 || uint64(id) >= base62.Space {
			return CreateResult{}, errors.New("service: short code id space exhausted")
		}
		code, err := s.generator.Encode(uint64(id))
		if err != nil {
			return CreateResult{}, fmt.Errorf("service: encode short code: %w", err)
		}
		if isReservedCode(code) {
			// Astronomically rare (three reserved words out of 62^7 codes), but
			// such a code would be shadowed by a static route, so skip it.
			continue
		}
		err = s.insert(ctx, code, longURL, expiresAt, false)
		if errors.Is(err, ErrAliasTaken) {
			// A generated code collided with an existing row. The id is still
			// consumed (ids are never reused); try the next one.
			s.log.Warn("generated short code collided with existing row; retrying", "attempt", attempt+1)
			continue
		}
		if err != nil {
			return CreateResult{}, err
		}
		s.warmCache(ctx, code, longURL, now, expiresAt)
		return CreateResult{Code: code, LongURL: longURL, ExpiresAt: expiresAt}, nil
	}
	return CreateResult{}, errors.New("service: could not allocate a unique short code")
}

// insert writes the URL row to the shard that owns code. Duplicate codes map
// to ErrAliasTaken (for custom aliases the caller reports 409).
func (s *Service) insert(ctx context.Context, code, longURL string, expiresAt *time.Time, customAlias bool) error {
	shard, err := s.shardFor(code)
	if err != nil {
		return err
	}
	err = shard.InsertURL(ctx, store.URL{
		Code:        code,
		LongURL:     longURL,
		ExpiresAt:   expiresAt,
		CustomAlias: customAlias,
	})
	if errors.Is(err, store.ErrCodeExists) {
		return ErrAliasTaken
	}
	if err != nil {
		return fmt.Errorf("service: create url %s: %w", code, err)
	}
	return nil
}

// warmCache caches the new URL (TTL capped by its expiry) and clears any
// negative cache entry left by an earlier 404 lookup. Both are best-effort: the
// row is already durably stored and Resolve falls back to Postgres on a miss.
func (s *Service) warmCache(ctx context.Context, code, longURL string, now time.Time, expiresAt *time.Time) {
	if ttl := cache.PositiveTTL(now, expiresAt, s.cacheTTL); ttl > 0 {
		if err := s.cache.SetURL(ctx, code, longURL, ttl); err != nil {
			s.log.Debug("cache warm failed; redirect will fall back to Postgres", "code", code)
		}
	}
	if err := s.cache.DeleteNegative(ctx, code); err != nil {
		s.log.Debug("negative cache cleanup failed", "code", code)
	}
}

// ResolveKind is the outcome class of Resolve.
type ResolveKind int

const (
	// ResolveNotFound means the code is unknown, disabled or expired (404). It
	// is the zero value so an error result can never be mistaken for a
	// redirect.
	ResolveNotFound ResolveKind = iota
	// ResolveFound means the URL is active and LongURL should be returned in a 302.
	ResolveFound
)

// ClickMeta is optional redirect metadata attached to the async click event.
type ClickMeta struct {
	Referrer  string
	UserAgent string
	IPHash    string
}

// ResolveResult is returned by Resolve. CacheHit reports whether the decision
// (positive or negative) came from Redis; handlers use it for cache metrics.
type ResolveResult struct {
	Kind     ResolveKind
	LongURL  string
	CacheHit bool
}

// Resolve implements the cache-first redirect lookup:
//
//  1. positive cache url:{code} -> found
//  2. negative cache neg:{code} -> 404 (blunts enumeration scans)
//  3. Postgres shard selected by the consistent hash ring
//     - missing/disabled/expired -> negative-cache 60s, 404
//     - active -> positive-cache (min of 7 days and remaining TTL), found
//
// Redis errors are treated as cache misses so an outage never blocks redirects;
// Postgres errors are returned so an outage is a 5xx rather than a false 404.
// A found URL enqueues a click event without blocking.
func (s *Service) Resolve(ctx context.Context, code string, meta ClickMeta) (ResolveResult, error) {
	if !validCode(code) {
		return ResolveResult{Kind: ResolveNotFound}, nil
	}

	if longURL, ok, err := s.cache.GetURL(ctx, code); err == nil && ok && longURL != "" {
		s.enqueueClick(code, meta)
		return ResolveResult{Kind: ResolveFound, LongURL: longURL, CacheHit: true}, nil
	}
	if neg, err := s.cache.GetNegative(ctx, code); err == nil && neg {
		return ResolveResult{Kind: ResolveNotFound, CacheHit: true}, nil
	}

	shard, err := s.shardFor(code)
	if err != nil {
		return ResolveResult{Kind: ResolveNotFound}, err
	}
	row, err := shard.GetURL(ctx, code)
	if errors.Is(err, store.ErrNotFound) {
		s.cacheNegative(ctx, code)
		return ResolveResult{Kind: ResolveNotFound}, nil
	}
	if err != nil {
		// Do NOT negative-cache database errors: that would turn a short outage
		// into a minute of false 404s for valid links.
		return ResolveResult{Kind: ResolveNotFound}, fmt.Errorf("service: resolve %s: %w", code, err)
	}

	now := s.now().UTC()
	if row.Disabled {
		s.cacheNegative(ctx, code)
		return ResolveResult{Kind: ResolveNotFound}, nil
	}
	if row.ExpiresAt != nil && !now.Before(*row.ExpiresAt) {
		s.cacheNegative(ctx, code)
		return ResolveResult{Kind: ResolveNotFound}, nil
	}

	if ttl := cache.PositiveTTL(now, row.ExpiresAt, s.cacheTTL); ttl > 0 {
		if err := s.cache.SetURL(ctx, code, row.LongURL, ttl); err != nil {
			s.log.Debug("cache fill failed; serving from Postgres", "code", code)
		}
	}
	s.enqueueClick(code, meta)
	return ResolveResult{Kind: ResolveFound, LongURL: row.LongURL}, nil
}

// Delete marks the URL disabled in its Postgres shard and then purges the
// Redis cache. The database is the source of truth and is updated first.
//
// If the cache purge fails, Delete returns ErrCachePurgeFailed (wrapped) even
// though the row is already disabled. DELETE is idempotent, so retrying it will
// find the row, attempt the purge again, and succeed once Redis is reachable.
func (s *Service) Delete(ctx context.Context, code string) error {
	if !validCode(code) {
		return ErrNotFound
	}
	shard, err := s.shardFor(code)
	if err != nil {
		return err
	}
	exists, err := shard.DisableURL(ctx, code)
	if err != nil {
		return fmt.Errorf("service: delete %s: %w", code, err)
	}
	if !exists {
		return ErrNotFound
	}
	if err := s.cache.Purge(ctx, code); err != nil {
		return fmt.Errorf("%w: %w", ErrCachePurgeFailed, err)
	}
	return nil
}

// enqueueClick offers a click event to the queue. Enqueue is non-blocking and
// its return value is deliberately ignored: a full queue drops the event and
// the queue increments its dropped counter. Redirects are never slowed by
// analytics.
func (s *Service) enqueueClick(code string, meta ClickMeta) {
	if s.queue == nil {
		return
	}
	_ = s.queue.Enqueue(analytics.Event{
		Code:      code,
		ClickedAt: s.now().UTC(),
		Referrer:  SanitizeClickText(meta.Referrer, MaxClickReferrerLen),
		UserAgent: SanitizeClickText(meta.UserAgent, MaxClickUserAgentLen),
		IPHash:    meta.IPHash,
	})
}

func (s *Service) cacheNegative(ctx context.Context, code string) {
	if err := s.cache.SetNegative(ctx, code); err != nil {
		s.log.Debug("negative cache fill failed", "code", code)
	}
}

func (s *Service) shardFor(code string) (Store, error) {
	shardID := s.ring.ShardFor(code)
	shard, ok := s.shards[shardID]
	if !ok {
		return nil, fmt.Errorf("service: no store for shard %q (ring changed after startup?)", shardID)
	}
	return shard, nil
}
