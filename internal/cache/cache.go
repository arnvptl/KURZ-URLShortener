// Package cache is the Redis read-through cache for short links.
//
// Key layout:
//
//	url:{code}  -> long URL (positive cache, default 7 days, capped by URL expiry)
//	neg:{code}  -> "1" (negative cache for not-found/disabled/expired codes, 60s)
//
// Every Redis operation is bounded by a short timeout. Callers on the redirect
// path treat errors as cache misses and fall back to Postgres; only Purge
// (takedown) surfaces errors to its caller, because serving a stale cached
// redirect after a takedown would be worse than asking the caller to retry.
package cache

import (
	"context"
	"errors"
	"fmt"
	"time"

	"shortener/internal/redisclient"
)

const (
	// DefaultMaxTTL is the 7-day positive cache TTL from the specification.
	DefaultMaxTTL = 7 * 24 * time.Hour
	// DefaultNegativeTTL blunts enumeration scans by caching misses for 60s.
	DefaultNegativeTTL = 60 * time.Second
	// DefaultTimeout bounds one cache round trip on the request path.
	DefaultTimeout = 25 * time.Millisecond

	positivePrefix = "url:"
	negativePrefix = "neg:"
	negativeValue  = "1"
)

// Cache is a thin, concurrency-safe wrapper over redisclient for URL lookups.
type Cache struct {
	client  *redisclient.Client
	timeout time.Duration
	maxTTL  time.Duration
	negTTL  time.Duration
}

// Option customises a Cache.
type Option func(*Cache)

// WithMaxTTL overrides the positive cache TTL cap (default 7 days).
func WithMaxTTL(d time.Duration) Option { return func(c *Cache) { c.maxTTL = d } }

// WithNegativeTTL overrides the negative cache TTL (default 60s).
func WithNegativeTTL(d time.Duration) Option { return func(c *Cache) { c.negTTL = d } }

// WithTimeout overrides the per-operation Redis timeout (default 25ms).
func WithTimeout(d time.Duration) Option { return func(c *Cache) { c.timeout = d } }

// New validates options and returns a Cache. No network I/O happens here.
func New(client *redisclient.Client, opts ...Option) (*Cache, error) {
	if client == nil {
		return nil, errors.New("cache: nil redis client")
	}
	c := &Cache{client: client, timeout: DefaultTimeout, maxTTL: DefaultMaxTTL, negTTL: DefaultNegativeTTL}
	for _, opt := range opts {
		if opt != nil {
			opt(c)
		}
	}
	if c.timeout <= 0 || c.maxTTL <= 0 || c.negTTL <= 0 {
		return nil, errors.New("cache: timeout and TTLs must be positive")
	}
	return c, nil
}

// PositiveKey returns the positive cache key for code.
func PositiveKey(code string) string { return positivePrefix + code }

// NegativeKey returns the negative cache key for code.
func NegativeKey(code string) string { return negativePrefix + code }

// PositiveTTL computes how long a positive entry may be cached: the smaller of
// maxTTL and the URL's remaining lifetime (0 when the URL is already expired or
// about to expire within a second, in which case it must not be cached).
func PositiveTTL(now time.Time, expiresAt *time.Time, maxTTL time.Duration) time.Duration {
	ttl := maxTTL
	if expiresAt != nil {
		remaining := expiresAt.Sub(now)
		if remaining < time.Second {
			return 0
		}
		if remaining < ttl {
			ttl = remaining
		}
	}
	// Round down to whole seconds so the cache entry never outlives the URL.
	ttl = ttl.Truncate(time.Second)
	if ttl < time.Second {
		return 0
	}
	return ttl
}

// GetURL returns the cached long URL. found is false for a cache miss.
func (c *Cache) GetURL(ctx context.Context, code string) (value string, found bool, err error) {
	opCtx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	value, found, err = c.client.Get(opCtx, PositiveKey(code))
	if err != nil {
		return "", false, fmt.Errorf("cache: get %s: %w", PositiveKey(code), err)
	}
	return value, found, nil
}

// SetURL caches longURL for code with the given TTL, rounded down to whole
// seconds. TTLs under one second are ignored (returns nil without I/O).
func (c *Cache) SetURL(ctx context.Context, code, longURL string, ttl time.Duration) error {
	secs := int64(ttl / time.Second)
	if secs < 1 {
		return nil
	}
	opCtx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	if err := c.client.SetEX(opCtx, PositiveKey(code), longURL, time.Duration(secs)*time.Second); err != nil {
		return fmt.Errorf("cache: set %s: %w", PositiveKey(code), err)
	}
	return nil
}

// GetNegative reports whether code is currently negative-cached.
func (c *Cache) GetNegative(ctx context.Context, code string) (bool, error) {
	opCtx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	_, found, err := c.client.Get(opCtx, NegativeKey(code))
	if err != nil {
		return false, fmt.Errorf("cache: get %s: %w", NegativeKey(code), err)
	}
	return found, nil
}

// SetNegative caches a 404 for the negative TTL (60s by default).
func (c *Cache) SetNegative(ctx context.Context, code string) error {
	opCtx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	ttl := c.negTTL
	// SET EX takes whole seconds; round up so the entry lives at least negTTL.
	secs := int64((ttl + time.Second - 1) / time.Second)
	if secs < 1 {
		secs = 1
	}
	if err := c.client.SetEX(opCtx, NegativeKey(code), negativeValue, time.Duration(secs)*time.Second); err != nil {
		return fmt.Errorf("cache: set %s: %w", NegativeKey(code), err)
	}
	return nil
}

// DeleteNegative removes only the negative cache entry (used after a URL with
// this code is created, so a previously cached 404 cannot hide the new link).
func (c *Cache) DeleteNegative(ctx context.Context, code string) error {
	opCtx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	if _, err := c.client.Del(opCtx, NegativeKey(code)); err != nil {
		return fmt.Errorf("cache: delete %s: %w", NegativeKey(code), err)
	}
	return nil
}

// Purge actively deletes both cache entries for code. Unlike reads and writes
// on the redirect path, a Purge error is returned to the caller: during a
// takedown a still-warm positive entry must not silently keep serving the URL,
// so the DELETE handler turns this error into 503 and the caller retries.
func (c *Cache) Purge(ctx context.Context, code string) error {
	opCtx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	if _, err := c.client.Del(opCtx, PositiveKey(code), NegativeKey(code)); err != nil {
		return fmt.Errorf("cache: purge %s: %w", code, err)
	}
	return nil
}
