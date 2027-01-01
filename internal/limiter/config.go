// Package limiter implements the distributed rate limiter core: atomic Redis
// Lua scripts, SHA-cached script execution (EVALSHA with EVAL fallback), a
// per-route failure policy backed by a circuit breaker, and HTTP middleware.
package limiter

import (
	"fmt"
	"math"
	"regexp"
	"time"
)

// Algorithm selects the rate-limiting algorithm for a route.
type Algorithm string

const (
	// AlgorithmTokenBucket enforces an average refill rate while allowing bursts
	// up to Burst tokens. Used for GET /{code} (fail_open).
	AlgorithmTokenBucket Algorithm = "token_bucket"
	// AlgorithmSlidingWindowCounter is a weighted two-window approximation. Used
	// for POST /api/v1/shorten (fail_closed).
	AlgorithmSlidingWindowCounter Algorithm = "sliding_window_counter"
)

// FailurePolicy decides what happens to a request when the limiter cannot get
// an answer from Redis (timeout, outage, or open circuit breaker).
type FailurePolicy string

const (
	// FailOpen allows the request. Appropriate for redirects, where serving a
	// stale or missing rate-limit decision is better than an outage.
	FailOpen FailurePolicy = "fail_open"
	// FailClosed rejects the request with 503. Appropriate for writes that must
	// not go unmetered during a Redis outage.
	FailClosed FailurePolicy = "fail_closed"
)

// Validation limits. They keep all Lua integer arithmetic comfortably inside
// the exact range of IEEE-754 doubles (2^53) and bound per-key memory.
const (
	maxBurst      = 10_000_000
	maxLimit      = 1_000_000
	maxRefillRate = 10_000_000.0
	minWindow     = time.Millisecond
	maxWindow     = time.Hour
)

var routeNameRE = regexp.MustCompile(`^[A-Za-z0-9_.-]{1,64}$`)

// RouteConfig is the per-route rate-limiter configuration.
//
// Token bucket routes set Burst and RefillRate and leave Limit and Window zero.
// Sliding window routes set Limit and Window and leave Burst and RefillRate
// zero. Validate rejects mixed or missing parameters so a misconfiguration can
// never silently use the wrong fields.
type RouteConfig struct {
	// Route is the logical route name used in keys, logs and metric labels
	// (for example "redirect" or "shorten"). Allowed characters: A-Z a-z 0-9 _ . -
	Route string
	// Algorithm selects token_bucket or sliding_window_counter.
	Algorithm Algorithm
	// FailurePolicy selects fail_open or fail_closed.
	FailurePolicy FailurePolicy

	// Burst is the token bucket capacity (maximum burst), >= 1. token_bucket only.
	Burst int
	// RefillRate is the token bucket refill rate in tokens per second, > 0. token_bucket only.
	RefillRate float64

	// Limit is the maximum requests per Window, >= 1. sliding_window_counter only.
	Limit int
	// Window is the sliding window length in [1ms, 1h]. sliding_window_counter only.
	Window time.Duration
}

// Validate checks the configuration for consistency.
func (c RouteConfig) Validate() error {
	if !routeNameRE.MatchString(c.Route) {
		return fmt.Errorf("limiter: invalid route name %q (want [A-Za-z0-9_.-]{1,64})", c.Route)
	}
	switch c.FailurePolicy {
	case FailOpen, FailClosed:
	default:
		return fmt.Errorf("limiter: route %q: invalid failure policy %q", c.Route, c.FailurePolicy)
	}
	switch c.Algorithm {
	case AlgorithmTokenBucket:
		if c.Burst < 1 || c.Burst > maxBurst {
			return fmt.Errorf("limiter: route %q: token_bucket Burst must be in [1, %d]", c.Route, maxBurst)
		}
		if math.IsNaN(c.RefillRate) || math.IsInf(c.RefillRate, 0) || c.RefillRate <= 0 || c.RefillRate > maxRefillRate {
			return fmt.Errorf("limiter: route %q: token_bucket RefillRate must be in (0, %g]", c.Route, maxRefillRate)
		}
		if c.Limit != 0 || c.Window != 0 {
			return fmt.Errorf("limiter: route %q: Limit/Window are only valid for sliding_window_counter", c.Route)
		}
	case AlgorithmSlidingWindowCounter:
		if c.Limit < 1 || c.Limit > maxLimit {
			return fmt.Errorf("limiter: route %q: sliding_window_counter Limit must be in [1, %d]", c.Route, maxLimit)
		}
		if c.Window < minWindow || c.Window > maxWindow {
			return fmt.Errorf("limiter: route %q: sliding_window_counter Window must be in [%v, %v]", c.Route, minWindow, maxWindow)
		}
		if c.Burst != 0 || c.RefillRate != 0 {
			return fmt.Errorf("limiter: route %q: Burst/RefillRate are only valid for token_bucket", c.Route)
		}
	default:
		return fmt.Errorf("limiter: route %q: invalid algorithm %q", c.Route, c.Algorithm)
	}
	return nil
}

// LimitValue returns the value advertised in X-RateLimit-Limit: the burst
// capacity for token_bucket, or the per-window request limit otherwise.
func (c RouteConfig) LimitValue() int {
	if c.Algorithm == AlgorithmTokenBucket {
		return c.Burst
	}
	return c.Limit
}
