package limiter

import (
	"math"
	"testing"
	"time"
)

func validTokenBucket() RouteConfig {
	return RouteConfig{
		Route:         "redirect",
		Algorithm:     AlgorithmTokenBucket,
		FailurePolicy: FailOpen,
		Burst:         200,
		RefillRate:    100,
	}
}

func validSlidingWindow() RouteConfig {
	return RouteConfig{
		Route:         "shorten",
		Algorithm:     AlgorithmSlidingWindowCounter,
		FailurePolicy: FailClosed,
		Limit:         20,
		Window:        time.Minute,
	}
}

func TestRouteConfigValidateAcceptsValidConfigs(t *testing.T) {
	if err := validTokenBucket().Validate(); err != nil {
		t.Fatalf("token bucket config rejected: %v", err)
	}
	if err := validSlidingWindow().Validate(); err != nil {
		t.Fatalf("sliding window config rejected: %v", err)
	}
	// Boundary values.
	boundary := []RouteConfig{
		{Route: "r", Algorithm: AlgorithmTokenBucket, FailurePolicy: FailOpen, Burst: 1, RefillRate: 0.001},
		{Route: "r_1.2-3", Algorithm: AlgorithmTokenBucket, FailurePolicy: FailClosed, Burst: maxBurst, RefillRate: maxRefillRate},
		{Route: "s", Algorithm: AlgorithmSlidingWindowCounter, FailurePolicy: FailClosed, Limit: 1, Window: time.Millisecond},
		{Route: "s", Algorithm: AlgorithmSlidingWindowCounter, FailurePolicy: FailOpen, Limit: maxLimit, Window: time.Hour},
	}
	for i, c := range boundary {
		if err := c.Validate(); err != nil {
			t.Errorf("boundary config %d rejected: %v", i, err)
		}
	}
}

func TestRouteConfigValidateRejects(t *testing.T) {
	mod := func(base RouteConfig, f func(*RouteConfig)) RouteConfig {
		c := base
		f(&c)
		return c
	}
	cases := map[string]RouteConfig{
		"empty route":               mod(validTokenBucket(), func(c *RouteConfig) { c.Route = "" }),
		"route with colon":          mod(validTokenBucket(), func(c *RouteConfig) { c.Route = "a:b" }),
		"route with brace":          mod(validTokenBucket(), func(c *RouteConfig) { c.Route = "a{b" }),
		"route too long":            mod(validTokenBucket(), func(c *RouteConfig) { c.Route = string(make([]byte, 65)) }),
		"unknown algorithm":         mod(validTokenBucket(), func(c *RouteConfig) { c.Algorithm = "leaky_bucket" }),
		"empty algorithm":           mod(validTokenBucket(), func(c *RouteConfig) { c.Algorithm = "" }),
		"unknown policy":            mod(validTokenBucket(), func(c *RouteConfig) { c.FailurePolicy = "fail_sometimes" }),
		"empty policy":              mod(validTokenBucket(), func(c *RouteConfig) { c.FailurePolicy = "" }),
		"tb zero burst":             mod(validTokenBucket(), func(c *RouteConfig) { c.Burst = 0 }),
		"tb negative burst":         mod(validTokenBucket(), func(c *RouteConfig) { c.Burst = -5 }),
		"tb burst too large":        mod(validTokenBucket(), func(c *RouteConfig) { c.Burst = maxBurst + 1 }),
		"tb zero refill":            mod(validTokenBucket(), func(c *RouteConfig) { c.RefillRate = 0 }),
		"tb negative refill":        mod(validTokenBucket(), func(c *RouteConfig) { c.RefillRate = -1 }),
		"tb NaN refill":             mod(validTokenBucket(), func(c *RouteConfig) { c.RefillRate = math.NaN() }),
		"tb Inf refill":             mod(validTokenBucket(), func(c *RouteConfig) { c.RefillRate = math.Inf(1) }),
		"tb refill too large":       mod(validTokenBucket(), func(c *RouteConfig) { c.RefillRate = maxRefillRate + 1 }),
		"tb with limit":             mod(validTokenBucket(), func(c *RouteConfig) { c.Limit = 10 }),
		"tb with window":            mod(validTokenBucket(), func(c *RouteConfig) { c.Window = time.Second }),
		"sw zero limit":             mod(validSlidingWindow(), func(c *RouteConfig) { c.Limit = 0 }),
		"sw negative limit":         mod(validSlidingWindow(), func(c *RouteConfig) { c.Limit = -1 }),
		"sw limit too large":        mod(validSlidingWindow(), func(c *RouteConfig) { c.Limit = maxLimit + 1 }),
		"sw zero window":            mod(validSlidingWindow(), func(c *RouteConfig) { c.Window = 0 }),
		"sw sub-millisecond window": mod(validSlidingWindow(), func(c *RouteConfig) { c.Window = 500 * time.Microsecond }),
		"sw window too long":        mod(validSlidingWindow(), func(c *RouteConfig) { c.Window = time.Hour + time.Millisecond }),
		"sw with burst":             mod(validSlidingWindow(), func(c *RouteConfig) { c.Burst = 5 }),
		"sw with refill":            mod(validSlidingWindow(), func(c *RouteConfig) { c.RefillRate = 1 }),
	}
	for name, cfg := range cases {
		t.Run(name, func(t *testing.T) {
			if err := cfg.Validate(); err == nil {
				t.Fatalf("Validate() succeeded for %+v; want error", cfg)
			}
		})
	}
}

func TestLimitValue(t *testing.T) {
	if got := validTokenBucket().LimitValue(); got != 200 {
		t.Fatalf("token bucket LimitValue = %d; want 200", got)
	}
	if got := validSlidingWindow().LimitValue(); got != 20 {
		t.Fatalf("sliding window LimitValue = %d; want 20", got)
	}
}
