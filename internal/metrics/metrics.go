// Package metrics implements a small, dependency-free metrics registry that
// renders the Prometheus text exposition format (version 0.0.4).
//
// The registry is tailored to the URL shortener's observability needs: HTTP
// request counters and latency histograms, cache hit/miss counters, rate
// limiter outcomes, Redis circuit breaker state, and async analytics queue
// statistics. All series are created lazily on first observation and the
// zero value of Metrics is ready for use. A Metrics value is safe for
// concurrent use by multiple goroutines.
//
// Output is deterministic: metric families are emitted in ascending name
// order and the series within each family are sorted lexicographically by
// their label values in declaration order. Repeated scrapes without
// intervening updates therefore produce byte-identical output.
//
// # Latency clamping
//
// ObserveHTTPRequest records latency in seconds. Because the histogram
// buckets exist only for non-negative latencies, negative, negative-infinite,
// and NaN observations are clamped to zero: they are counted in the first
// bucket (le="0.001") and add nothing to the sum, so neither the cumulative
// bucket counts nor the sum can be poisoned by bad input. Positive infinity
// and finite values larger than the largest finite bound (10 seconds) are
// counted in the +Inf bucket; positive infinity also propagates to the sum,
// which is then rendered as "+Inf".
package metrics

import (
	"math"
	"sort"
	"strconv"
	"sync"
)

// histogramBucketBounds holds the finite upper bounds of the
// http_request_duration_seconds histogram in ascending order.
// histogramBucketLabels holds the matching "le" label strings.
var histogramBucketBounds = [...]float64{
	0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10,
}

var histogramBucketLabels = [...]string{
	"0.001", "0.0025", "0.005", "0.01", "0.025", "0.05", "0.1",
	"0.25", "0.5", "1", "2.5", "5", "10",
}

// histogramNumBuckets is the number of finite buckets plus the +Inf bucket.
const histogramNumBuckets = len(histogramBucketBounds) + 1

// httpRequestKey identifies one http_requests_total series.
type httpRequestKey struct {
	method string
	route  string
	status string
}

// methodRouteKey identifies one http_request_duration_seconds series.
type methodRouteKey struct {
	method string
	route  string
}

// rateLimitKey identifies one rate_limit_exceeded_total series.
type rateLimitKey struct {
	route     string
	algorithm string
}

// limiterDegradedKey identifies one limiter_degraded_total series.
type limiterDegradedKey struct {
	route  string
	policy string
}

// histogram accumulates a latency histogram. buckets holds non-cumulative
// counts in ascending bound order with the +Inf bucket in the final slot;
// counts are made cumulative when the histogram is rendered.
type histogram struct {
	buckets [histogramNumBuckets]uint64
	count   uint64
	sum     float64
}

// observe records one latency observation in seconds.
//
// Negative, negative-infinite, and NaN values are clamped to zero so they
// land in the first bucket and cannot corrupt the sum. Negative zero is
// normalised to positive zero so a zero sum always renders as "0". Values
// larger than the largest finite bound, including positive infinity, land in
// the +Inf bucket.
func (h *histogram) observe(seconds float64) {
	if math.IsNaN(seconds) || seconds < 0 {
		seconds = 0
	} else if seconds == 0 {
		// Normalise -0 to +0.
		seconds = 0
	}
	idx := sort.SearchFloat64s(histogramBucketBounds[:], seconds)
	h.buckets[idx]++
	h.count++
	h.sum += seconds
}

// Metrics is a concurrency-safe registry of the application's Prometheus
// metrics. Use New to create one; the zero value is also usable.
type Metrics struct {
	mu sync.Mutex

	// httpRequests counts requests by method, route, and decimal status code.
	httpRequests map[httpRequestKey]uint64
	// httpDuration holds request latency histograms by method and route.
	httpDuration map[methodRouteKey]*histogram
	// cacheHits and cacheMisses count lookups by route.
	cacheHits   map[string]uint64
	cacheMisses map[string]uint64
	// rateLimitExceeded counts rejections by route and algorithm.
	rateLimitExceeded map[rateLimitKey]uint64
	// limiterDegraded counts degraded limiter checks by route and policy.
	limiterDegraded map[limiterDegradedKey]uint64
	// circuitBreaker holds the Redis circuit breaker state by route
	// (0 closed, 1 open, 2 half-open).
	circuitBreaker map[string]float64

	// Analytics counters and gauge. The *Set flags distinguish a series that
	// was explicitly observed as zero from one that was never observed.
	analyticsDropped       uint64
	analyticsDroppedSet    bool
	analyticsWritten       uint64
	analyticsWrittenSet    bool
	analyticsQueueDepth    float64
	analyticsQueueDepthSet bool
}

// New returns an empty metrics registry. Series appear in the exposition only
// after they are first observed.
func New() *Metrics {
	m := &Metrics{}
	m.initLocked()
	return m
}

// initLocked allocates the registry's maps if needed. The caller must hold
// m.mu, except during construction in New.
func (m *Metrics) initLocked() {
	if m.httpRequests == nil {
		m.httpRequests = make(map[httpRequestKey]uint64)
	}
	if m.httpDuration == nil {
		m.httpDuration = make(map[methodRouteKey]*histogram)
	}
	if m.cacheHits == nil {
		m.cacheHits = make(map[string]uint64)
	}
	if m.cacheMisses == nil {
		m.cacheMisses = make(map[string]uint64)
	}
	if m.rateLimitExceeded == nil {
		m.rateLimitExceeded = make(map[rateLimitKey]uint64)
	}
	if m.limiterDegraded == nil {
		m.limiterDegraded = make(map[limiterDegradedKey]uint64)
	}
	if m.circuitBreaker == nil {
		m.circuitBreaker = make(map[string]float64)
	}
}

// ObserveHTTPRequest counts one HTTP request and records its latency in
// seconds. It updates http_requests_total{method,route,status="<code>"} and
// the http_request_duration_seconds{method,route} histogram. The status label
// is the decimal representation of status. Values of seconds that are
// negative, -Inf, or NaN are clamped to zero; +Inf and values above the
// largest finite bucket are counted in the +Inf bucket (see the package
// documentation).
func (m *Metrics) ObserveHTTPRequest(method, route string, status int, seconds float64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.initLocked()

	requestKey := httpRequestKey{
		method: method,
		route:  route,
		status: strconv.Itoa(status),
	}
	m.httpRequests[requestKey] = addUint64(m.httpRequests[requestKey], 1)

	seriesKey := methodRouteKey{method: method, route: route}
	h := m.httpDuration[seriesKey]
	if h == nil {
		h = &histogram{}
		m.httpDuration[seriesKey] = h
	}
	h.observe(seconds)
}

// IncCacheHit increments cache_hits_total{route} by one.
func (m *Metrics) IncCacheHit(route string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.initLocked()
	m.cacheHits[route] = addUint64(m.cacheHits[route], 1)
}

// IncCacheMiss increments cache_misses_total{route} by one.
func (m *Metrics) IncCacheMiss(route string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.initLocked()
	m.cacheMisses[route] = addUint64(m.cacheMisses[route], 1)
}

// IncRateLimitExceeded increments rate_limit_exceeded_total{route,algorithm}
// by one.
func (m *Metrics) IncRateLimitExceeded(route, algorithm string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.initLocked()
	key := rateLimitKey{route: route, algorithm: algorithm}
	m.rateLimitExceeded[key] = addUint64(m.rateLimitExceeded[key], 1)
}

// IncLimiterDegraded increments limiter_degraded_total{route,policy} by one.
// It records rate limiter checks that were served in a degraded mode, such as
// fail_open when Redis is unavailable.
func (m *Metrics) IncLimiterDegraded(route, policy string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.initLocked()
	key := limiterDegradedKey{route: route, policy: policy}
	m.limiterDegraded[key] = addUint64(m.limiterDegraded[key], 1)
}

// SetCircuitBreakerState sets the redis_circuit_breaker_state{route} gauge.
// Conventionally 0 is closed, 1 is open, and 2 is half-open. Setting the same
// route again overwrites the previous value; NaN and infinities are rendered
// as "NaN", "+Inf", and "-Inf".
func (m *Metrics) SetCircuitBreakerState(route string, state float64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.initLocked()
	m.circuitBreaker[route] = state
}

// IncAnalyticsDropped increments analytics_dropped_total by one, recording a
// click event that was dropped because the bounded queue was full.
func (m *Metrics) IncAnalyticsDropped() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.analyticsDropped = addUint64(m.analyticsDropped, 1)
	m.analyticsDroppedSet = true
}

// AddAnalyticsWritten adds n to analytics_events_written_total, recording
// click events persisted by the batch writer. The addition saturates at the
// maximum uint64 instead of wrapping. Negative values are ignored; zero marks
// the series as observed without changing the total.
func (m *Metrics) AddAnalyticsWritten(n int64) {
	if n < 0 {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.analyticsWritten = addUint64(m.analyticsWritten, uint64(n))
	m.analyticsWrittenSet = true
}

// SetAnalyticsQueueDepth sets the analytics_queue_depth gauge to n. Setting
// the gauge again overwrites the previous value; setting zero still emits the
// series with value 0.
func (m *Metrics) SetAnalyticsQueueDepth(n int64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.analyticsQueueDepth = float64(n)
	m.analyticsQueueDepthSet = true
}

// addUint64 returns a+b, saturating at the maximum uint64 value on overflow.
func addUint64(a, b uint64) uint64 {
	if b > ^uint64(0)-a {
		return ^uint64(0)
	}
	return a + b
}
