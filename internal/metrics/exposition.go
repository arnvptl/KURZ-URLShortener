package metrics

import (
	"bytes"
	"cmp"
	"errors"
	"io"
	"net/http"
	"slices"
	"strconv"
)

const (
	// expositionContentType is the Prometheus text format 0.0.4 content type.
	expositionContentType = "text/plain; version=0.0.4; charset=utf-8"

	// Metric family names.
	metricHTTPRequestsTotal           = "http_requests_total"
	metricHTTPRequestDurationSeconds  = "http_request_duration_seconds"
	metricCacheHitsTotal              = "cache_hits_total"
	metricCacheMissesTotal            = "cache_misses_total"
	metricRateLimitExceededTotal      = "rate_limit_exceeded_total"
	metricRedisCircuitBreakerState    = "redis_circuit_breaker_state"
	metricLimiterDegradedTotal        = "limiter_degraded_total"
	metricAnalyticsDroppedTotal       = "analytics_dropped_total"
	metricAnalyticsEventsWrittenTotal = "analytics_events_written_total"
	metricAnalyticsQueueDepth         = "analytics_queue_depth"

	// HELP texts.
	helpHTTPRequestsTotal           = "Total number of HTTP requests handled."
	helpHTTPRequestDurationSeconds  = "HTTP request latency in seconds."
	helpCacheHitsTotal              = "Total number of cache hits."
	helpCacheMissesTotal            = "Total number of cache misses."
	helpRateLimitExceededTotal      = "Total number of requests rejected by the rate limiter."
	helpRedisCircuitBreakerState    = "Current Redis circuit breaker state per route (0=closed, 1=open, 2=half-open)."
	helpLimiterDegradedTotal        = "Total number of rate limiter checks served in degraded mode."
	helpAnalyticsDroppedTotal       = "Total number of analytics events dropped because the queue was full."
	helpAnalyticsEventsWrittenTotal = "Total number of analytics events written to storage."
	helpAnalyticsQueueDepth         = "Current number of analytics events waiting in the queue."
)

// Writer is the destination accepted by Metrics.WriteTo. It has exactly the
// method set of io.Writer, so every io.Writer is accepted. It is declared as a
// named interface rather than using io.Writer directly so that go vet's
// stdmethods analyzer does not flag WriteTo as a malformed io.WriterTo method
// (this API intentionally returns only an error).
type Writer interface {
	Write(p []byte) (n int, err error)
}

// WriteTo writes a consistent snapshot of the registry to w in the Prometheus
// text exposition format (version 0.0.4). Any io.Writer may be passed as w.
//
// The snapshot is rendered in memory while the registry lock is held and only
// then written to w, so concurrent updates can never tear a scrape and a slow
// or failing writer never blocks metric updates. An empty registry produces
// empty output; otherwise every line, including the last, ends with '\n'.
func (m *Metrics) WriteTo(w Writer) error {
	if w == nil {
		return errors.New("metrics: WriteTo called with nil writer")
	}
	data := m.encode()
	n, err := w.Write(data)
	if err != nil {
		return err
	}
	if n < len(data) {
		return io.ErrShortWrite
	}
	return nil
}

// encode renders a complete exposition snapshot under the registry lock. The
// returned slice is freshly allocated and owned by the caller.
func (m *Metrics) encode() []byte {
	m.mu.Lock()
	defer m.mu.Unlock()
	var buf bytes.Buffer
	m.writeLocked(&buf)
	return buf.Bytes()
}

// Handler returns an http.Handler that serves the current metrics in the
// Prometheus text exposition format on every request path. Only GET and HEAD
// are allowed; any other method receives 405 Method Not Allowed with an
// "Allow: GET, HEAD" header. HEAD responses carry the same headers as GET but
// no body.
func (m *Metrics) Handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			w.Header().Set("Allow", "GET, HEAD")
			http.Error(w, http.StatusText(http.StatusMethodNotAllowed), http.StatusMethodNotAllowed)
			return
		}

		body := m.encode()
		header := w.Header()
		header.Set("Content-Type", expositionContentType)
		header.Set("Content-Length", strconv.Itoa(len(body)))
		w.WriteHeader(http.StatusOK)
		if r.Method == http.MethodHead {
			return
		}
		_, _ = w.Write(body)
	})
}

// labelPair is a single label name/value pair in exposition order.
type labelPair struct {
	name  string
	value string
}

// writeLocked renders every non-empty metric family. The calls are in
// ascending family-name order, which keeps the exposition deterministic and
// sorted by family name.
func (m *Metrics) writeLocked(b *bytes.Buffer) {
	m.writeAnalyticsDropped(b)
	m.writeAnalyticsEventsWritten(b)
	m.writeAnalyticsQueueDepth(b)
	m.writeCacheHits(b)
	m.writeCacheMisses(b)
	m.writeHTTPDuration(b)
	m.writeHTTPRequests(b)
	m.writeLimiterDegraded(b)
	m.writeRateLimitExceeded(b)
	m.writeRedisCircuitBreaker(b)
}

// writeAnalyticsDropped renders analytics_dropped_total.
func (m *Metrics) writeAnalyticsDropped(b *bytes.Buffer) {
	if !m.analyticsDroppedSet {
		return
	}
	writeHelpType(b, metricAnalyticsDroppedTotal, helpAnalyticsDroppedTotal, "counter")
	writeSample(b, metricAnalyticsDroppedTotal, nil, strconv.FormatUint(m.analyticsDropped, 10))
}

// writeAnalyticsEventsWritten renders analytics_events_written_total.
func (m *Metrics) writeAnalyticsEventsWritten(b *bytes.Buffer) {
	if !m.analyticsWrittenSet {
		return
	}
	writeHelpType(b, metricAnalyticsEventsWrittenTotal, helpAnalyticsEventsWrittenTotal, "counter")
	writeSample(b, metricAnalyticsEventsWrittenTotal, nil, strconv.FormatUint(m.analyticsWritten, 10))
}

// writeAnalyticsQueueDepth renders analytics_queue_depth.
func (m *Metrics) writeAnalyticsQueueDepth(b *bytes.Buffer) {
	if !m.analyticsQueueDepthSet {
		return
	}
	writeHelpType(b, metricAnalyticsQueueDepth, helpAnalyticsQueueDepth, "gauge")
	writeSample(b, metricAnalyticsQueueDepth, nil, formatGauge(m.analyticsQueueDepth))
}

// writeCacheHits renders cache_hits_total.
func (m *Metrics) writeCacheHits(b *bytes.Buffer) {
	writeRouteCounter(b, metricCacheHitsTotal, helpCacheHitsTotal, m.cacheHits)
}

// writeCacheMisses renders cache_misses_total.
func (m *Metrics) writeCacheMisses(b *bytes.Buffer) {
	writeRouteCounter(b, metricCacheMissesTotal, helpCacheMissesTotal, m.cacheMisses)
}

// writeRouteCounter renders a counter family with a single "route" label,
// sorting series by route.
func writeRouteCounter(b *bytes.Buffer, name, help string, series map[string]uint64) {
	if len(series) == 0 {
		return
	}
	writeHelpType(b, name, help, "counter")
	routes := make([]string, 0, len(series))
	for route := range series {
		routes = append(routes, route)
	}
	slices.Sort(routes)
	for _, route := range routes {
		writeSample(b, name, []labelPair{{name: "route", value: route}}, strconv.FormatUint(series[route], 10))
	}
}

// writeHTTPDuration renders the http_request_duration_seconds histogram
// family, sorting series by (method, route). Buckets are emitted in ascending
// bound order with cumulative counts, followed by _sum and _count.
func (m *Metrics) writeHTTPDuration(b *bytes.Buffer) {
	if len(m.httpDuration) == 0 {
		return
	}
	writeHelpType(b, metricHTTPRequestDurationSeconds, helpHTTPRequestDurationSeconds, "histogram")

	keys := make([]methodRouteKey, 0, len(m.httpDuration))
	for key := range m.httpDuration {
		keys = append(keys, key)
	}
	slices.SortFunc(keys, func(a, b methodRouteKey) int {
		return cmp.Or(
			cmp.Compare(a.method, b.method),
			cmp.Compare(a.route, b.route),
		)
	})

	infIndex := len(histogramBucketBounds)
	for _, key := range keys {
		h := m.httpDuration[key]
		var cumulative uint64
		for i, bound := range histogramBucketLabels {
			cumulative += h.buckets[i]
			writeSample(b, metricHTTPRequestDurationSeconds+"_bucket", []labelPair{
				{name: "method", value: key.method},
				{name: "route", value: key.route},
				{name: "le", value: bound},
			}, strconv.FormatUint(cumulative, 10))
		}
		cumulative += h.buckets[infIndex]
		writeSample(b, metricHTTPRequestDurationSeconds+"_bucket", []labelPair{
			{name: "method", value: key.method},
			{name: "route", value: key.route},
			{name: "le", value: "+Inf"},
		}, strconv.FormatUint(cumulative, 10))
		writeSample(b, metricHTTPRequestDurationSeconds+"_sum", []labelPair{
			{name: "method", value: key.method},
			{name: "route", value: key.route},
		}, formatGauge(h.sum))
		writeSample(b, metricHTTPRequestDurationSeconds+"_count", []labelPair{
			{name: "method", value: key.method},
			{name: "route", value: key.route},
		}, strconv.FormatUint(h.count, 10))
	}
}

// writeHTTPRequests renders http_requests_total, sorting series by
// (method, route, status).
func (m *Metrics) writeHTTPRequests(b *bytes.Buffer) {
	if len(m.httpRequests) == 0 {
		return
	}
	writeHelpType(b, metricHTTPRequestsTotal, helpHTTPRequestsTotal, "counter")

	keys := make([]httpRequestKey, 0, len(m.httpRequests))
	for key := range m.httpRequests {
		keys = append(keys, key)
	}
	slices.SortFunc(keys, func(a, b httpRequestKey) int {
		return cmp.Or(
			cmp.Compare(a.method, b.method),
			cmp.Compare(a.route, b.route),
			cmp.Compare(a.status, b.status),
		)
	})
	for _, key := range keys {
		writeSample(b, metricHTTPRequestsTotal, []labelPair{
			{name: "method", value: key.method},
			{name: "route", value: key.route},
			{name: "status", value: key.status},
		}, strconv.FormatUint(m.httpRequests[key], 10))
	}
}

// writeLimiterDegraded renders limiter_degraded_total, sorting series by
// (route, policy).
func (m *Metrics) writeLimiterDegraded(b *bytes.Buffer) {
	if len(m.limiterDegraded) == 0 {
		return
	}
	writeHelpType(b, metricLimiterDegradedTotal, helpLimiterDegradedTotal, "counter")

	keys := make([]limiterDegradedKey, 0, len(m.limiterDegraded))
	for key := range m.limiterDegraded {
		keys = append(keys, key)
	}
	slices.SortFunc(keys, func(a, b limiterDegradedKey) int {
		return cmp.Or(
			cmp.Compare(a.route, b.route),
			cmp.Compare(a.policy, b.policy),
		)
	})
	for _, key := range keys {
		writeSample(b, metricLimiterDegradedTotal, []labelPair{
			{name: "route", value: key.route},
			{name: "policy", value: key.policy},
		}, strconv.FormatUint(m.limiterDegraded[key], 10))
	}
}

// writeRateLimitExceeded renders rate_limit_exceeded_total, sorting series by
// (route, algorithm).
func (m *Metrics) writeRateLimitExceeded(b *bytes.Buffer) {
	if len(m.rateLimitExceeded) == 0 {
		return
	}
	writeHelpType(b, metricRateLimitExceededTotal, helpRateLimitExceededTotal, "counter")

	keys := make([]rateLimitKey, 0, len(m.rateLimitExceeded))
	for key := range m.rateLimitExceeded {
		keys = append(keys, key)
	}
	slices.SortFunc(keys, func(a, b rateLimitKey) int {
		return cmp.Or(
			cmp.Compare(a.route, b.route),
			cmp.Compare(a.algorithm, b.algorithm),
		)
	})
	for _, key := range keys {
		writeSample(b, metricRateLimitExceededTotal, []labelPair{
			{name: "route", value: key.route},
			{name: "algorithm", value: key.algorithm},
		}, strconv.FormatUint(m.rateLimitExceeded[key], 10))
	}
}

// writeRedisCircuitBreaker renders redis_circuit_breaker_state, sorting
// series by route.
func (m *Metrics) writeRedisCircuitBreaker(b *bytes.Buffer) {
	if len(m.circuitBreaker) == 0 {
		return
	}
	writeHelpType(b, metricRedisCircuitBreakerState, helpRedisCircuitBreakerState, "gauge")

	routes := make([]string, 0, len(m.circuitBreaker))
	for route := range m.circuitBreaker {
		routes = append(routes, route)
	}
	slices.Sort(routes)
	for _, route := range routes {
		writeSample(b, metricRedisCircuitBreakerState, []labelPair{
			{name: "route", value: route},
		}, formatGauge(m.circuitBreaker[route]))
	}
}

// writeHelpType writes the "# HELP" and "# TYPE" lines for one family. HELP
// text is escaped for backslashes and newlines as required by the exposition
// format.
func writeHelpType(b *bytes.Buffer, name, help, typ string) {
	b.WriteString("# HELP ")
	b.WriteString(name)
	b.WriteByte(' ')
	writeHelpEscaped(b, help)
	b.WriteByte('\n')
	b.WriteString("# TYPE ")
	b.WriteString(name)
	b.WriteByte(' ')
	b.WriteString(typ)
	b.WriteByte('\n')
}

// writeSample writes one sample line: `name{labels} value\n` or `name value\n`
// when there are no labels. Label values are escaped by writeLabelEscaped.
func writeSample(b *bytes.Buffer, name string, labels []labelPair, value string) {
	b.WriteString(name)
	if len(labels) > 0 {
		b.WriteByte('{')
		for i, label := range labels {
			if i > 0 {
				b.WriteByte(',')
			}
			b.WriteString(label.name)
			b.WriteString(`="`)
			writeLabelEscaped(b, label.value)
			b.WriteByte('"')
		}
		b.WriteByte('}')
	}
	b.WriteByte(' ')
	b.WriteString(value)
	b.WriteByte('\n')
}

// writeLabelEscaped writes a label value with the three escapes defined by the
// Prometheus text format: backslash, double quote, and newline. All other
// bytes, including arbitrary UTF-8, are written unchanged.
func writeLabelEscaped(b *bytes.Buffer, value string) {
	for i := 0; i < len(value); i++ {
		switch c := value[i]; c {
		case '\\':
			b.WriteString(`\\`)
		case '"':
			b.WriteString(`\"`)
		case '\n':
			b.WriteString(`\n`)
		default:
			b.WriteByte(c)
		}
	}
}

// writeHelpEscaped writes HELP text, escaping backslashes and newlines as
// required by the Prometheus text format. Double quotes need no escaping in
// HELP text.
func writeHelpEscaped(b *bytes.Buffer, text string) {
	for i := 0; i < len(text); i++ {
		switch c := text[i]; c {
		case '\\':
			b.WriteString(`\\`)
		case '\n':
			b.WriteString(`\n`)
		default:
			b.WriteByte(c)
		}
	}
}

// formatGauge renders a float64 gauge or histogram sum value. Finite values
// use the shortest representation that round-trips, while NaN and infinities
// render as "NaN", "+Inf", and "-Inf".
func formatGauge(v float64) string {
	return strconv.FormatFloat(v, 'g', -1, 64)
}
