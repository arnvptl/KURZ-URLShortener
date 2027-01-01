package metrics

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"reflect"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
)

// ---------------------------------------------------------------------------
// Test helpers
// ---------------------------------------------------------------------------

// testPromSample is one parsed sample line.
type testPromSample struct {
	name   string
	labels map[string]string
	value  string
}

// testPromFamily is one parsed metric family (HELP, TYPE, and samples).
type testPromFamily struct {
	help    string
	typ     string
	samples []testPromSample
}

// testPromScrape calls WriteTo and returns the exposition text.
func testPromScrape(t *testing.T, m *Metrics) string {
	t.Helper()
	var buf bytes.Buffer
	if err := m.WriteTo(&buf); err != nil {
		t.Fatalf("WriteTo returned error: %v", err)
	}
	return buf.String()
}

// testPromLabelsEqual compares two label maps, treating nil and empty as equal.
func testPromLabelsEqual(a, b map[string]string) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if bv, ok := b[k]; !ok || bv != v {
			return false
		}
	}
	return true
}

// testPromFindSample finds exactly one sample with the given name and labels.
func testPromFindSample(t *testing.T, families map[string]*testPromFamily, family, name string, labels map[string]string) testPromSample {
	t.Helper()
	f, ok := families[family]
	if !ok {
		t.Fatalf("family %q not found", family)
	}
	var matches []testPromSample
	for _, s := range f.samples {
		if s.name == name && testPromLabelsEqual(s.labels, labels) {
			matches = append(matches, s)
		}
	}
	if len(matches) != 1 {
		t.Fatalf("expected exactly one sample %s%v in family %s, found %d", name, labels, family, len(matches))
	}
	return matches[0]
}

// testPromParseSample parses a single sample line, including label escapes.
func testPromParseSample(t *testing.T, line string) testPromSample {
	t.Helper()
	sample := testPromSample{labels: make(map[string]string)}
	i := 0
	for i < len(line) && line[i] != '{' && line[i] != ' ' {
		i++
	}
	if i == 0 {
		t.Fatalf("malformed sample line %q", line)
	}
	sample.name = line[:i]
	if i < len(line) && line[i] == '{' {
		i++
		for {
			if i >= len(line) {
				t.Fatalf("unterminated labels in %q", line)
			}
			if line[i] == '}' {
				i++
				break
			}
			eq := strings.IndexByte(line[i:], '=')
			if eq <= 0 {
				t.Fatalf("malformed label in %q", line)
			}
			name := line[i : i+eq]
			i += eq + 1
			if i >= len(line) || line[i] != '"' {
				t.Fatalf("missing opening quote for label %q in %q", name, line)
			}
			i++
			var value strings.Builder
			for {
				if i >= len(line) {
					t.Fatalf("unterminated label value in %q", line)
				}
				c := line[i]
				if c == '\\' {
					i++
					if i >= len(line) {
						t.Fatalf("dangling escape in %q", line)
					}
					switch line[i] {
					case '\\':
						value.WriteByte('\\')
					case '"':
						value.WriteByte('"')
					case 'n':
						value.WriteByte('\n')
					default:
						t.Fatalf("invalid escape \\%c in %q", line[i], line)
					}
					i++
					continue
				}
				if c == '"' {
					i++
					break
				}
				if c == '\n' {
					t.Fatalf("raw newline inside sample line %q", line)
				}
				value.WriteByte(c)
				i++
			}
			if _, dup := sample.labels[name]; dup {
				t.Fatalf("duplicate label %q in %q", name, line)
			}
			sample.labels[name] = value.String()
			if i >= len(line) {
				t.Fatalf("unterminated labels in %q", line)
			}
			if line[i] == ',' {
				i++
				continue
			}
			if line[i] == '}' {
				i++
				break
			}
			t.Fatalf("unexpected character %q after label in %q", line[i], line)
		}
	}
	if i >= len(line) || line[i] != ' ' {
		t.Fatalf("missing space before value in %q", line)
	}
	sample.value = line[i+1:]
	if sample.value == "" || strings.ContainsAny(sample.value, " \t") {
		t.Fatalf("malformed sample value in %q", line)
	}
	return sample
}

// testPromParse parses a complete exposition and enforces the structural rules
// the tests rely on: trailing newline, no blank lines, HELP/TYPE before
// samples, contiguous families, and at least one sample per family.
func testPromParse(t *testing.T, text string) map[string]*testPromFamily {
	t.Helper()
	families := make(map[string]*testPromFamily)
	if text == "" {
		return families
	}
	if !strings.HasSuffix(text, "\n") {
		t.Fatalf("exposition does not end with a newline: %q", text)
	}
	if strings.HasSuffix(text, "\n\n") {
		t.Fatalf("exposition ends with a blank line: %q", text)
	}
	lines := strings.Split(strings.TrimSuffix(text, "\n"), "\n")
	var currentName string
	closed := make(map[string]bool)
	for lineNo, line := range lines {
		if line == "" {
			t.Fatalf("line %d: blank line in exposition", lineNo+1)
		}
		switch {
		case strings.HasPrefix(line, "# HELP "):
			rest := strings.TrimPrefix(line, "# HELP ")
			sep := strings.IndexByte(rest, ' ')
			if sep <= 0 {
				t.Fatalf("line %d: malformed HELP line %q", lineNo+1, line)
			}
			name, help := rest[:sep], rest[sep+1:]
			if _, dup := families[name]; dup {
				t.Fatalf("line %d: duplicate HELP for %s", lineNo+1, name)
			}
			if currentName != "" {
				closed[currentName] = true
			}
			families[name] = &testPromFamily{help: help}
			currentName = name
		case strings.HasPrefix(line, "# TYPE "):
			rest := strings.TrimPrefix(line, "# TYPE ")
			sep := strings.IndexByte(rest, ' ')
			if sep <= 0 {
				t.Fatalf("line %d: malformed TYPE line %q", lineNo+1, line)
			}
			name, typ := rest[:sep], rest[sep+1:]
			f, ok := families[name]
			if !ok || name != currentName || f.typ != "" {
				t.Fatalf("line %d: unexpected TYPE line %q", lineNo+1, line)
			}
			f.typ = typ
		case strings.HasPrefix(line, "#"):
			t.Fatalf("line %d: unexpected comment line %q", lineNo+1, line)
		default:
			if currentName == "" {
				t.Fatalf("line %d: sample before HELP line: %q", lineNo+1, line)
			}
			if closed[currentName] {
				t.Fatalf("line %d: sample after family %s ended: %q", lineNo+1, currentName, line)
			}
			if families[currentName].typ == "" {
				t.Fatalf("line %d: sample before TYPE line: %q", lineNo+1, line)
			}
			sample := testPromParseSample(t, line)
			if sample.name != currentName && !strings.HasPrefix(sample.name, currentName+"_") {
				t.Fatalf("line %d: sample %q does not belong to family %q", lineNo+1, sample.name, currentName)
			}
			families[currentName].samples = append(families[currentName].samples, sample)
		}
	}
	for name, f := range families {
		if f.typ == "" {
			t.Fatalf("family %s: missing TYPE line", name)
		}
		if len(f.samples) == 0 {
			t.Fatalf("family %s: no samples", name)
		}
	}
	return families
}

// testPromFamilyNamesInOrder returns family names in HELP-line order.
func testPromFamilyNamesInOrder(text string) []string {
	var names []string
	for _, line := range strings.Split(text, "\n") {
		if rest, ok := strings.CutPrefix(line, "# HELP "); ok {
			if name, _, found := strings.Cut(rest, " "); found {
				names = append(names, name)
			}
		}
	}
	return names
}

// testPromBasicValidate performs cheap structural checks usable from
// non-test goroutines.
func testPromBasicValidate(text string) error {
	if text == "" {
		return nil
	}
	if !strings.HasSuffix(text, "\n") {
		return errors.New("missing trailing newline")
	}
	if strings.HasSuffix(text, "\n\n") {
		return errors.New("trailing blank line")
	}
	helps, types := 0, 0
	for _, line := range strings.Split(strings.TrimSuffix(text, "\n"), "\n") {
		if line == "" {
			return errors.New("blank line in exposition")
		}
		if strings.HasPrefix(line, "# HELP ") {
			helps++
			continue
		}
		if strings.HasPrefix(line, "# TYPE ") {
			types++
			continue
		}
		if strings.HasPrefix(line, "#") {
			return fmt.Errorf("unexpected comment %q", line)
		}
		space := strings.LastIndexByte(line, ' ')
		if space <= 0 {
			return fmt.Errorf("truncated sample line %q", line)
		}
		value := line[space+1:]
		if _, err := strconv.ParseFloat(value, 64); err != nil {
			return fmt.Errorf("unparseable value %q in line %q", value, line)
		}
	}
	if helps != types || helps == 0 {
		return fmt.Errorf("HELP lines (%d) do not match TYPE lines (%d)", helps, types)
	}
	return nil
}

// testPromPopulateAll creates one series in every metric family.
func testPromPopulateAll(m *Metrics) {
	m.ObserveHTTPRequest("GET", "/{code}", 302, 0.125)
	m.IncCacheHit("/{code}")
	m.IncCacheMiss("/{code}")
	m.IncRateLimitExceeded("/api/v1/shorten", "token_bucket")
	m.IncLimiterDegraded("/{code}", "fail_open")
	m.SetCircuitBreakerState("/{code}", 1)
	m.IncAnalyticsDropped()
	m.AddAnalyticsWritten(4)
	m.SetAnalyticsQueueDepth(3)
}

// testPromExpectedOrder lists every metric family in ascending name order.
var testPromExpectedOrder = []string{
	"analytics_dropped_total",
	"analytics_events_written_total",
	"analytics_queue_depth",
	"cache_hits_total",
	"cache_misses_total",
	"http_request_duration_seconds",
	"http_requests_total",
	"limiter_degraded_total",
	"rate_limit_exceeded_total",
	"redis_circuit_breaker_state",
}

// testPromExpectedMeta maps family names to their exact HELP text and TYPE.
var testPromExpectedMeta = map[string]struct {
	help string
	typ  string
}{
	"http_requests_total": {
		help: "Total number of HTTP requests handled.",
		typ:  "counter",
	},
	"http_request_duration_seconds": {
		help: "HTTP request latency in seconds.",
		typ:  "histogram",
	},
	"cache_hits_total": {
		help: "Total number of cache hits.",
		typ:  "counter",
	},
	"cache_misses_total": {
		help: "Total number of cache misses.",
		typ:  "counter",
	},
	"rate_limit_exceeded_total": {
		help: "Total number of requests rejected by the rate limiter.",
		typ:  "counter",
	},
	"redis_circuit_breaker_state": {
		help: "Current Redis circuit breaker state per route (0=closed, 1=open, 2=half-open).",
		typ:  "gauge",
	},
	"limiter_degraded_total": {
		help: "Total number of rate limiter checks served in degraded mode.",
		typ:  "counter",
	},
	"analytics_dropped_total": {
		help: "Total number of analytics events dropped because the queue was full.",
		typ:  "counter",
	},
	"analytics_events_written_total": {
		help: "Total number of analytics events written to storage.",
		typ:  "counter",
	},
	"analytics_queue_depth": {
		help: "Current number of analytics events waiting in the queue.",
		typ:  "gauge",
	},
}

// testPromLeLabels is the exact bucket label sequence for the latency histogram.
var testPromLeLabels = []string{
	"0.001", "0.0025", "0.005", "0.01", "0.025", "0.05", "0.1",
	"0.25", "0.5", "1", "2.5", "5", "10", "+Inf",
}

// testPromHistogramBuckets extracts the cumulative bucket counts for one
// method/route series in emission order and verifies the bucket label sequence.
func testPromHistogramBuckets(t *testing.T, text string, method, route string) []uint64 {
	t.Helper()
	family, ok := testPromParse(t, text)["http_request_duration_seconds"]
	if !ok {
		t.Fatal("http_request_duration_seconds family missing")
	}
	var got []uint64
	var les []string
	for _, s := range family.samples {
		if s.name != "http_request_duration_seconds_bucket" {
			continue
		}
		if s.labels["method"] != method || s.labels["route"] != route {
			continue
		}
		if len(s.labels) != 3 {
			t.Fatalf("bucket labels = %v, want exactly method, route, le", s.labels)
		}
		v, err := strconv.ParseUint(s.value, 10, 64)
		if err != nil {
			t.Fatalf("bucket value %q is not an integer: %v", s.value, err)
		}
		les = append(les, s.labels["le"])
		got = append(got, v)
	}
	if !reflect.DeepEqual(les, testPromLeLabels) {
		t.Fatalf("bucket le labels for %s %s = %v, want %v", method, route, les, testPromLeLabels)
	}
	return got
}

// testPromHistogramSeries extracts _sum and _count for one histogram series.
func testPromHistogramSeries(t *testing.T, text, method, route string) (sum string, count uint64) {
	t.Helper()
	families := testPromParse(t, text)
	labels := map[string]string{"method": method, "route": route}
	sumSample := testPromFindSample(t, families, "http_request_duration_seconds", "http_request_duration_seconds_sum", labels)
	countSample := testPromFindSample(t, families, "http_request_duration_seconds", "http_request_duration_seconds_count", labels)
	count, err := strconv.ParseUint(countSample.value, 10, 64)
	if err != nil {
		t.Fatalf("_count value %q is not an integer: %v", countSample.value, err)
	}
	return sumSample.value, count
}

// testPromAllSamples returns every sample of a family in emission order.
func testPromAllSamples(t *testing.T, text, family string) []testPromSample {
	t.Helper()
	f, ok := testPromParse(t, text)[family]
	if !ok {
		t.Fatalf("family %q missing", family)
	}
	return f.samples
}

// testPromSumOf adds values in order and formats them like the exposition.
func testPromSumOf(values ...float64) string {
	var sum float64
	for _, v := range values {
		sum += v
	}
	return strconv.FormatFloat(sum, 'g', -1, 64)
}

// testPromHistogramFromObservations observes each latency on a fresh registry
// and extracts the resulting buckets, sum, count, and raw exposition.
func testPromHistogramFromObservations(t *testing.T, observations ...float64) (buckets []uint64, sum string, count uint64, text string) {
	t.Helper()
	m := New()
	for _, v := range observations {
		m.ObserveHTTPRequest("GET", "/x", 200, v)
	}
	text = testPromScrape(t, m)
	buckets = testPromHistogramBuckets(t, text, "GET", "/x")
	sum, count = testPromHistogramSeries(t, text, "GET", "/x")
	if uint64(len(observations)) != count {
		t.Fatalf("_count = %d, want %d observations", count, len(observations))
	}
	if len(buckets) != len(testPromLeLabels) {
		t.Fatalf("got %d buckets, want %d", len(buckets), len(testPromLeLabels))
	}
	for i := 1; i < len(buckets); i++ {
		if buckets[i] < buckets[i-1] {
			t.Fatalf("bucket counts not cumulative: %v", buckets)
		}
	}
	if buckets[len(buckets)-1] != count {
		t.Fatalf("+Inf bucket = %d, want _count %d", buckets[len(buckets)-1], count)
	}
	return buckets, sum, count, text
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

func TestRegistryEmptyOutput(t *testing.T) {
	m := New()
	if got := testPromScrape(t, m); got != "" {
		t.Fatalf("New registry output = %q, want empty", got)
	}
	var zero Metrics
	if got := testPromScrape(t, &zero); got != "" {
		t.Fatalf("zero-value registry output = %q, want empty", got)
	}
}

func TestRegistryFamiliesAndMetadata(t *testing.T) {
	m := New()
	testPromPopulateAll(m)
	out := testPromScrape(t, m)

	names := testPromFamilyNamesInOrder(out)
	if !slices.IsSorted(names) {
		t.Fatalf("families are not sorted by name: %v", names)
	}
	if !slices.Equal(names, testPromExpectedOrder) {
		t.Fatalf("family order = %v, want %v", names, testPromExpectedOrder)
	}

	families := testPromParse(t, out)
	if len(families) != len(testPromExpectedMeta) {
		t.Fatalf("got %d families, want %d", len(families), len(testPromExpectedMeta))
	}
	for name, want := range testPromExpectedMeta {
		f, ok := families[name]
		if !ok {
			t.Fatalf("family %q missing from exposition", name)
		}
		if f.typ != want.typ {
			t.Errorf("%s TYPE = %q, want %q", name, f.typ, want.typ)
		}
		if f.help != want.help {
			t.Errorf("%s HELP = %q, want %q", name, f.help, want.help)
		}
		// Every HELP and TYPE line must be present verbatim.
		for _, line := range []string{
			"# HELP " + name + " " + want.help,
			"# TYPE " + name + " " + want.typ,
		} {
			if !strings.Contains(out, line+"\n") {
				t.Errorf("exposition missing line %q", line)
			}
		}
	}

	// The exposition starts with the first family, fully formed.
	wantPrefix := "# HELP analytics_dropped_total Total number of analytics events dropped because the queue was full.\n" +
		"# TYPE analytics_dropped_total counter\n" +
		"analytics_dropped_total 1\n" +
		"# HELP analytics_events_written_total Total number of analytics events written to storage.\n" +
		"# TYPE analytics_events_written_total counter\n" +
		"analytics_events_written_total 4\n" +
		"# HELP analytics_queue_depth Current number of analytics events waiting in the queue.\n" +
		"# TYPE analytics_queue_depth gauge\n" +
		"analytics_queue_depth 3\n"
	if !strings.HasPrefix(out, wantPrefix) {
		t.Errorf("unexpected exposition prefix:\n got: %q\nwant: %q", out[:min(len(out), len(wantPrefix))], wantPrefix)
	}

	// Spot-check values and label sets of the remaining families.
	checks := []struct {
		family string
		sample string
		labels map[string]string
		value  string
	}{
		{"cache_hits_total", "cache_hits_total", map[string]string{"route": "/{code}"}, "1"},
		{"cache_misses_total", "cache_misses_total", map[string]string{"route": "/{code}"}, "1"},
		{"rate_limit_exceeded_total", "rate_limit_exceeded_total", map[string]string{"route": "/api/v1/shorten", "algorithm": "token_bucket"}, "1"},
		{"limiter_degraded_total", "limiter_degraded_total", map[string]string{"route": "/{code}", "policy": "fail_open"}, "1"},
		{"redis_circuit_breaker_state", "redis_circuit_breaker_state", map[string]string{"route": "/{code}"}, "1"},
		{"http_requests_total", "http_requests_total", map[string]string{"method": "GET", "route": "/{code}", "status": "302"}, "1"},
	}
	for _, c := range checks {
		s := testPromFindSample(t, families, c.family, c.sample, c.labels)
		if s.value != c.value {
			t.Errorf("%s%v = %q, want %q", c.sample, c.labels, s.value, c.value)
		}
	}
}

func TestRegistryHTTPMetricsAndHistogram(t *testing.T) {
	m := New()
	m.ObserveHTTPRequest("GET", "/{code}", 302, 0.0005)
	m.ObserveHTTPRequest("GET", "/{code}", 302, 0.004)
	m.ObserveHTTPRequest("GET", "/{code}", 302, 0.001)
	m.ObserveHTTPRequest("POST", "/api/v1/shorten", 201, 0.3)
	m.ObserveHTTPRequest("POST", "/api/v1/shorten", 429, 2.75)
	m.ObserveHTTPRequest("DELETE", "/api/v1/urls/{code}", 204, 0.02)
	out := testPromScrape(t, m)
	families := testPromParse(t, out)

	// Counter series, sorted by (method, route, status), with exact lines.
	wantRequestSamples := []testPromSample{
		{name: "http_requests_total", labels: map[string]string{"method": "DELETE", "route": "/api/v1/urls/{code}", "status": "204"}, value: "1"},
		{name: "http_requests_total", labels: map[string]string{"method": "GET", "route": "/{code}", "status": "302"}, value: "3"},
		{name: "http_requests_total", labels: map[string]string{"method": "POST", "route": "/api/v1/shorten", "status": "201"}, value: "1"},
		{name: "http_requests_total", labels: map[string]string{"method": "POST", "route": "/api/v1/shorten", "status": "429"}, value: "1"},
	}
	if got := families["http_requests_total"].samples; !reflect.DeepEqual(got, wantRequestSamples) {
		t.Errorf("http_requests_total samples = %+v, want %+v", got, wantRequestSamples)
	}
	wantRawLines := []string{
		`http_requests_total{method="DELETE",route="/api/v1/urls/{code}",status="204"} 1`,
		`http_requests_total{method="GET",route="/{code}",status="302"} 3`,
		`http_requests_total{method="POST",route="/api/v1/shorten",status="201"} 1`,
		`http_requests_total{method="POST",route="/api/v1/shorten",status="429"} 1`,
		`http_request_duration_seconds_bucket{method="GET",route="/{code}",le="0.001"} 2`,
		`http_request_duration_seconds_bucket{method="GET",route="/{code}",le="+Inf"} 3`,
		`http_request_duration_seconds_sum{method="GET",route="/{code}"} ` + testPromSumOf(0.0005, 0.004, 0.001),
		`http_request_duration_seconds_count{method="GET",route="/{code}"} 3`,
	}
	for _, want := range wantRawLines {
		if !strings.Contains(out, want+"\n") {
			t.Errorf("exposition missing exact line %q", want)
		}
	}

	// GET /{code}: observations 0.0005, 0.004, 0.001.
	wantGET := []uint64{2, 2, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3, 3}
	if got := testPromHistogramBuckets(t, out, "GET", "/{code}"); !slices.Equal(got, wantGET) {
		t.Errorf("GET bucket counts = %v, want %v", got, wantGET)
	}
	// POST /api/v1/shorten: observations 0.3, 2.75.
	wantPOST := []uint64{0, 0, 0, 0, 0, 0, 0, 0, 1, 1, 1, 2, 2, 2}
	if got := testPromHistogramBuckets(t, out, "POST", "/api/v1/shorten"); !slices.Equal(got, wantPOST) {
		t.Errorf("POST bucket counts = %v, want %v", got, wantPOST)
	}
	// DELETE /api/v1/urls/{code}: observation 0.02.
	wantDELETE := []uint64{0, 0, 0, 0, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1}
	if got := testPromHistogramBuckets(t, out, "DELETE", "/api/v1/urls/{code}"); !slices.Equal(got, wantDELETE) {
		t.Errorf("DELETE bucket counts = %v, want %v", got, wantDELETE)
	}

	sum, count := testPromHistogramSeries(t, out, "GET", "/{code}")
	if sum != testPromSumOf(0.0005, 0.004, 0.001) {
		t.Errorf("GET _sum = %q, want %q", sum, testPromSumOf(0.0005, 0.004, 0.001))
	}
	if count != 3 {
		t.Errorf("GET _count = %d, want 3", count)
	}
	sum, count = testPromHistogramSeries(t, out, "POST", "/api/v1/shorten")
	if sum != testPromSumOf(0.3, 2.75) {
		t.Errorf("POST _sum = %q, want %q", sum, testPromSumOf(0.3, 2.75))
	}
	if count != 2 {
		t.Errorf("POST _count = %d, want 2", count)
	}
	sum, count = testPromHistogramSeries(t, out, "DELETE", "/api/v1/urls/{code}")
	if sum != "0.02" || count != 1 {
		t.Errorf("DELETE _sum/_count = %q/%d, want 0.02/1", sum, count)
	}

	// _sum and _count must not carry an "le" label.
	for _, s := range families["http_request_duration_seconds"].samples {
		if s.name == "http_request_duration_seconds_sum" || s.name == "http_request_duration_seconds_count" {
			if _, hasLE := s.labels["le"]; hasLE {
				t.Errorf("%s must not have an le label: %v", s.name, s.labels)
			}
			if len(s.labels) != 2 {
				t.Errorf("%s labels = %v, want only method and route", s.name, s.labels)
			}
		}
		if s.name == "http_request_duration_seconds_bucket" {
			if len(s.labels) != 3 {
				t.Errorf("_bucket labels = %v, want method, route, le", s.labels)
			}
		}
	}

	// Totals agree across the counter and the histogram.
	var counterTotal, histogramTotal uint64
	for _, s := range families["http_requests_total"].samples {
		v, err := strconv.ParseUint(s.value, 10, 64)
		if err != nil {
			t.Fatalf("counter value %q: %v", s.value, err)
		}
		counterTotal += v
	}
	for _, s := range families["http_request_duration_seconds"].samples {
		if s.name != "http_request_duration_seconds_count" {
			continue
		}
		v, err := strconv.ParseUint(s.value, 10, 64)
		if err != nil {
			t.Fatalf("_count value %q: %v", s.value, err)
		}
		histogramTotal += v
	}
	if counterTotal != 6 || histogramTotal != 6 {
		t.Errorf("counter total = %d, histogram total = %d, want 6 and 6", counterTotal, histogramTotal)
	}
}

func TestRegistryHistogramEdgeCases(t *testing.T) {
	t.Run("negative NaN and negative infinity clamp to first bucket", func(t *testing.T) {
		buckets, sum, _, _ := testPromHistogramFromObservations(t, -0.5, math.NaN(), math.Inf(-1), -1000)
		want := make([]uint64, len(testPromLeLabels))
		for i := range want {
			want[i] = 4
		}
		if !slices.Equal(buckets, want) {
			t.Errorf("buckets = %v, want %v", buckets, want)
		}
		if sum != "0" {
			t.Errorf("_sum = %q, want %q", sum, "0")
		}
	})

	t.Run("negative zero normalises to zero", func(t *testing.T) {
		buckets, sum, _, text := testPromHistogramFromObservations(t, math.Copysign(0, -1))
		if buckets[0] != 1 || buckets[len(buckets)-1] != 1 {
			t.Errorf("buckets = %v, want first and last bucket 1", buckets)
		}
		if sum != "0" {
			t.Errorf("_sum = %q, want %q", sum, "0")
		}
		if !strings.Contains(text, `http_request_duration_seconds_count{method="GET",route="/x"} 1`) {
			t.Errorf("missing _count line in %q", text)
		}
	})

	t.Run("bucket boundaries are inclusive", func(t *testing.T) {
		buckets, sum, _, _ := testPromHistogramFromObservations(t, 0.001, 0.0025, 10)
		// 0.001 -> le="0.001"; 0.0025 -> le="0.0025"; 10 -> le="10".
		want := []uint64{1, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 3, 3}
		if !slices.Equal(buckets, want) {
			t.Errorf("buckets = %v, want %v", buckets, want)
		}
		if wantSum := testPromSumOf(0.001, 0.0025, 10); sum != wantSum {
			t.Errorf("_sum = %q, want %q", sum, wantSum)
		}
	})

	t.Run("value just below first boundary still lands in first bucket", func(t *testing.T) {
		buckets, _, _, _ := testPromHistogramFromObservations(t, 0.000999999)
		want := make([]uint64, len(testPromLeLabels))
		for i := range want {
			want[i] = 1
		}
		if !slices.Equal(buckets, want) {
			t.Errorf("buckets = %v, want %v", buckets, want)
		}
	})

	t.Run("value above largest finite bucket lands only in plus Inf", func(t *testing.T) {
		buckets, sum, _, _ := testPromHistogramFromObservations(t, 12.5)
		want := make([]uint64, len(testPromLeLabels))
		want[len(want)-1] = 1
		if !slices.Equal(buckets, want) {
			t.Errorf("buckets = %v, want %v", buckets, want)
		}
		if sum != "12.5" {
			t.Errorf("_sum = %q, want %q", sum, "12.5")
		}
	})

	t.Run("positive infinity only", func(t *testing.T) {
		buckets, sum, count, _ := testPromHistogramFromObservations(t, math.Inf(1))
		want := make([]uint64, len(testPromLeLabels))
		want[len(want)-1] = 1
		if !slices.Equal(buckets, want) {
			t.Errorf("buckets = %v, want %v (all finite buckets zero)", buckets, want)
		}
		if sum != "+Inf" {
			t.Errorf("_sum = %q, want %q", sum, "+Inf")
		}
		if count != 1 {
			t.Errorf("_count = %d, want 1", count)
		}
	})

	t.Run("finite observation after positive infinity", func(t *testing.T) {
		buckets, sum, count, _ := testPromHistogramFromObservations(t, math.Inf(1), 0.5)
		// 0.5 lands in le="0.5" and every larger bucket; +Inf sees both.
		want := []uint64{0, 0, 0, 0, 0, 0, 0, 0, 1, 1, 1, 1, 1, 2}
		if !slices.Equal(buckets, want) {
			t.Errorf("buckets = %v, want %v", buckets, want)
		}
		if sum != "+Inf" {
			t.Errorf("_sum = %q, want %q", sum, "+Inf")
		}
		if count != 2 {
			t.Errorf("_count = %d, want 2", count)
		}
	})

	t.Run("ten seconds lands in the last finite bucket", func(t *testing.T) {
		buckets, sum, _, _ := testPromHistogramFromObservations(t, 10)
		// 10 is exactly the le="10" bound: buckets up to le="5" stay at zero
		// and le="10" plus le="+Inf" are the only non-zero entries.
		want := make([]uint64, len(testPromLeLabels))
		for i, le := range testPromLeLabels {
			if le == "10" || le == "+Inf" {
				want[i] = 1
			}
		}
		if !slices.Equal(buckets, want) {
			t.Errorf("buckets = %v, want %v", buckets, want)
		}
		if sum != "10" {
			t.Errorf("_sum = %q, want %q", sum, "10")
		}
	})
}

func TestRegistryCountersAndGauges(t *testing.T) {
	m := New()

	// Lazy creation: observing only cache hits must not materialise other families.
	m.IncCacheHit("/z")
	out := testPromScrape(t, m)
	if names := testPromFamilyNamesInOrder(out); !slices.Equal(names, []string{"cache_hits_total"}) {
		t.Fatalf("families after first cache hit = %v, want only cache_hits_total", names)
	}

	// Counter increments across several label sets, inserted out of order.
	// (/z already has one hit from the lazy-creation check above.)
	m.IncCacheHit("/a")
	m.IncCacheHit("/a")
	m.IncCacheMiss("/m")
	m.IncCacheMiss("/b")
	m.IncCacheMiss("/b")
	m.IncCacheMiss("/b")

	m.IncRateLimitExceeded("/b", "token_bucket")
	m.IncRateLimitExceeded("/a", "sliding_window_counter")
	m.IncRateLimitExceeded("/a", "token_bucket")
	m.IncRateLimitExceeded("/a", "token_bucket")

	m.IncLimiterDegraded("/b", "fail_open")
	m.IncLimiterDegraded("/a", "fail_closed")
	m.IncLimiterDegraded("/a", "fail_closed")
	m.IncLimiterDegraded("/a", "fail_open")
	m.IncLimiterDegraded("/a", "fail_open")
	m.IncLimiterDegraded("/a", "fail_open")

	// Gauge: set, overwrite, and special float values.
	m.SetCircuitBreakerState("/b", 2)
	m.SetCircuitBreakerState("/a", 1)
	m.SetCircuitBreakerState("/a", 0) // overwrite 1 with 0
	m.SetCircuitBreakerState("/c", 2.5)
	m.SetCircuitBreakerState("/d", -1.5)
	m.SetCircuitBreakerState("/e", math.NaN())
	m.SetCircuitBreakerState("/f", math.Inf(1))
	m.SetCircuitBreakerState("/g", math.Inf(-1))
	m.SetCircuitBreakerState("/b", 0) // overwrite 2 with 0
	m.SetCircuitBreakerState("/h", 1)
	m.SetCircuitBreakerState("/h", 2) // overwrite 1 with 2

	out = testPromScrape(t, m)
	families := testPromParse(t, out)

	wantSamples := map[string][]testPromSample{
		"cache_hits_total": {
			{name: "cache_hits_total", labels: map[string]string{"route": "/a"}, value: "2"},
			{name: "cache_hits_total", labels: map[string]string{"route": "/z"}, value: "1"},
		},
		"cache_misses_total": {
			{name: "cache_misses_total", labels: map[string]string{"route": "/b"}, value: "3"},
			{name: "cache_misses_total", labels: map[string]string{"route": "/m"}, value: "1"},
		},
		"rate_limit_exceeded_total": {
			{name: "rate_limit_exceeded_total", labels: map[string]string{"route": "/a", "algorithm": "sliding_window_counter"}, value: "1"},
			{name: "rate_limit_exceeded_total", labels: map[string]string{"route": "/a", "algorithm": "token_bucket"}, value: "2"},
			{name: "rate_limit_exceeded_total", labels: map[string]string{"route": "/b", "algorithm": "token_bucket"}, value: "1"},
		},
		"limiter_degraded_total": {
			{name: "limiter_degraded_total", labels: map[string]string{"route": "/a", "policy": "fail_closed"}, value: "2"},
			{name: "limiter_degraded_total", labels: map[string]string{"route": "/a", "policy": "fail_open"}, value: "3"},
			{name: "limiter_degraded_total", labels: map[string]string{"route": "/b", "policy": "fail_open"}, value: "1"},
		},
		"redis_circuit_breaker_state": {
			{name: "redis_circuit_breaker_state", labels: map[string]string{"route": "/a"}, value: "0"},
			{name: "redis_circuit_breaker_state", labels: map[string]string{"route": "/b"}, value: "0"},
			{name: "redis_circuit_breaker_state", labels: map[string]string{"route": "/c"}, value: "2.5"},
			{name: "redis_circuit_breaker_state", labels: map[string]string{"route": "/d"}, value: "-1.5"},
			{name: "redis_circuit_breaker_state", labels: map[string]string{"route": "/e"}, value: "NaN"},
			{name: "redis_circuit_breaker_state", labels: map[string]string{"route": "/f"}, value: "+Inf"},
			{name: "redis_circuit_breaker_state", labels: map[string]string{"route": "/g"}, value: "-Inf"},
			{name: "redis_circuit_breaker_state", labels: map[string]string{"route": "/h"}, value: "2"},
		},
	}
	for family, want := range wantSamples {
		got, ok := families[family]
		if !ok {
			t.Errorf("family %q missing", family)
			continue
		}
		if !reflect.DeepEqual(got.samples, want) {
			t.Errorf("%s samples:\n got: %+v\nwant: %+v", family, got.samples, want)
		}
	}

	wantLines := []string{
		`cache_hits_total{route="/a"} 2`,
		`cache_hits_total{route="/z"} 1`,
		`cache_misses_total{route="/b"} 3`,
		`rate_limit_exceeded_total{route="/a",algorithm="sliding_window_counter"} 1`,
		`rate_limit_exceeded_total{route="/a",algorithm="token_bucket"} 2`,
		`limiter_degraded_total{route="/a",policy="fail_open"} 3`,
		`redis_circuit_breaker_state{route="/a"} 0`,
		`redis_circuit_breaker_state{route="/c"} 2.5`,
		`redis_circuit_breaker_state{route="/d"} -1.5`,
		`redis_circuit_breaker_state{route="/e"} NaN`,
		`redis_circuit_breaker_state{route="/f"} +Inf`,
		`redis_circuit_breaker_state{route="/g"} -Inf`,
	}
	for _, want := range wantLines {
		if !strings.Contains(out, want+"\n") {
			t.Errorf("exposition missing exact line %q", want)
		}
	}
	// A route that was never set must not appear.
	if strings.Contains(out, `route="/never-set"`) {
		t.Error("unexpected never-set route in output")
	}

	// Setting a gauge to zero later must still emit it, and only once per route.
	m2 := New()
	m2.SetCircuitBreakerState("/r", 1)
	m2.SetCircuitBreakerState("/r", 0)
	out2 := testPromScrape(t, m2)
	parsed2 := testPromParse(t, out2)
	s := testPromFindSample(t, parsed2, "redis_circuit_breaker_state", "redis_circuit_breaker_state", map[string]string{"route": "/r"})
	if s.value != "0" {
		t.Errorf("overwritten gauge value = %q, want %q", s.value, "0")
	}
	if len(parsed2["redis_circuit_breaker_state"].samples) != 1 {
		t.Errorf("overwritten gauge emitted %d samples, want 1", len(parsed2["redis_circuit_breaker_state"].samples))
	}
}

func TestRegistryAnalyticsMetrics(t *testing.T) {
	m := New()
	m.IncAnalyticsDropped()
	m.IncAnalyticsDropped()
	m.IncAnalyticsDropped()
	out := testPromScrape(t, m)
	families := testPromParse(t, out)
	if names := testPromFamilyNamesInOrder(out); !slices.Equal(names, []string{"analytics_dropped_total"}) {
		t.Fatalf("families = %v, want only analytics_dropped_total", names)
	}
	dropped := testPromFindSample(t, families, "analytics_dropped_total", "analytics_dropped_total", nil)
	if dropped.value != "3" || len(dropped.labels) != 0 {
		t.Errorf("analytics_dropped_total = %q labels=%v, want 3 with no labels", dropped.value, dropped.labels)
	}
	if !strings.Contains(out, "analytics_dropped_total 3\n") {
		t.Errorf("exact unlabelled counter line missing from %q", out)
	}

	// A negative write is ignored and must not create the series.
	m.AddAnalyticsWritten(-5)
	if strings.Contains(testPromScrape(t, m), "analytics_events_written_total") {
		t.Error("negative AddAnalyticsWritten created analytics_events_written_total")
	}
	// A zero write marks the series observed without changing its total.
	m.AddAnalyticsWritten(0)
	families = testPromParse(t, testPromScrape(t, m))
	written := testPromFindSample(t, families, "analytics_events_written_total", "analytics_events_written_total", nil)
	if written.value != "0" {
		t.Errorf("analytics_events_written_total after Add(0) = %q, want 0", written.value)
	}
	m.AddAnalyticsWritten(5)
	families = testPromParse(t, testPromScrape(t, m))
	written = testPromFindSample(t, families, "analytics_events_written_total", "analytics_events_written_total", nil)
	if written.value != "5" {
		t.Errorf("analytics_events_written_total after Add(5) = %q, want 5", written.value)
	}

	// Queue depth gauge: zero must be emitted once set, then overwrite.
	families = testPromParse(t, testPromScrape(t, m))
	if _, ok := families["analytics_queue_depth"]; ok {
		t.Fatal("analytics_queue_depth emitted before being set")
	}
	m.SetAnalyticsQueueDepth(0)
	out = testPromScrape(t, m)
	families = testPromParse(t, out)
	depth := testPromFindSample(t, families, "analytics_queue_depth", "analytics_queue_depth", nil)
	if depth.value != "0" {
		t.Errorf("analytics_queue_depth after Set(0) = %q, want 0", depth.value)
	}
	if !strings.Contains(out, "analytics_queue_depth 0\n") {
		t.Errorf("exact zero gauge line missing from %q", out)
	}
	m.SetAnalyticsQueueDepth(7)
	m.SetAnalyticsQueueDepth(-2)
	families = testPromParse(t, testPromScrape(t, m))
	depth = testPromFindSample(t, families, "analytics_queue_depth", "analytics_queue_depth", nil)
	if depth.value != "-2" {
		t.Errorf("analytics_queue_depth after overwrite = %q, want -2", depth.value)
	}

	// Gauges use Go's shortest float formatting, so 12345 stays decimal while
	// very large magnitudes use exponent notation.
	m.SetAnalyticsQueueDepth(12345)
	families = testPromParse(t, testPromScrape(t, m))
	depth = testPromFindSample(t, families, "analytics_queue_depth", "analytics_queue_depth", nil)
	if depth.value != "12345" {
		t.Errorf("analytics_queue_depth = %q, want 12345", depth.value)
	}
	m.SetAnalyticsQueueDepth(1 << 40)
	families = testPromParse(t, testPromScrape(t, m))
	depth = testPromFindSample(t, families, "analytics_queue_depth", "analytics_queue_depth", nil)
	if want := strconv.FormatFloat(float64(1<<40), 'g', -1, 64); depth.value != want {
		t.Errorf("large analytics_queue_depth = %q, want %q", depth.value, want)
	}

	// Large counters stay exact uint64 integers, and addition saturates.
	big := New()
	big.AddAnalyticsWritten(1 << 62)
	big.AddAnalyticsWritten(3)
	families = testPromParse(t, testPromScrape(t, big))
	written = testPromFindSample(t, families, "analytics_events_written_total", "analytics_events_written_total", nil)
	if want := "4611686018427387907"; written.value != want {
		t.Errorf("large counter = %q, want %q", written.value, want)
	}

	sat := New()
	maxInt64 := int64(^uint64(0) >> 1)
	// Two max-int64 additions still fit in a uint64 (2^64-2); the third
	// overflows and must saturate at the maximum uint64 instead of wrapping.
	sat.AddAnalyticsWritten(maxInt64)
	sat.AddAnalyticsWritten(maxInt64)
	sat.AddAnalyticsWritten(maxInt64)
	families = testPromParse(t, testPromScrape(t, sat))
	written = testPromFindSample(t, families, "analytics_events_written_total", "analytics_events_written_total", nil)
	if want := strconv.FormatUint(^uint64(0), 10); written.value != want {
		t.Errorf("saturated counter = %q, want %q", written.value, want)
	}
}

func TestRegistryLabelEscaping(t *testing.T) {
	route := "a\"b\\c\nd"
	method := "G\"E\\T\n"
	algorithm := "algo\"x\\y\nz"
	policy := "policy\\\"\n"

	m := New()
	m.ObserveHTTPRequest(method, route, 429, 0.25)
	m.IncCacheHit(route)
	m.IncCacheMiss(route)
	m.IncRateLimitExceeded(route, algorithm)
	m.IncLimiterDegraded(route, policy)
	m.SetCircuitBreakerState(route, 1)
	out := testPromScrape(t, m)

	// Raw output must contain the Prometheus escapes, not raw quotes/newlines.
	wantRawLines := []string{
		`http_requests_total{method="G\"E\\T\n",route="a\"b\\c\nd",status="429"} 1`,
		`http_request_duration_seconds_bucket{method="G\"E\\T\n",route="a\"b\\c\nd",le="0.25"} 1`,
		`http_request_duration_seconds_sum{method="G\"E\\T\n",route="a\"b\\c\nd"} 0.25`,
		`http_request_duration_seconds_count{method="G\"E\\T\n",route="a\"b\\c\nd"} 1`,
		`cache_hits_total{route="a\"b\\c\nd"} 1`,
		`cache_misses_total{route="a\"b\\c\nd"} 1`,
		`rate_limit_exceeded_total{route="a\"b\\c\nd",algorithm="algo\"x\\y\nz"} 1`,
		`limiter_degraded_total{route="a\"b\\c\nd",policy="policy\\\"\n"} 1`,
		`redis_circuit_breaker_state{route="a\"b\\c\nd"} 1`,
	}
	for _, want := range wantRawLines {
		if !strings.Contains(out, want+"\n") {
			t.Errorf("exposition missing escaped line %q\nfull output:\n%s", want, out)
		}
	}

	// Parsing must round-trip every escaped label value to the original text.
	families := testPromParse(t, out)
	testPromFindSample(t, families, "http_requests_total", "http_requests_total", map[string]string{
		"method": method, "route": route, "status": "429",
	})
	testPromFindSample(t, families, "http_request_duration_seconds", "http_request_duration_seconds_sum", map[string]string{
		"method": method, "route": route,
	})
	testPromFindSample(t, families, "cache_hits_total", "cache_hits_total", map[string]string{"route": route})
	testPromFindSample(t, families, "cache_misses_total", "cache_misses_total", map[string]string{"route": route})
	testPromFindSample(t, families, "rate_limit_exceeded_total", "rate_limit_exceeded_total", map[string]string{
		"route": route, "algorithm": algorithm,
	})
	testPromFindSample(t, families, "limiter_degraded_total", "limiter_degraded_total", map[string]string{
		"route": route, "policy": policy,
	})
	testPromFindSample(t, families, "redis_circuit_breaker_state", "redis_circuit_breaker_state", map[string]string{"route": route})

	// Empty label values are still rendered as labels.
	empty := New()
	empty.ObserveHTTPRequest("", "", 200, 0)
	emptyOut := testPromScrape(t, empty)
	for _, want := range []string{
		`http_requests_total{method="",route="",status="200"} 1`,
		`http_request_duration_seconds_bucket{method="",route="",le="0.001"} 1`,
		`http_request_duration_seconds_count{method="",route=""} 1`,
	} {
		if !strings.Contains(emptyOut, want+"\n") {
			t.Errorf("exposition missing empty-label line %q", want)
		}
	}
	testPromParse(t, emptyOut)

	// Escaping helpers directly: tabs, quotes, and other bytes pass through.
	var labelBuf bytes.Buffer
	writeLabelEscaped(&labelBuf, "a\\b\"c\nd\te")
	if got, want := labelBuf.String(), `a\\b\"c\nd`+"\te"; got != want {
		t.Errorf("writeLabelEscaped = %q, want %q", got, want)
	}
	var helpBuf bytes.Buffer
	writeHelpEscaped(&helpBuf, "line1\\x\nline2\t\"quoted\"")
	if got, want := helpBuf.String(), `line1\\x\nline2`+"\t\"quoted\""; got != want {
		t.Errorf("writeHelpEscaped = %q, want %q", got, want)
	}
}

func TestRegistryDeterminismAndSorting(t *testing.T) {
	// The same final state built through different call orders must render
	// byte-identically, and repeated scrapes must not change.
	m1 := New()
	m2 := New()

	m1.IncCacheHit("/a")
	m1.IncCacheHit("/b")
	m1.ObserveHTTPRequest("GET", "/{code}", 302, 0.25)
	m1.ObserveHTTPRequest("POST", "/api/v1/shorten", 201, 0.5)
	m1.IncRateLimitExceeded("/api/v1/shorten", "token_bucket")
	m1.SetCircuitBreakerState("/{code}", 1)
	m1.SetCircuitBreakerState("/api/v1/shorten", 0)

	m2.SetCircuitBreakerState("/api/v1/shorten", 2)
	m2.ObserveHTTPRequest("POST", "/api/v1/shorten", 201, 0.5)
	m2.SetCircuitBreakerState("/api/v1/shorten", 0)
	m2.IncRateLimitExceeded("/api/v1/shorten", "token_bucket")
	m2.IncCacheHit("/b")
	m2.SetCircuitBreakerState("/{code}", 1)
	m2.IncCacheHit("/a")
	m2.ObserveHTTPRequest("GET", "/{code}", 302, 0.25)

	out1 := testPromScrape(t, m1)
	out1Again := testPromScrape(t, m1)
	out2 := testPromScrape(t, m2)
	if out1 != out1Again {
		t.Error("two consecutive WriteTo calls produced different output")
	}
	if out1 != out2 {
		t.Errorf("insertion order changed output:\n--- m1 ---\n%s\n--- m2 ---\n%s", out1, out2)
	}
	if !slices.IsSorted(testPromFamilyNamesInOrder(out1)) {
		t.Errorf("families are not sorted: %v", testPromFamilyNamesInOrder(out1))
	}

	// Series inside each family must be sorted by their label values in
	// declaration order, regardless of insertion order.
	m := New()
	m.ObserveHTTPRequest("POST", "/z", 500, 0.125)
	m.ObserveHTTPRequest("GET", "/z", 200, 0.125)
	m.ObserveHTTPRequest("GET", "/a", 302, 0.125)
	m.ObserveHTTPRequest("GET", "/a", 200, 0.125)
	m.ObserveHTTPRequest("DELETE", "/a", 204, 0.125)
	m.ObserveHTTPRequest("GET", "/b", 429, 0.125)
	m.ObserveHTTPRequest("POST", "/a", 201, 0.125)

	m.IncCacheHit("/z")
	m.IncCacheHit("/a")
	m.IncCacheHit("/m")
	m.IncCacheMiss("/y")
	m.IncCacheMiss("/b")
	m.IncRateLimitExceeded("/b", "token_bucket")
	m.IncRateLimitExceeded("/a", "sliding_window_counter")
	m.IncRateLimitExceeded("/a", "token_bucket")
	m.IncLimiterDegraded("/b", "fail_open")
	m.IncLimiterDegraded("/a", "fail_open")
	m.IncLimiterDegraded("/a", "fail_closed")
	m.SetCircuitBreakerState("/z", 2)
	m.SetCircuitBreakerState("/a", 0)

	out := testPromScrape(t, m)
	families := testPromParse(t, out)

	wantRequests := []testPromSample{
		{name: "http_requests_total", labels: map[string]string{"method": "DELETE", "route": "/a", "status": "204"}, value: "1"},
		{name: "http_requests_total", labels: map[string]string{"method": "GET", "route": "/a", "status": "200"}, value: "1"},
		{name: "http_requests_total", labels: map[string]string{"method": "GET", "route": "/a", "status": "302"}, value: "1"},
		{name: "http_requests_total", labels: map[string]string{"method": "GET", "route": "/b", "status": "429"}, value: "1"},
		{name: "http_requests_total", labels: map[string]string{"method": "GET", "route": "/z", "status": "200"}, value: "1"},
		{name: "http_requests_total", labels: map[string]string{"method": "POST", "route": "/a", "status": "201"}, value: "1"},
		{name: "http_requests_total", labels: map[string]string{"method": "POST", "route": "/z", "status": "500"}, value: "1"},
	}
	if got := families["http_requests_total"].samples; !reflect.DeepEqual(got, wantRequests) {
		t.Errorf("http_requests_total order:\n got: %+v\nwant: %+v", got, wantRequests)
	}

	wantCacheHits := []testPromSample{
		{name: "cache_hits_total", labels: map[string]string{"route": "/a"}, value: "1"},
		{name: "cache_hits_total", labels: map[string]string{"route": "/m"}, value: "1"},
		{name: "cache_hits_total", labels: map[string]string{"route": "/z"}, value: "1"},
	}
	if got := families["cache_hits_total"].samples; !reflect.DeepEqual(got, wantCacheHits) {
		t.Errorf("cache_hits_total order:\n got: %+v\nwant: %+v", got, wantCacheHits)
	}
	wantCacheMisses := []testPromSample{
		{name: "cache_misses_total", labels: map[string]string{"route": "/b"}, value: "1"},
		{name: "cache_misses_total", labels: map[string]string{"route": "/y"}, value: "1"},
	}
	if got := families["cache_misses_total"].samples; !reflect.DeepEqual(got, wantCacheMisses) {
		t.Errorf("cache_misses_total order:\n got: %+v\nwant: %+v", got, wantCacheMisses)
	}
	wantRateLimit := []testPromSample{
		{name: "rate_limit_exceeded_total", labels: map[string]string{"route": "/a", "algorithm": "sliding_window_counter"}, value: "1"},
		{name: "rate_limit_exceeded_total", labels: map[string]string{"route": "/a", "algorithm": "token_bucket"}, value: "1"},
		{name: "rate_limit_exceeded_total", labels: map[string]string{"route": "/b", "algorithm": "token_bucket"}, value: "1"},
	}
	if got := families["rate_limit_exceeded_total"].samples; !reflect.DeepEqual(got, wantRateLimit) {
		t.Errorf("rate_limit_exceeded_total order:\n got: %+v\nwant: %+v", got, wantRateLimit)
	}
	wantDegraded := []testPromSample{
		{name: "limiter_degraded_total", labels: map[string]string{"route": "/a", "policy": "fail_closed"}, value: "1"},
		{name: "limiter_degraded_total", labels: map[string]string{"route": "/a", "policy": "fail_open"}, value: "1"},
		{name: "limiter_degraded_total", labels: map[string]string{"route": "/b", "policy": "fail_open"}, value: "1"},
	}
	if got := families["limiter_degraded_total"].samples; !reflect.DeepEqual(got, wantDegraded) {
		t.Errorf("limiter_degraded_total order:\n got: %+v\nwant: %+v", got, wantDegraded)
	}
	wantBreaker := []testPromSample{
		{name: "redis_circuit_breaker_state", labels: map[string]string{"route": "/a"}, value: "0"},
		{name: "redis_circuit_breaker_state", labels: map[string]string{"route": "/z"}, value: "2"},
	}
	if got := families["redis_circuit_breaker_state"].samples; !reflect.DeepEqual(got, wantBreaker) {
		t.Errorf("redis_circuit_breaker_state order:\n got: %+v\nwant: %+v", got, wantBreaker)
	}

	// Histogram series are sorted by (method, route) and each series emits
	// buckets, then _sum, then _count.
	var seriesOrder []string
	seen := make(map[string]bool)
	for _, s := range families["http_request_duration_seconds"].samples {
		key := s.labels["method"] + " " + s.labels["route"]
		if !seen[key] {
			seen[key] = true
			seriesOrder = append(seriesOrder, key)
		}
	}
	wantSeriesOrder := []string{"DELETE /a", "GET /a", "GET /b", "GET /z", "POST /a", "POST /z"}
	if !slices.Equal(seriesOrder, wantSeriesOrder) {
		t.Errorf("histogram series order = %v, want %v", seriesOrder, wantSeriesOrder)
	}

	// No family block may be interleaved with another.
	names := testPromFamilyNamesInOrder(out)
	lastIndex := -1
	for _, name := range names {
		idx := strings.Index(out, "# HELP "+name+" ")
		if idx <= lastIndex {
			t.Errorf("family %s is out of order or interleaved (index %d after %d)", name, idx, lastIndex)
		}
		lastIndex = idx
	}
}

func TestRegistryHandler(t *testing.T) {
	m := New()
	testPromPopulateAll(m)
	handler := m.Handler()

	do := func(method, target string) *httptest.ResponseRecorder {
		t.Helper()
		req := httptest.NewRequest(method, target, nil)
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		return rec
	}

	wantBody := testPromScrape(t, m)
	for _, target := range []string{"/metrics", "/any/other/path?probe=1"} {
		rec := do(http.MethodGet, target)
		if rec.Code != http.StatusOK {
			t.Errorf("GET %s status = %d, want 200", target, rec.Code)
		}
		if got, want := rec.Header().Get("Content-Type"), "text/plain; version=0.0.4; charset=utf-8"; got != want {
			t.Errorf("GET %s Content-Type = %q, want %q", target, got, want)
		}
		if got := rec.Header().Get("Content-Length"); got != strconv.Itoa(len(wantBody)) {
			t.Errorf("GET %s Content-Length = %q, want %d", target, got, len(wantBody))
		}
		if got := rec.Body.String(); got != wantBody {
			t.Errorf("GET %s body differs from WriteTo output", target)
		}
	}

	// HEAD returns headers but no body.
	rec := do(http.MethodHead, "/metrics")
	if rec.Code != http.StatusOK {
		t.Errorf("HEAD status = %d, want 200", rec.Code)
	}
	if got, want := rec.Header().Get("Content-Type"), "text/plain; version=0.0.4; charset=utf-8"; got != want {
		t.Errorf("HEAD Content-Type = %q, want %q", got, want)
	}
	if got := rec.Header().Get("Content-Length"); got != strconv.Itoa(len(wantBody)) {
		t.Errorf("HEAD Content-Length = %q, want %d", got, len(wantBody))
	}
	if rec.Body.Len() != 0 {
		t.Errorf("HEAD body has %d bytes, want 0", rec.Body.Len())
	}

	// Updates are visible on the next scrape.
	m.IncCacheHit("/new-route")
	rec = do(http.MethodGet, "/metrics")
	if rec.Code != http.StatusOK {
		t.Fatalf("GET after update status = %d, want 200", rec.Code)
	}
	if got := rec.Body.String(); got != testPromScrape(t, m) {
		t.Error("GET after update does not reflect the updated snapshot")
	}
	if !strings.Contains(rec.Body.String(), `cache_hits_total{route="/new-route"} 1`+"\n") {
		t.Errorf("updated series missing from handler response")
	}

	// Every other method is rejected with 405 and an Allow header.
	for _, method := range []string{http.MethodPost, http.MethodPut, http.MethodDelete, http.MethodPatch, http.MethodOptions} {
		rec := do(method, "/metrics")
		if rec.Code != http.StatusMethodNotAllowed {
			t.Errorf("%s status = %d, want 405", method, rec.Code)
		}
		if got, want := rec.Header().Get("Allow"), "GET, HEAD"; got != want {
			t.Errorf("%s Allow = %q, want %q", method, got, want)
		}
		if rec.Body.Len() == 0 {
			t.Errorf("%s 405 response has an empty body", method)
		}
	}

	// A fresh registry still serves 200 with an empty body.
	fresh := New()
	rec = httptest.NewRecorder()
	fresh.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusOK {
		t.Errorf("fresh GET status = %d, want 200", rec.Code)
	}
	if got, want := rec.Header().Get("Content-Type"), "text/plain; version=0.0.4; charset=utf-8"; got != want {
		t.Errorf("fresh GET Content-Type = %q, want %q", got, want)
	}
	if got := rec.Header().Get("Content-Length"); got != "0" {
		t.Errorf("fresh GET Content-Length = %q, want %q", got, "0")
	}
	if rec.Body.Len() != 0 {
		t.Errorf("fresh GET body = %q, want empty", rec.Body.String())
	}
}

// testPromFailWriter always fails.
type testPromFailWriter struct{ err error }

func (w testPromFailWriter) Write(p []byte) (int, error) { return 0, w.err }

// testPromShortWriter writes all but the last byte and reports success.
type testPromShortWriter struct{}

func (testPromShortWriter) Write(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	return len(p) - 1, nil
}

func TestRegistryWriteToErrors(t *testing.T) {
	m := New()
	testPromPopulateAll(m)

	boom := errors.New("boom")
	if err := m.WriteTo(testPromFailWriter{err: boom}); !errors.Is(err, boom) {
		t.Errorf("failing writer error = %v, want %v", err, boom)
	}
	if err := m.WriteTo(testPromShortWriter{}); !errors.Is(err, io.ErrShortWrite) {
		t.Errorf("short writer error = %v, want %v", err, io.ErrShortWrite)
	}
	if err := m.WriteTo(nil); err == nil {
		t.Error("nil writer returned nil error, want non-nil error")
	}

	// A writer returning an error alongside a partial count reports that error.
	partial := errors.New("partial failure")
	if err := m.WriteTo(testPromFailWriter{err: partial}); !errors.Is(err, partial) {
		t.Errorf("partial writer error = %v, want %v", err, partial)
	}
}

func TestRegistryConcurrentMutationsAndScrapes(t *testing.T) {
	const (
		goroutines = 50
		iterations = 200
	)
	m := New()

	var done atomic.Bool
	var scrapes atomic.Int64
	scrapeErr := make(chan error, 1)
	scrapeDone := make(chan struct{})
	started := make(chan struct{})
	go func() {
		defer close(scrapeDone)
		var startOnce sync.Once
		for !done.Load() {
			var buf bytes.Buffer
			if err := m.WriteTo(&buf); err != nil {
				scrapeErr <- fmt.Errorf("WriteTo: %w", err)
				return
			}
			if err := testPromBasicValidate(buf.String()); err != nil {
				scrapeErr <- fmt.Errorf("inconsistent scrape: %w", err)
				return
			}
			scrapes.Add(1)
			startOnce.Do(func() { close(started) })
			runtime.Gosched()
		}
	}()
	<-started

	var wg sync.WaitGroup
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < iterations; i++ {
				if i%2 == 0 {
					m.ObserveHTTPRequest("GET", "/{code}", 302, 0.25)
					m.IncCacheHit("/{code}")
					m.IncRateLimitExceeded("/{code}", "token_bucket")
					m.IncLimiterDegraded("/{code}", "fail_open")
					m.SetCircuitBreakerState("/{code}", float64(i%3))
				} else {
					m.ObserveHTTPRequest("POST", "/api/v1/shorten", 429, 0.5)
					m.IncCacheMiss("/api/v1/shorten")
					m.IncRateLimitExceeded("/api/v1/shorten", "sliding_window_counter")
					m.IncLimiterDegraded("/api/v1/shorten", "fail_closed")
					m.SetCircuitBreakerState("/api/v1/shorten", 1)
				}
				m.IncAnalyticsDropped()
				m.AddAnalyticsWritten(2)
				m.SetAnalyticsQueueDepth(int64(i + g))
			}
		}(g)
	}
	wg.Wait()
	done.Store(true)
	<-scrapeDone

	select {
	case err := <-scrapeErr:
		t.Fatal(err)
	default:
	}
	if got := scrapes.Load(); got == 0 {
		t.Fatal("scraper performed no scrapes")
	}

	// Make the final queue depth deterministic after the concurrent writes.
	m.SetAnalyticsQueueDepth(7)
	out := testPromScrape(t, m)
	families := testPromParse(t, out)

	const (
		perRoute  = goroutines * iterations / 2 // 5000
		totalHTTP = goroutines * iterations     // 10000
	)
	reqSamples := []testPromSample{
		{name: "http_requests_total", labels: map[string]string{"method": "GET", "route": "/{code}", "status": "302"}, value: strconv.Itoa(perRoute)},
		{name: "http_requests_total", labels: map[string]string{"method": "POST", "route": "/api/v1/shorten", "status": "429"}, value: strconv.Itoa(perRoute)},
	}
	if got := families["http_requests_total"].samples; !reflect.DeepEqual(got, reqSamples) {
		t.Errorf("http_requests_total samples = %+v, want %+v", got, reqSamples)
	}

	sumGET, countGET := testPromHistogramSeries(t, out, "GET", "/{code}")
	if countGET != perRoute {
		t.Errorf("GET _count = %d, want %d", countGET, perRoute)
	}
	if sumGET != "1250" {
		t.Errorf("GET _sum = %q, want 1250", sumGET)
	}
	sumPOST, countPOST := testPromHistogramSeries(t, out, "POST", "/api/v1/shorten")
	if countPOST != perRoute {
		t.Errorf("POST _count = %d, want %d", countPOST, perRoute)
	}
	if sumPOST != "2500" {
		t.Errorf("POST _sum = %q, want 2500", sumPOST)
	}
	if countGET+countPOST != totalHTTP {
		t.Errorf("histogram _count total = %d, want %d", countGET+countPOST, totalHTTP)
	}

	bucketsGET := testPromHistogramBuckets(t, out, "GET", "/{code}")
	wantBucketsGET := []uint64{0, 0, 0, 0, 0, 0, 0, perRoute, perRoute, perRoute, perRoute, perRoute, perRoute, perRoute}
	if !slices.Equal(bucketsGET, wantBucketsGET) {
		t.Errorf("GET buckets = %v, want %v", bucketsGET, wantBucketsGET)
	}
	bucketsPOST := testPromHistogramBuckets(t, out, "POST", "/api/v1/shorten")
	wantBucketsPOST := []uint64{0, 0, 0, 0, 0, 0, 0, 0, perRoute, perRoute, perRoute, perRoute, perRoute, perRoute}
	if !slices.Equal(bucketsPOST, wantBucketsPOST) {
		t.Errorf("POST buckets = %v, want %v", bucketsPOST, wantBucketsPOST)
	}

	wantByFamily := map[string][]testPromSample{
		"cache_hits_total": {
			{name: "cache_hits_total", labels: map[string]string{"route": "/{code}"}, value: strconv.Itoa(perRoute)},
		},
		"cache_misses_total": {
			{name: "cache_misses_total", labels: map[string]string{"route": "/api/v1/shorten"}, value: strconv.Itoa(perRoute)},
		},
		// Series are sorted lexicographically by their first label, and
		// "/api/v1/shorten" sorts before "/{code}" ('a' < '{').
		"rate_limit_exceeded_total": {
			{name: "rate_limit_exceeded_total", labels: map[string]string{"route": "/api/v1/shorten", "algorithm": "sliding_window_counter"}, value: strconv.Itoa(perRoute)},
			{name: "rate_limit_exceeded_total", labels: map[string]string{"route": "/{code}", "algorithm": "token_bucket"}, value: strconv.Itoa(perRoute)},
		},
		"limiter_degraded_total": {
			{name: "limiter_degraded_total", labels: map[string]string{"route": "/api/v1/shorten", "policy": "fail_closed"}, value: strconv.Itoa(perRoute)},
			{name: "limiter_degraded_total", labels: map[string]string{"route": "/{code}", "policy": "fail_open"}, value: strconv.Itoa(perRoute)},
		},
		"redis_circuit_breaker_state": {
			{name: "redis_circuit_breaker_state", labels: map[string]string{"route": "/api/v1/shorten"}, value: "1"},
			{name: "redis_circuit_breaker_state", labels: map[string]string{"route": "/{code}"}, value: "0"},
		},
		"analytics_dropped_total": {
			{name: "analytics_dropped_total", labels: map[string]string{}, value: strconv.Itoa(totalHTTP)},
		},
		"analytics_events_written_total": {
			{name: "analytics_events_written_total", labels: map[string]string{}, value: strconv.Itoa(totalHTTP * 2)},
		},
		"analytics_queue_depth": {
			{name: "analytics_queue_depth", labels: map[string]string{}, value: "7"},
		},
	}
	for family, want := range wantByFamily {
		got, ok := families[family]
		if !ok {
			t.Errorf("family %q missing from final scrape", family)
			continue
		}
		if !reflect.DeepEqual(got.samples, want) {
			t.Errorf("%s samples:\n got: %+v\nwant: %+v", family, got.samples, want)
		}
	}
	if names := testPromFamilyNamesInOrder(out); !slices.IsSorted(names) {
		t.Errorf("families are not sorted after concurrent updates: %v", names)
	}
}
