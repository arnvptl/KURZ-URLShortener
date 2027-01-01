package app

import (
	"bytes"
	"context"
	"crypto/sha1"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"shortener/internal/analytics"
	"shortener/internal/base62"
	"shortener/internal/config"
	"shortener/internal/hashing"
	"shortener/internal/httpx"
	"shortener/internal/limiter"
	"shortener/internal/metrics"
	"shortener/internal/service"
	"shortener/internal/store"
)

// --- stub limiter runner ----------------------------------------------------

// stubRunner implements limiter.ScriptRunner in memory. It records the Redis
// keys of every evaluation so tests can assert on rate-limit subjects.
type stubRunner struct {
	mu        sync.Mutex
	allow     bool
	fail      bool
	resetUnix int64
	retryMS   int64
	keys      []string
	failCalls int // number of upcoming calls that fail; 0 with failAny=false means never
	failAny   bool
}

func newStubRunner() *stubRunner {
	return &stubRunner{allow: true, resetUnix: 1_800_000_000, retryMS: 1500}
}

func (r *stubRunner) set(allow, fail bool) {
	r.mu.Lock()
	r.allow, r.fail = allow, fail
	r.mu.Unlock()
}

func (r *stubRunner) ScriptLoad(_ context.Context, script string) (string, error) {
	sum := sha1.Sum([]byte(script))
	return hex.EncodeToString(sum[:]), nil
}

func (r *stubRunner) EvalSha(ctx context.Context, _ string, keys []string, _ ...any) (any, error) {
	return r.eval(keys)
}

func (r *stubRunner) Eval(ctx context.Context, _ string, keys []string, _ ...any) (any, error) {
	return r.eval(keys)
}

func (r *stubRunner) eval(keys []string) (any, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.keys = append(r.keys, keys...)
	if r.failAny {
		return nil, errors.New("i/o timeout talking to redis")
	}
	if r.fail {
		return nil, errors.New("i/o timeout talking to redis")
	}
	allowed, remaining := int64(1), int64(3)
	if !r.allow {
		allowed, remaining = 0, 0
	}
	return []any{allowed, remaining, r.resetUnix, r.retryMS}, nil
}

func (r *stubRunner) lastKeys() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.keys...)
}

// --- in-memory service dependencies ----------------------------------------

type memStore struct {
	mu       sync.Mutex
	urls     map[string]store.URL
	nextID   int64
	getCalls int
	getErr   error
}

func newMemStore() *memStore { return &memStore{urls: make(map[string]store.URL)} }

func (s *memStore) InsertURL(_ context.Context, u store.URL) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.urls[u.Code]; ok {
		return store.ErrCodeExists
	}
	s.urls[u.Code] = u
	return nil
}

func (s *memStore) GetURL(_ context.Context, code string) (*store.URL, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.getCalls++
	if s.getErr != nil {
		return nil, s.getErr
	}
	u, ok := s.urls[code]
	if !ok {
		return nil, store.ErrNotFound
	}
	return &u, nil
}

func (s *memStore) DisableURL(_ context.Context, code string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	u, ok := s.urls[code]
	if !ok {
		return false, nil
	}
	u.Disabled = true
	s.urls[code] = u
	return true, nil
}

func (s *memStore) NextRange(_ context.Context, size int64) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	start := s.nextID
	s.nextID += size
	return start, nil
}

func (s *memStore) gets() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.getCalls
}

type memCache struct {
	mu          sync.Mutex
	urls        map[string]string
	ttls        map[string]time.Duration
	neg         map[string]bool
	kvErr       error // all operations fail when set
	purgeErr    error // purge fails once when set
	purgeFailed bool
}

func newMemCache() *memCache {
	return &memCache{urls: map[string]string{}, ttls: map[string]time.Duration{}, neg: map[string]bool{}}
}

func (c *memCache) GetURL(_ context.Context, code string) (string, bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.kvErr != nil {
		return "", false, c.kvErr
	}
	v, ok := c.urls[code]
	return v, ok, nil
}

func (c *memCache) SetURL(_ context.Context, code, longURL string, ttl time.Duration) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.kvErr != nil {
		return c.kvErr
	}
	c.urls[code] = longURL
	c.ttls[code] = ttl
	return nil
}

func (c *memCache) GetNegative(_ context.Context, code string) (bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.kvErr != nil {
		return false, c.kvErr
	}
	return c.neg[code], nil
}

func (c *memCache) SetNegative(_ context.Context, code string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.kvErr != nil {
		return c.kvErr
	}
	c.neg[code] = true
	return nil
}

func (c *memCache) DeleteNegative(_ context.Context, code string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.kvErr != nil {
		return c.kvErr
	}
	delete(c.neg, code)
	return nil
}

func (c *memCache) Purge(_ context.Context, code string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.kvErr != nil {
		return c.kvErr
	}
	if c.purgeErr != nil && !c.purgeFailed {
		c.purgeFailed = true
		return c.purgeErr
	}
	delete(c.urls, code)
	delete(c.ttls, code)
	delete(c.neg, code)
	return nil
}

type memQueue struct {
	mu     sync.Mutex
	events []analytics.Event
}

func (q *memQueue) Enqueue(ev analytics.Event) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.events = append(q.events, ev)
	return true
}

func (q *memQueue) snapshot() []analytics.Event {
	q.mu.Lock()
	defer q.mu.Unlock()
	return append([]analytics.Event(nil), q.events...)
}

// --- harness ---------------------------------------------------------------

type testEnv struct {
	t       *testing.T
	app     *App
	handler http.Handler
	runner  *stubRunner
	stores  map[string]*memStore
	cache   *memCache
	queue   *memQueue
	metrics *metrics.Metrics
	ring    *hashing.Ring
	gen     *base62.Generator
	logBuf  *bytes.Buffer
}

func newTestEnv(t *testing.T, mutate func(cfg *config.Config)) *testEnv {
	t.Helper()
	order := config.ShardOrder()
	ring, err := hashing.NewRing(order, ringVirtualNodes)
	if err != nil {
		t.Fatalf("NewRing: %v", err)
	}
	gen, err := base62.NewGenerator([]byte("0123456789abcdef-permutation-key"))
	if err != nil {
		t.Fatalf("NewGenerator: %v", err)
	}
	stores := make(map[string]*memStore, len(order))
	svcStores := make(map[string]service.Store, len(order))
	for _, id := range order {
		s := newMemStore()
		stores[id] = s
		svcStores[id] = s
	}
	c := newMemCache()
	q := &memQueue{}
	svc, err := service.New(service.Config{
		Ring:      ring,
		Shards:    svcStores,
		Cache:     c,
		Queue:     q,
		Generator: gen,
	})
	if err != nil {
		t.Fatalf("service.New: %v", err)
	}

	cfg := config.Config{
		PublicBaseURL:     "https://sho.rt",
		TrustProxyHeaders: false,
		IPHashSalt:        "test-salt",
		Redirect: limiter.RouteConfig{
			Route: "redirect", Algorithm: limiter.AlgorithmTokenBucket, FailurePolicy: limiter.FailOpen,
			Burst: 100, RefillRate: 50,
		},
		Shorten: limiter.RouteConfig{
			Route: "shorten", Algorithm: limiter.AlgorithmSlidingWindowCounter, FailurePolicy: limiter.FailClosed,
			Limit: 10, Window: time.Minute,
		},
		Delete: limiter.RouteConfig{
			Route: "delete", Algorithm: limiter.AlgorithmSlidingWindowCounter, FailurePolicy: limiter.FailClosed,
			Limit: 10, Window: time.Minute,
		},
	}
	if mutate != nil {
		mutate(&cfg)
	}

	m := metrics.New()
	logBuf := &bytes.Buffer{}
	log := slog.New(slog.NewJSONHandler(logBuf, nil))
	runner := newStubRunner()
	lim, err := limiter.New(runner,
		limiter.WithLogger(log),
		limiter.WithSubjectFunc(func(r *http.Request) string { return clientIP(r, cfg.TrustProxyHeaders) }),
		limiter.WithObserver(limiter.Observer{
			OnRateLimited: func(rc limiter.RouteConfig) { m.IncRateLimitExceeded(rc.Route, string(rc.Algorithm)) },
			OnDegraded:    func(rc limiter.RouteConfig) { m.IncLimiterDegraded(rc.Route, string(rc.FailurePolicy)) },
		}),
	)
	if err != nil {
		t.Fatalf("limiter.New: %v", err)
	}
	a := &App{
		cfg:     cfg,
		log:     log,
		metrics: m,
		limiter: lim,
		service: svc,
	}
	if err := a.buildRoutes(); err != nil {
		t.Fatalf("buildRoutes: %v", err)
	}
	return &testEnv{
		t: t, app: a, handler: a.Handler(), runner: runner, stores: stores,
		cache: c, queue: q, metrics: m, ring: ring, gen: gen, logBuf: logBuf,
	}
}

func (e *testEnv) do(method, target, body string, headers map[string]string) *httptest.ResponseRecorder {
	e.t.Helper()
	var rdr io.Reader
	if body != "" {
		rdr = strings.NewReader(body)
	}
	req := httptest.NewRequest(method, target, rdr)
	req.RemoteAddr = "198.51.100.23:43210"
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	rec := httptest.NewRecorder()
	e.handler.ServeHTTP(rec, req)
	return rec
}

func jsonHeaders() map[string]string {
	return map[string]string{"Content-Type": "application/json"}
}

func (e *testEnv) shorten(body string) *httptest.ResponseRecorder {
	return e.do(http.MethodPost, "/api/v1/shorten", body, jsonHeaders())
}

func decodeError(t *testing.T, rec *httptest.ResponseRecorder) httpx.ErrorBody {
	t.Helper()
	var body httpx.ErrorBody
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("response body is not a JSON error: %q (%v)", rec.Body.String(), err)
	}
	return body
}

func (e *testEnv) metricsText() string {
	e.t.Helper()
	rec := e.do(http.MethodGet, "/metrics", "", nil)
	if rec.Code != http.StatusOK {
		e.t.Fatalf("GET /metrics = %d", rec.Code)
	}
	return rec.Body.String()
}

// assertMetricContains fails unless every fragment is present in the scrape.
func assertMetricContains(t *testing.T, text string, fragments ...string) {
	t.Helper()
	for _, f := range fragments {
		if !strings.Contains(text, f) {
			t.Errorf("metrics exposition is missing %q", f)
		}
	}
}

// --- POST /api/v1/shorten ---------------------------------------------------

func TestShortenEndpointReturns201AndWarmsCache(t *testing.T) {
	e := newTestEnv(t, nil)
	rec := e.shorten(`{"url":"https://example.com/landing?x=1"}`)
	if rec.Code != http.StatusCreated {
		t.Fatalf("status = %d; want 201 (%s)", rec.Code, rec.Body.String())
	}
	if ct := rec.Header().Get("Content-Type"); ct != "application/json; charset=utf-8" {
		t.Errorf("Content-Type = %q", ct)
	}
	if cc := rec.Header().Get("Cache-Control"); cc != "no-store" {
		t.Errorf("Cache-Control = %q; want no-store", cc)
	}
	var resp shortenResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode response: %v (%s)", err, rec.Body.String())
	}
	if len(resp.Code) != base62.Length {
		t.Errorf("code = %q; want %d chars", resp.Code, base62.Length)
	}
	if resp.ShortURL != "https://sho.rt/"+resp.Code {
		t.Errorf("short_url = %q", resp.ShortURL)
	}
	if resp.LongURL != "https://example.com/landing?x=1" {
		t.Errorf("long_url = %q", resp.LongURL)
	}
	if resp.ExpiresAt != nil {
		t.Errorf("expires_at = %v; want omitted without TTL", resp.ExpiresAt)
	}
	if loc := rec.Header().Get("Location"); loc != resp.ShortURL {
		t.Errorf("Location = %q; want %q", loc, resp.ShortURL)
	}
	// Stored on the ring shard that owns the code and cached with the 7-day TTL.
	shard := e.stores[e.ring.ShardFor(resp.Code)]
	shard.mu.Lock()
	row, ok := shard.urls[resp.Code]
	shard.mu.Unlock()
	if !ok || row.LongURL != resp.LongURL || row.Disabled {
		t.Fatalf("stored row = %+v (ok=%v)", row, ok)
	}
	e.cache.mu.Lock()
	cached, ttl := e.cache.urls[resp.Code], e.cache.ttls[resp.Code]
	e.cache.mu.Unlock()
	if cached != resp.LongURL || ttl != service.DefaultCacheTTL {
		t.Errorf("cache = %q ttl=%v; want url with 7-day TTL", cached, ttl)
	}
}

func TestShortenEndpointAliasAndTTL(t *testing.T) {
	e := newTestEnv(t, nil)
	rec := e.shorten(`{"url":"https://example.com/promo","alias":"promo-2027","ttl_seconds":120}`)
	if rec.Code != http.StatusCreated {
		t.Fatalf("status = %d; want 201 (%s)", rec.Code, rec.Body.String())
	}
	var resp shortenResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	if resp.Code != "promo-2027" || resp.ShortURL != "https://sho.rt/promo-2027" {
		t.Errorf("resp = %+v", resp)
	}
	if resp.ExpiresAt == nil {
		t.Fatal("expires_at missing for ttl_seconds=120")
	}
	e.cache.mu.Lock()
	ttl := e.cache.ttls["promo-2027"]
	e.cache.mu.Unlock()
	if ttl <= 0 || ttl > 120*time.Second {
		t.Errorf("cache TTL = %v; want capped at 120s", ttl)
	}
	// Duplicate alias -> 409 alias_taken.
	rec = e.shorten(`{"url":"https://example.com/other","alias":"promo-2027"}`)
	if rec.Code != http.StatusConflict {
		t.Fatalf("duplicate alias status = %d; want 409", rec.Code)
	}
	if eb := decodeError(t, rec); eb.Error.Code != "alias_taken" {
		t.Errorf("error code = %q; want alias_taken", eb.Error.Code)
	}
}

func TestShortenEndpointRequestErrors(t *testing.T) {
	cases := []struct {
		name       string
		headers    map[string]string
		body       string
		wantStatus int
		wantCode   string
	}{
		{"missing content type", nil, `{"url":"https://example.com"}`, http.StatusUnsupportedMediaType, "unsupported_media_type"},
		{"wrong content type", map[string]string{"Content-Type": "text/plain"}, `{"url":"https://example.com"}`, http.StatusUnsupportedMediaType, "unsupported_media_type"},
		{"malformed json", jsonHeaders(), `{"url":`, http.StatusBadRequest, "invalid_json"},
		{"json array", jsonHeaders(), `[1,2,3]`, http.StatusBadRequest, "invalid_json"},
		{"wrong url type", jsonHeaders(), `{"url":42}`, http.StatusBadRequest, "invalid_json"},
		{"trailing json", jsonHeaders(), `{"url":"https://example.com"} {"url":"https://example.org"}`, http.StatusBadRequest, "invalid_json"},
		{"ftp scheme", jsonHeaders(), `{"url":"ftp://example.com/file"}`, http.StatusBadRequest, "invalid_request"},
		{"no host", jsonHeaders(), `{"url":"https:///path"}`, http.StatusBadRequest, "invalid_request"},
		{"empty url", jsonHeaders(), `{"url":""}`, http.StatusBadRequest, "invalid_request"},
		{"bad alias", jsonHeaders(), `{"url":"https://example.com","alias":"a b"}`, http.StatusBadRequest, "invalid_request"},
		{"zero ttl", jsonHeaders(), `{"url":"https://example.com","ttl_seconds":0}`, http.StatusBadRequest, "invalid_request"},
		{"negative ttl", jsonHeaders(), `{"url":"https://example.com","ttl_seconds":-1}`, http.StatusBadRequest, "invalid_request"},
		{"huge ttl", jsonHeaders(), `{"url":"https://example.com","ttl_seconds":999999999}`, http.StatusBadRequest, "invalid_request"},
		{"oversized body", jsonHeaders(), `{"url":"https://example.com/` + strings.Repeat("a", maxShortenBodyBytes+100) + `"}`, http.StatusRequestEntityTooLarge, "request_too_large"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			e := newTestEnv(t, nil)
			rec := e.do(http.MethodPost, "/api/v1/shorten", tc.body, tc.headers)
			if rec.Code != tc.wantStatus {
				t.Fatalf("status = %d; want %d (%s)", rec.Code, tc.wantStatus, rec.Body.String())
			}
			if ct := rec.Header().Get("Content-Type"); !strings.HasPrefix(ct, "application/json") {
				t.Errorf("Content-Type = %q; want JSON error envelope", ct)
			}
			eb := decodeError(t, rec)
			if eb.Error.Code != tc.wantCode {
				t.Errorf("error code = %q; want %q (%s)", eb.Error.Code, tc.wantCode, rec.Body.String())
			}
			if eb.Error.Message == "" {
				t.Error("error message is empty")
			}
			// Validation failures must not create rows or touch Redis.
			for id, s := range e.stores {
				s.mu.Lock()
				n := len(s.urls)
				s.mu.Unlock()
				if n != 0 {
					t.Errorf("shard %s has %d rows after rejected request", id, n)
				}
			}
			if len(e.runner.lastKeys()) != 1 {
				t.Errorf("limiter called %d times; want exactly 1 (limiter runs before parsing)", len(e.runner.lastKeys()))
			}
		})
	}
}

// --- GET /{code} ------------------------------------------------------------

func TestRedirectCacheMissThenHit(t *testing.T) {
	e := newTestEnv(t, nil)
	create := e.shorten(`{"url":"https://example.com/destination"}`)
	if create.Code != http.StatusCreated {
		t.Fatalf("shorten failed: %d %s", create.Code, create.Body.String())
	}
	var created shortenResponse
	if err := json.Unmarshal(create.Body.Bytes(), &created); err != nil {
		t.Fatal(err)
	}
	// Simulate a cold cache so the first redirect goes to Postgres.
	e.cache.mu.Lock()
	delete(e.cache.urls, created.Code)
	e.cache.mu.Unlock()
	shard := e.stores[e.ring.ShardFor(created.Code)]

	rec := e.do(http.MethodGet, "/"+created.Code, "", map[string]string{
		"X-Real-IP":  "203.0.113.9",
		"Referer":    "https://news.example/story",
		"User-Agent": "test-agent/1.0",
	})
	if rec.Code != http.StatusFound {
		t.Fatalf("status = %d; want 302 (%s)", rec.Code, rec.Body.String())
	}
	if loc := rec.Header().Get("Location"); loc != "https://example.com/destination" {
		t.Errorf("Location = %q", loc)
	}
	if rec.Body.Len() != 0 {
		t.Errorf("302 body = %q; want empty", rec.Body.String())
	}
	if cc := rec.Header().Get("Cache-Control"); cc != "no-store" {
		t.Errorf("Cache-Control = %q; want no-store", cc)
	}
	if shard.gets() != 1 {
		t.Errorf("DB lookups = %d; want 1", shard.gets())
	}
	// Click was enqueued with hashed IP (not the raw address) and metadata.
	events := e.queue.snapshot()
	if len(events) != 1 {
		t.Fatalf("queued click events = %d; want 1", len(events))
	}
	ev := events[0]
	if ev.Code != created.Code || ev.Referrer != "https://news.example/story" || ev.UserAgent != "test-agent/1.0" {
		t.Errorf("click event = %+v", ev)
	}
	if ev.IPHash != service.HashIP("test-salt", "198.51.100.23") {
		t.Errorf("IPHash = %q; want hash of RemoteAddr (X-Real-IP must be ignored when TRUST_PROXY_HEADERS=false)", ev.IPHash)
	}
	if strings.Contains(ev.IPHash, "198.51.100.23") || ev.IPHash == "" {
		t.Errorf("IPHash = %q; raw IP leaked or empty", ev.IPHash)
	}

	// Second redirect is served from the cache; the DB is not touched.
	rec = e.do(http.MethodGet, "/"+created.Code, "", nil)
	if rec.Code != http.StatusFound || rec.Header().Get("Location") != "https://example.com/destination" {
		t.Fatalf("second redirect = %d %q", rec.Code, rec.Header().Get("Location"))
	}
	if shard.gets() != 1 {
		t.Errorf("DB lookups after cache hit = %d; want still 1", shard.gets())
	}
	if len(e.queue.snapshot()) != 2 {
		t.Errorf("queued click events = %d; want 2", len(e.queue.snapshot()))
	}

	text := e.metricsText()
	assertMetricContains(t, text,
		`cache_misses_total{route="redirect"} 1`,
		`cache_hits_total{route="redirect"} 1`,
		`http_requests_total{method="GET",route="redirect",status="302"} 2`,
		`http_request_duration_seconds_count{method="GET",route="redirect"} 2`,
	)
	// The scrape just performed is recorded too: it is visible on the next one
	// (a scrape never includes itself, since observation happens after the
	// response has been written).
	assertMetricContains(t, e.metricsText(),
		`http_requests_total{method="GET",route="metrics",status="200"} 1`,
	)
}

func TestRedirectTrustedProxyHeaderIsSubjectAndHashedIP(t *testing.T) {
	e := newTestEnv(t, func(cfg *config.Config) { cfg.TrustProxyHeaders = true })
	code := "trustp1"
	e.stores[e.ring.ShardFor(code)].urls[code] = store.URL{Code: code, LongURL: "https://example.com/x"}
	e.cache.urls[code] = "https://example.com/x"

	rec := e.do(http.MethodGet, "/"+code, "", map[string]string{"X-Real-IP": "203.0.113.9"})
	if rec.Code != http.StatusFound {
		t.Fatalf("status = %d; want 302", rec.Code)
	}
	keys := e.runner.lastKeys()
	if len(keys) != 1 || !strings.Contains(keys[0], "203.0.113.9") {
		t.Fatalf("limiter keys = %v; want subject from trusted X-Real-IP", keys)
	}
	if strings.Contains(keys[0], "198.51.100.23") {
		t.Errorf("limiter key used the proxy address instead of X-Real-IP: %v", keys)
	}
	events := e.queue.snapshot()
	if len(events) != 1 || events[0].IPHash != service.HashIP("test-salt", "203.0.113.9") {
		t.Errorf("click IP hash = %+v; want hash of trusted X-Real-IP", events)
	}
	// A spoofed, non-IP header is ignored and falls back to the proxy address.
	rec = e.do(http.MethodGet, "/"+code, "", map[string]string{"X-Real-IP": "not-an-ip"})
	if rec.Code != http.StatusFound {
		t.Fatalf("status with junk X-Real-IP = %d; want 302", rec.Code)
	}
	keys = e.runner.lastKeys()
	if len(keys) != 2 || !strings.Contains(keys[1], "198.51.100.23") {
		t.Fatalf("limiter keys with junk X-Real-IP = %v; want fallback to RemoteAddr", keys)
	}
}

func TestRedirectNotFoundIsNegativeCached(t *testing.T) {
	e := newTestEnv(t, nil)
	code := "nosuch1"
	rec := e.do(http.MethodGet, "/"+code, "", nil)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("status = %d; want 404", rec.Code)
	}
	if cc := rec.Header().Get("Cache-Control"); cc != "no-store" {
		t.Errorf("Cache-Control = %q; want no-store", cc)
	}
	if ct := rec.Header().Get("Content-Type"); !strings.HasPrefix(ct, "application/json") {
		t.Errorf("Content-Type = %q; want JSON", ct)
	}
	if eb := decodeError(t, rec); eb.Error.Code != "not_found" {
		t.Errorf("error code = %q; want not_found", eb.Error.Code)
	}
	shard := e.stores[e.ring.ShardFor(code)]
	if shard.gets() != 1 {
		t.Fatalf("DB lookups = %d; want 1", shard.gets())
	}
	e.cache.mu.Lock()
	neg := e.cache.neg[code]
	e.cache.mu.Unlock()
	if !neg {
		t.Fatal("404 was not negative-cached")
	}
	// Second request is answered from the negative cache without a DB lookup.
	rec = e.do(http.MethodGet, "/"+code, "", nil)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("second status = %d; want 404", rec.Code)
	}
	if shard.gets() != 1 {
		t.Errorf("DB lookups after negative cache = %d; want still 1", shard.gets())
	}
	if len(e.queue.snapshot()) != 0 {
		t.Error("click enqueued for a 404")
	}
}

func TestRedirectDatabaseErrorReturns503WithoutLeakingDetail(t *testing.T) {
	e := newTestEnv(t, nil)
	code := "dberror"
	e.stores[e.ring.ShardFor(code)].getErr = errors.New("dial tcp 10.1.2.3:5432: connection refused")
	rec := e.do(http.MethodGet, "/"+code, "", nil)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d; want 503", rec.Code)
	}
	eb := decodeError(t, rec)
	if eb.Error.Code != "service_unavailable" {
		t.Errorf("error code = %q", eb.Error.Code)
	}
	if body := rec.Body.String(); strings.Contains(body, "10.1.2.3") || strings.Contains(body, "dial tcp") {
		t.Errorf("response leaked internal error: %s", body)
	}
	e.cache.mu.Lock()
	neg := e.cache.neg[code]
	e.cache.mu.Unlock()
	if neg {
		t.Fatal("DB error was negative-cached; an outage would turn into 404s")
	}
}

func TestRedirectFallsBackToDatabaseWhenRedisFails(t *testing.T) {
	e := newTestEnv(t, nil)
	code := "redisfail"
	e.stores[e.ring.ShardFor(code)].urls[code] = store.URL{Code: code, LongURL: "https://example.com/from-db"}
	e.cache.kvErr = errors.New("dial tcp: i/o timeout")
	rec := e.do(http.MethodGet, "/"+code, "", nil)
	if rec.Code != http.StatusFound || rec.Header().Get("Location") != "https://example.com/from-db" {
		t.Fatalf("redirect = %d %q; want 302 from Postgres", rec.Code, rec.Header().Get("Location"))
	}
}

func TestRedirectLimiterDegradedFailOpenStillServes(t *testing.T) {
	e := newTestEnv(t, nil)
	code := "failopen1"
	e.stores[e.ring.ShardFor(code)].urls[code] = store.URL{Code: code, LongURL: "https://example.com/up"}
	e.runner.set(true, true) // Redis unreachable
	rec := e.do(http.MethodGet, "/"+code, "", nil)
	if rec.Code != http.StatusFound || rec.Header().Get("Location") != "https://example.com/up" {
		t.Fatalf("fail_open redirect = %d %q; want 302", rec.Code, rec.Header().Get("Location"))
	}
	// Degraded decisions still carry the standard rate-limit headers.
	if got := rec.Header().Get("X-RateLimit-Limit"); got != "100" {
		t.Errorf("X-RateLimit-Limit = %q on degraded allow; want 100", got)
	}
	if rec.Header().Get("X-RateLimit-Reset") == "" {
		t.Error("missing X-RateLimit-Reset on degraded allow")
	}
	if got := rec.Header().Get("Retry-After"); got != "" {
		t.Errorf("Retry-After = %q on allowed request; want empty", got)
	}
	assertMetricContains(t, e.metricsText(),
		`limiter_degraded_total{route="redirect",policy="fail_open"} 1`,
		`redis_circuit_breaker_state{route="redirect"} 0`,
	)
}

func TestShortenLimiterDegradedFailClosedReturns503(t *testing.T) {
	e := newTestEnv(t, nil)
	e.runner.set(true, true)
	rec := e.shorten(`{"url":"https://example.com/x"}`)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d; want 503 (%s)", rec.Code, rec.Body.String())
	}
	eb := decodeError(t, rec)
	if eb.Error.Code != "rate_limiter_unavailable" {
		t.Errorf("error code = %q; want rate_limiter_unavailable", eb.Error.Code)
	}
	if ra := rec.Header().Get("Retry-After"); ra == "" || ra == "0" {
		t.Errorf("Retry-After = %q; want positive seconds", ra)
	}
	for _, h := range []string{"X-RateLimit-Limit", "X-RateLimit-Remaining", "X-RateLimit-Reset"} {
		if rec.Header().Get(h) == "" {
			t.Errorf("missing %s header on 503", h)
		}
	}
	for id, s := range e.stores {
		s.mu.Lock()
		n := len(s.urls)
		s.mu.Unlock()
		if n != 0 {
			t.Errorf("shard %s stored a row while limiter was fail_closed: %d", id, n)
		}
	}
	assertMetricContains(t, e.metricsText(),
		`limiter_degraded_total{route="shorten",policy="fail_closed"} 1`,
	)
}

func TestRateLimitedRequestsReturn429WithHeaders(t *testing.T) {
	t.Run("redirect token bucket", func(t *testing.T) {
		e := newTestEnv(t, nil)
		e.runner.set(false, false)
		rec := e.do(http.MethodGet, "/abc1234", "", nil)
		if rec.Code != http.StatusTooManyRequests {
			t.Fatalf("status = %d; want 429 (%s)", rec.Code, rec.Body.String())
		}
		eb := decodeError(t, rec)
		if eb.Error.Code != "rate_limited" {
			t.Errorf("error code = %q; want rate_limited", eb.Error.Code)
		}
		if got := rec.Header().Get("Retry-After"); got != "2" {
			t.Errorf("Retry-After = %q; want 2 (ceil of 1500ms)", got)
		}
		if got := rec.Header().Get("X-RateLimit-Limit"); got != "100" {
			t.Errorf("X-RateLimit-Limit = %q; want 100 (redirect burst)", got)
		}
		if got := rec.Header().Get("X-RateLimit-Remaining"); got != "0" {
			t.Errorf("X-RateLimit-Remaining = %q; want 0", got)
		}
		if got := rec.Header().Get("X-RateLimit-Reset"); got != "1800000000" {
			t.Errorf("X-RateLimit-Reset = %q; want 1800000000", got)
		}
		// The handler never ran: no DB lookup and no click event.
		for _, s := range e.stores {
			if s.gets() != 0 {
				t.Errorf("DB was queried for a rate-limited request")
			}
		}
		if len(e.queue.snapshot()) != 0 {
			t.Error("click event enqueued for a rate-limited request")
		}
		assertMetricContains(t, e.metricsText(),
			`rate_limit_exceeded_total{route="redirect",algorithm="token_bucket"} 1`,
			`http_requests_total{method="GET",route="redirect",status="429"} 1`,
		)
		// The subject key carries the route name and uses the token bucket key.
		keys := e.runner.lastKeys()
		if len(keys) != 1 || !strings.HasPrefix(keys[0], "rl:{redirect:") || !strings.HasSuffix(keys[0], "}:tb") {
			t.Errorf("limiter keys = %v; want token bucket key for redirect", keys)
		}
	})

	t.Run("shorten sliding window", func(t *testing.T) {
		e := newTestEnv(t, nil)
		e.runner.set(false, false)
		rec := e.shorten(`{"url":"https://example.com/x"}`)
		if rec.Code != http.StatusTooManyRequests {
			t.Fatalf("status = %d; want 429", rec.Code)
		}
		if got := rec.Header().Get("X-RateLimit-Limit"); got != "10" {
			t.Errorf("X-RateLimit-Limit = %q; want 10 (shorten limit)", got)
		}
		if got := rec.Header().Get("X-RateLimit-Reset"); got == "" {
			t.Error("missing X-RateLimit-Reset")
		}
		assertMetricContains(t, e.metricsText(),
			`rate_limit_exceeded_total{route="shorten",algorithm="sliding_window_counter"} 1`,
		)
		keys := e.runner.lastKeys()
		if len(keys) != 1 || !strings.HasPrefix(keys[0], "rl:{shorten:") || !strings.HasSuffix(keys[0], "}:sw") {
			t.Errorf("limiter keys = %v; want sliding window key for shorten", keys)
		}
		for id, s := range e.stores {
			s.mu.Lock()
			n := len(s.urls)
			s.mu.Unlock()
			if n != 0 {
				t.Errorf("shard %s stored a row for a rate-limited shorten request", id)
			}
		}
	})
}

func TestCircuitBreakerOpensAfterRepeatedRedisFailures(t *testing.T) {
	e := newTestEnv(t, nil)
	e.runner.set(true, true)
	for i := 0; i < 6; i++ {
		rec := e.shorten(`{"url":"https://example.com/x"}`)
		if rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("request %d: status = %d; want 503", i, rec.Code)
		}
	}
	// Default breaker threshold is 5, so the breaker is now open; fail_closed
	// keeps returning 503 and the gauge reports state 1 (open).
	text := e.metricsText()
	assertMetricContains(t, text,
		`redis_circuit_breaker_state{route="redirect"} 1`,
		`redis_circuit_breaker_state{route="shorten"} 1`,
		`redis_circuit_breaker_state{route="delete"} 1`,
	)
	// While open the redirect route (fail_open) still serves without Redis.
	code := "openbrk1"
	e.stores[e.ring.ShardFor(code)].urls[code] = store.URL{Code: code, LongURL: "https://example.com/x"}
	rec := e.do(http.MethodGet, "/"+code, "", nil)
	if rec.Code != http.StatusFound {
		t.Fatalf("fail_open redirect while breaker open = %d; want 302", rec.Code)
	}
}

// --- DELETE /api/v1/urls/{code} --------------------------------------------

func TestDeleteEndpointDisablesAndPurgesCache(t *testing.T) {
	e := newTestEnv(t, nil)
	create := e.shorten(`{"url":"https://example.com/to-delete"}`)
	if create.Code != http.StatusCreated {
		t.Fatalf("shorten failed: %d", create.Code)
	}
	var created shortenResponse
	if err := json.Unmarshal(create.Body.Bytes(), &created); err != nil {
		t.Fatal(err)
	}
	// Warm redirect works before delete.
	if rec := e.do(http.MethodGet, "/"+created.Code, "", nil); rec.Code != http.StatusFound {
		t.Fatalf("redirect before delete = %d; want 302", rec.Code)
	}

	rec := e.do(http.MethodDelete, "/api/v1/urls/"+created.Code, "", nil)
	if rec.Code != http.StatusNoContent {
		t.Fatalf("DELETE status = %d; want 204 (%s)", rec.Code, rec.Body.String())
	}
	if rec.Body.Len() != 0 {
		t.Errorf("204 body = %q; want empty", rec.Body.String())
	}
	e.cache.mu.Lock()
	_, stillCached := e.cache.urls[created.Code]
	e.cache.mu.Unlock()
	if stillCached {
		t.Fatal("DELETE did not purge the Redis cache entry")
	}
	shard := e.stores[e.ring.ShardFor(created.Code)]
	shard.mu.Lock()
	disabled := shard.urls[created.Code].Disabled
	shard.mu.Unlock()
	if !disabled {
		t.Fatal("DELETE did not mark the row disabled in Postgres")
	}

	// The link is gone immediately, and DELETE is idempotent.
	if rec := e.do(http.MethodGet, "/"+created.Code, "", nil); rec.Code != http.StatusNotFound {
		t.Fatalf("redirect after delete = %d; want 404", rec.Code)
	}
	if rec := e.do(http.MethodDelete, "/api/v1/urls/"+created.Code, "", nil); rec.Code != http.StatusNoContent {
		t.Fatalf("second DELETE status = %d; want 204 (idempotent)", rec.Code)
	}
	assertMetricContains(t, e.metricsText(),
		`http_requests_total{method="DELETE",route="delete",status="204"} 2`,
		`http_requests_total{method="GET",route="redirect",status="404"} 1`,
	)
}

func TestDeleteEndpointErrors(t *testing.T) {
	t.Run("unknown code is 404", func(t *testing.T) {
		e := newTestEnv(t, nil)
		rec := e.do(http.MethodDelete, "/api/v1/urls/nosuch1", "", nil)
		if rec.Code != http.StatusNotFound {
			t.Fatalf("status = %d; want 404", rec.Code)
		}
		if eb := decodeError(t, rec); eb.Error.Code != "not_found" {
			t.Errorf("error code = %q", eb.Error.Code)
		}
	})
	t.Run("invalid code syntax is 404", func(t *testing.T) {
		e := newTestEnv(t, nil)
		rec := e.do(http.MethodDelete, "/api/v1/urls/has%20space", "", nil)
		if rec.Code != http.StatusNotFound {
			t.Fatalf("status = %d; want 404", rec.Code)
		}
	})
	t.Run("purge failure returns 503 and retry succeeds", func(t *testing.T) {
		e := newTestEnv(t, nil)
		code := "purgefail"
		e.cache.urls[code] = "https://example.com/x"
		e.cache.purgeErr = errors.New("redis: connection refused")
		e.stores[e.ring.ShardFor(code)].urls[code] = store.URL{Code: code, LongURL: "https://example.com/x"}

		rec := e.do(http.MethodDelete, "/api/v1/urls/"+code, "", nil)
		if rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("status = %d; want 503 (%s)", rec.Code, rec.Body.String())
		}
		eb := decodeError(t, rec)
		if eb.Error.Code != "cache_purge_failed" {
			t.Errorf("error code = %q; want cache_purge_failed", eb.Error.Code)
		}
		if strings.Contains(rec.Body.String(), "redis") {
			t.Errorf("503 body leaked internal detail: %s", rec.Body.String())
		}
		// Row is already disabled even though the purge failed.
		e.stores[e.ring.ShardFor(code)].mu.Lock()
		disabled := e.stores[e.ring.ShardFor(code)].urls[code].Disabled
		e.stores[e.ring.ShardFor(code)].mu.Unlock()
		if !disabled {
			t.Fatal("row not disabled before purge")
		}
		// Retrying the idempotent DELETE purges the cache and succeeds.
		rec = e.do(http.MethodDelete, "/api/v1/urls/"+code, "", nil)
		if rec.Code != http.StatusNoContent {
			t.Fatalf("retry status = %d; want 204 (%s)", rec.Code, rec.Body.String())
		}
		e.cache.mu.Lock()
		_, cached := e.cache.urls[code]
		e.cache.mu.Unlock()
		if cached {
			t.Fatal("cache entry still present after successful retry")
		}
	})
	t.Run("limiter fail_closed returns 503", func(t *testing.T) {
		e := newTestEnv(t, nil)
		e.runner.set(true, true)
		rec := e.do(http.MethodDelete, "/api/v1/urls/some123", "", nil)
		if rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("status = %d; want 503", rec.Code)
		}
		if eb := decodeError(t, rec); eb.Error.Code != "rate_limiter_unavailable" {
			t.Errorf("error code = %q; want rate_limiter_unavailable", eb.Error.Code)
		}
	})
}

// --- health, readiness, metrics, unknown routes ----------------------------

func TestHealthAndReadyEndpoints(t *testing.T) {
	e := newTestEnv(t, nil)
	rec := e.do(http.MethodGet, "/healthz", "", nil)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"status":"ok"`) {
		t.Fatalf("healthz = %d %s", rec.Code, rec.Body.String())
	}
	// healthz must not depend on Redis or Postgres.
	if len(e.runner.lastKeys()) != 0 {
		t.Error("healthz consulted the rate limiter")
	}

	// readyz with no checks registered is trivially ready.
	if rec := e.do(http.MethodGet, "/readyz", "", nil); rec.Code != http.StatusOK {
		t.Fatalf("readyz (no checks) = %d", rec.Code)
	}

	var redisOK, shard1OK = true, true
	e.app.readyChecks = []readyCheck{
		{name: "redis", check: func(context.Context) error {
			if redisOK {
				return nil
			}
			return errors.New("dial tcp 10.9.9.9:6379: connection refused")
		}},
		{name: "shard-0", check: func(context.Context) error { return nil }},
		{name: "shard-1", check: func(context.Context) error {
			if shard1OK {
				return nil
			}
			return errors.New("password authentication failed for user \"shortener\"")
		}},
	}
	rec = e.do(http.MethodGet, "/readyz", "", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("readyz all ok = %d (%s)", rec.Code, rec.Body.String())
	}
	body := rec.Body.String()
	if !strings.Contains(body, `"name":"redis"`) || !strings.Contains(body, `"name":"shard-1"`) || !strings.Contains(body, `"ok":true`) {
		t.Errorf("readyz body = %s", body)
	}

	redisOK = false
	rec = e.do(http.MethodGet, "/readyz", "", nil)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("readyz with failing redis = %d; want 503", rec.Code)
	}
	body = rec.Body.String()
	if !strings.Contains(body, `"status":"unavailable"`) {
		t.Errorf("readyz body = %s", body)
	}
	if strings.Contains(body, "10.9.9.9") || strings.Contains(body, "connection refused") {
		t.Errorf("readyz leaked dependency error detail: %s", body)
	}
	// healthz stays 200 while a dependency is down (liveness != readiness).
	if rec := e.do(http.MethodGet, "/healthz", "", nil); rec.Code != http.StatusOK {
		t.Errorf("healthz while redis down = %d; want 200", rec.Code)
	}
	// Metrics endpoint also stays available while dependencies are down.
	if rec := e.do(http.MethodGet, "/metrics", "", nil); rec.Code != http.StatusOK {
		t.Errorf("metrics while redis down = %d; want 200", rec.Code)
	}
	// shard-1 failing alone also flips readiness.
	redisOK, shard1OK = true, false
	if rec := e.do(http.MethodGet, "/readyz", "", nil); rec.Code != http.StatusServiceUnavailable {
		t.Errorf("readyz with failing shard-1 = %d; want 503", rec.Code)
	}
}

func TestMetricsEndpointExposesRequiredFamilies(t *testing.T) {
	e := newTestEnv(t, nil)
	// Generate a little traffic: one shorten, one redirect (miss + hit), one 404.
	create := e.shorten(`{"url":"https://example.com/metrics"}`)
	var created shortenResponse
	if err := json.Unmarshal(create.Body.Bytes(), &created); err != nil {
		t.Fatal(err)
	}
	e.do(http.MethodGet, "/"+created.Code, "", nil)
	e.do(http.MethodGet, "/"+created.Code, "", nil)
	e.do(http.MethodGet, "/missing", "", nil)
	// One rate-limited redirect and one fail_closed shorten while Redis is down.
	e.runner.set(false, false)
	e.do(http.MethodGet, "/"+created.Code, "", nil)
	e.runner.set(true, true)
	e.shorten(`{"url":"https://example.com/degraded"}`)
	// Analytics series are owned by the queue in production; seed them here so
	// the exposition of every family is exercised in one scrape.
	e.metrics.IncAnalyticsDropped()
	e.metrics.AddAnalyticsWritten(3)
	e.metrics.SetAnalyticsQueueDepth(0)

	rec := e.do(http.MethodGet, "/metrics", "", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d", rec.Code)
	}
	if ct := rec.Header().Get("Content-Type"); !strings.HasPrefix(ct, "text/plain") {
		t.Errorf("Content-Type = %q; want Prometheus text format", ct)
	}
	text := rec.Body.String()
	required := []string{
		"# TYPE http_requests_total counter",
		"# TYPE http_request_duration_seconds histogram",
		"# TYPE cache_hits_total counter",
		"# TYPE cache_misses_total counter",
		"# TYPE rate_limit_exceeded_total counter",
		"# TYPE redis_circuit_breaker_state gauge",
		"# TYPE limiter_degraded_total counter",
		"# TYPE analytics_dropped_total counter",
		"# TYPE analytics_events_written_total counter",
		"# TYPE analytics_queue_depth gauge",
		`http_requests_total{method="GET",route="redirect",status="302"} 2`,
		`http_requests_total{method="GET",route="redirect",status="404"} 1`,
		`http_requests_total{method="GET",route="redirect",status="429"} 1`,
		`http_requests_total{method="POST",route="shorten",status="201"} 1`,
		`http_requests_total{method="POST",route="shorten",status="503"} 1`,
		`http_request_duration_seconds_bucket{method="GET",route="redirect",le="+Inf"} 4`,
		`http_request_duration_seconds_sum{method="GET",route="redirect"}`,
		`http_request_duration_seconds_count{method="GET",route="redirect"} 4`,
		`cache_hits_total{route="redirect"} 2`,
		`cache_misses_total{route="redirect"} 1`,
		`rate_limit_exceeded_total{route="redirect",algorithm="token_bucket"} 1`,
		`limiter_degraded_total{route="shorten",policy="fail_closed"} 1`,
		`analytics_dropped_total 1`,
		`analytics_events_written_total 3`,
		`analytics_queue_depth 0`,
		`redis_circuit_breaker_state{route="redirect"} 0`,
		`redis_circuit_breaker_state{route="shorten"} 0`,
		`redis_circuit_breaker_state{route="delete"} 0`,
	}
	assertMetricContains(t, text, required...)
	// The gauge refreshes from the limiter on every scrape.
	e.metrics.SetCircuitBreakerState("redirect", 2)
	assertMetricContains(t, e.metricsText(), `redis_circuit_breaker_state{route="redirect"} 0`)
}

func TestUnknownRoutesAndMethodsReturnJSONErrors(t *testing.T) {
	e := newTestEnv(t, nil)

	rec := e.do(http.MethodGet, "/definitely/not/a/route", "", nil)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("unknown path status = %d; want 404", rec.Code)
	}
	if ct := rec.Header().Get("Content-Type"); !strings.HasPrefix(ct, "application/json") {
		t.Errorf("Content-Type = %q; want JSON", ct)
	}
	if body := rec.Body.String(); strings.Contains(body, "page not found") {
		t.Errorf("default plain-text 404 leaked: %q", body)
	}
	if eb := decodeError(t, rec); eb.Error.Code != "not_found" {
		t.Errorf("error code = %q; want not_found", eb.Error.Code)
	}
	// A single-segment path is a syntactically valid short code candidate, so
	// it is handled by the redirect route (which returns a JSON 404 after a
	// negative-cache miss) rather than by the mux's not_found handler.
	rec = e.do(http.MethodGet, "/unknown", "", nil)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("GET /unknown = %d; want 404", rec.Code)
	}
	if eb := decodeError(t, rec); eb.Error.Code != "not_found" {
		t.Errorf("GET /unknown error code = %q; want not_found", eb.Error.Code)
	}

	// Wrong method on a known path -> JSON 405 with Allow.
	rec = e.do(http.MethodPost, "/healthz", "", nil)
	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("POST /healthz status = %d; want 405 (%s)", rec.Code, rec.Body.String())
	}
	if ct := rec.Header().Get("Content-Type"); !strings.HasPrefix(ct, "application/json") {
		t.Errorf("Content-Type = %q; want JSON", ct)
	}
	if allow := rec.Header().Get("Allow"); !strings.Contains(allow, "GET") {
		t.Errorf("Allow = %q; want it to include GET", allow)
	}
	if body := rec.Body.String(); strings.Contains(body, "Method Not Allowed") {
		t.Errorf("default plain-text 405 leaked: %q", body)
	}
	if eb := decodeError(t, rec); eb.Error.Code != "method_not_allowed" {
		t.Errorf("error code = %q; want method_not_allowed", eb.Error.Code)
	}

	// GET /api/v1/shorten is the wrong method too.
	rec = e.do(http.MethodGet, "/api/v1/shorten", "", nil)
	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("GET /api/v1/shorten = %d; want 405", rec.Code)
	}
	if eb := decodeError(t, rec); eb.Error.Code != "method_not_allowed" {
		t.Errorf("error code = %q", eb.Error.Code)
	}

	// Unmatched paths/methods are counted under the bounded not_found label;
	// the single-segment code lookup is counted under the redirect route.
	assertMetricContains(t, e.metricsText(),
		`http_requests_total{method="GET",route="not_found",status="404"} 1`,
		`http_requests_total{method="POST",route="not_found",status="405"} 1`,
		`http_requests_total{method="GET",route="not_found",status="405"} 1`,
		`http_requests_total{method="GET",route="redirect",status="404"} 1`,
	)
}

func TestPanicIsRecoveredAsJSON500WithoutLeakingDetails(t *testing.T) {
	e := newTestEnv(t, nil)
	e.app.mux.Handle("GET /boom", http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		panic("super secret panic value")
	}))
	rec := e.do(http.MethodGet, "/boom", "", nil)
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d; want 500", rec.Code)
	}
	if ct := rec.Header().Get("Content-Type"); !strings.HasPrefix(ct, "application/json") {
		t.Errorf("Content-Type = %q; want JSON", ct)
	}
	eb := decodeError(t, rec)
	if eb.Error.Code != "internal_error" {
		t.Errorf("error code = %q; want internal_error", eb.Error.Code)
	}
	if body := rec.Body.String(); strings.Contains(body, "super secret") || strings.Contains(body, "goroutine") {
		t.Errorf("panic details leaked to the client: %q", body)
	}
	logs := e.logBuf.String()
	if !strings.Contains(logs, `"panic while handling request"`) {
		t.Errorf("panic was not logged: %s", logs)
	}
	if strings.Contains(logs, "super secret") || strings.Contains(logs, "goroutine") {
		t.Errorf("log contains panic value or stack trace: %s", logs)
	}
	assertMetricContains(t, e.metricsText(),
		`http_requests_total{method="GET",route="not_found",status="500"} 1`,
	)
}

func TestPanicAfterHeadersDoesNotRewriteResponse(t *testing.T) {
	e := newTestEnv(t, nil)
	e.app.mux.Handle("GET /partial", http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusAccepted)
		_, _ = w.Write([]byte("partial"))
		panic("late panic")
	}))
	rec := e.do(http.MethodGet, "/partial", "", nil)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("status = %d; want the already-sent 202", rec.Code)
	}
	if rec.Body.String() != "partial" {
		t.Errorf("body = %q; want %q", rec.Body.String(), "partial")
	}
}

func TestMethodSpecificRoutesDoNotLeakToOtherMethods(t *testing.T) {
	e := newTestEnv(t, nil)
	// HEAD is implicitly allowed on GET routes by ServeMux; it must not be
	// double-counted or panic with an empty body.
	req := httptest.NewRequest(http.MethodHead, "/healthz", nil)
	rec := httptest.NewRecorder()
	e.handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("HEAD /healthz = %d; want 200", rec.Code)
	}
	// PUT on a URL resource is 405 JSON.
	rec = e.do(http.MethodPut, "/api/v1/urls/abc1234", `{}`, jsonHeaders())
	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("PUT /api/v1/urls/abc1234 = %d; want 405", rec.Code)
	}
	if eb := decodeError(t, rec); eb.Error.Code != "method_not_allowed" {
		t.Errorf("error code = %q", eb.Error.Code)
	}
}

// --- unit tests for helpers -------------------------------------------------

func TestClientIP(t *testing.T) {
	cases := []struct {
		name   string
		remote string
		realIP string
		trust  bool
		want   string
	}{
		{"remote addr host:port", "198.51.100.7:5555", "", false, "198.51.100.7"},
		{"remote addr ipv6", "[2001:db8::1]:443", "", false, "2001:db8::1"},
		{"remote addr bare ip", "198.51.100.7", "", false, "198.51.100.7"},
		{"header ignored when untrusted", "198.51.100.7:5555", "203.0.113.5", false, "198.51.100.7"},
		{"trusted ipv4 header", "10.0.0.2:1234", "203.0.113.5", true, "203.0.113.5"},
		{"trusted header with spaces", "10.0.0.2:1234", "  203.0.113.5  ", true, "203.0.113.5"},
		{"trusted ipv6 header normalized", "10.0.0.2:1234", "2001:0db8:0000:0000:0000:0000:0000:0001", true, "2001:db8::1"},
		{"trusted header junk falls back", "10.0.0.2:1234", "evil, 203.0.113.5", true, "10.0.0.2"},
		{"trusted header empty falls back", "10.0.0.2:1234", "", true, "10.0.0.2"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, "/", nil)
			req.RemoteAddr = tc.remote
			if tc.realIP != "" {
				req.Header.Set("X-Real-IP", tc.realIP)
			}
			if got := clientIP(req, tc.trust); got != tc.want {
				t.Errorf("clientIP = %q; want %q", got, tc.want)
			}
		})
	}
}

func TestRouteLabelIsBounded(t *testing.T) {
	cases := map[string]string{
		"GET /{code}":                "redirect",
		"POST /api/v1/shorten":       "shorten",
		"DELETE /api/v1/urls/{code}": "delete",
		"GET /metrics":               "metrics",
		"GET /healthz":               "healthz",
		"GET /readyz":                "readyz",
		"":                           "not_found",
		"GET /some/random/path":      "not_found",
	}
	for pattern, want := range cases {
		if got := routeLabel(pattern); got != want {
			t.Errorf("routeLabel(%q) = %q; want %q", pattern, got, want)
		}
	}
}

func TestBreakerStatesReportsEveryRateLimitedRoute(t *testing.T) {
	e := newTestEnv(t, nil)
	states := e.app.BreakerStates()
	for _, route := range []string{"redirect", "shorten", "delete"} {
		v, ok := states[route]
		if !ok || v != 0 {
			t.Errorf("BreakerStates()[%q] = %v (ok=%v); want 0", route, v, ok)
		}
	}
	if len(states) != 3 {
		t.Errorf("BreakerStates() has %d entries; want 3", len(states))
	}
}

func TestStaticRoutesAreNotShadowedByShortCodePattern(t *testing.T) {
	e := newTestEnv(t, nil)
	// /metrics, /healthz and /readyz are more specific than GET /{code}, so
	// they must never be treated as short codes (and never rate limited).
	for _, path := range []string{"/healthz", "/readyz", "/metrics"} {
		rec := e.do(http.MethodGet, path, "", nil)
		if rec.Code != http.StatusOK {
			t.Errorf("GET %s = %d; want 200", path, rec.Code)
		}
	}
	// A multi-segment path never matches GET /{code}.
	rec := e.do(http.MethodGet, "/api/v1/shorten", "", nil)
	if rec.Code != http.StatusMethodNotAllowed {
		t.Errorf("GET /api/v1/shorten = %d; want 405", rec.Code)
	}
	// The limiter evaluated only GET /{code} requests (none above except none).
	if keys := e.runner.lastKeys(); len(keys) != 0 {
		t.Errorf("limiter evaluated %d keys for static routes: %v", len(keys), keys)
	}
}
