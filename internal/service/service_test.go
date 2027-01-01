package service

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"shortener/internal/analytics"
	"shortener/internal/base62"
	"shortener/internal/hashing"
	"shortener/internal/store"
)

// --- fakes -----------------------------------------------------------------

type fakeShard struct {
	mu       sync.Mutex
	id       string
	urls     map[string]store.URL
	inserts  []store.URL
	getCalls int

	insertErrs []error // consumed one per InsertURL call before normal handling
	insertErr  error
	getErr     error
	disableErr error

	disableCalls int

	nextStart  int64
	nextErr    error
	rangeCalls []int64
}

func newFakeShard(id string) *fakeShard {
	return &fakeShard{id: id, urls: make(map[string]store.URL)}
}

func (s *fakeShard) InsertURL(_ context.Context, u store.URL) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.inserts = append(s.inserts, u)
	if len(s.insertErrs) > 0 {
		err := s.insertErrs[0]
		s.insertErrs = s.insertErrs[1:]
		if err != nil {
			return err
		}
	}
	if s.insertErr != nil {
		return s.insertErr
	}
	if _, exists := s.urls[u.Code]; exists {
		return store.ErrCodeExists
	}
	if u.CreatedAt.IsZero() {
		u.CreatedAt = time.Unix(1767225600, 0).UTC()
	}
	s.urls[u.Code] = u
	return nil
}

func (s *fakeShard) GetURL(_ context.Context, code string) (*store.URL, error) {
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
	cp := u
	return &cp, nil
}

func (s *fakeShard) DisableURL(_ context.Context, code string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.disableCalls++
	if s.disableErr != nil {
		return false, s.disableErr
	}
	u, ok := s.urls[code]
	if !ok {
		return false, nil
	}
	u.Disabled = true
	s.urls[code] = u
	return true, nil
}

func (s *fakeShard) NextRange(_ context.Context, size int64) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.rangeCalls = append(s.rangeCalls, size)
	if s.nextErr != nil {
		return 0, s.nextErr
	}
	start := s.nextStart
	s.nextStart += size
	return start, nil
}

func (s *fakeShard) put(u store.URL) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.urls[u.Code] = u
}

type fakeCache struct {
	mu             sync.Mutex
	urls           map[string]string
	ttls           map[string]time.Duration
	neg            map[string]bool
	calls          []string
	purgeCalls     []string
	getURLErr      error
	setURLErr      error
	getNegErr      error
	setNegErr      error
	delNegErr      error
	purgeErr       error
	purgeErrOnce   bool
	purgeOnceFired bool
}

func newFakeCache() *fakeCache {
	return &fakeCache{urls: map[string]string{}, ttls: map[string]time.Duration{}, neg: map[string]bool{}}
}

func (c *fakeCache) GetURL(_ context.Context, code string) (string, bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.calls = append(c.calls, "getURL:"+code)
	if c.getURLErr != nil {
		return "", false, c.getURLErr
	}
	v, ok := c.urls[code]
	return v, ok, nil
}

func (c *fakeCache) SetURL(_ context.Context, code, longURL string, ttl time.Duration) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.calls = append(c.calls, "setURL:"+code)
	if c.setURLErr != nil {
		return c.setURLErr
	}
	c.urls[code] = longURL
	c.ttls[code] = ttl
	return nil
}

func (c *fakeCache) GetNegative(_ context.Context, code string) (bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.calls = append(c.calls, "getNeg:"+code)
	if c.getNegErr != nil {
		return false, c.getNegErr
	}
	return c.neg[code], nil
}

func (c *fakeCache) SetNegative(_ context.Context, code string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.calls = append(c.calls, "setNeg:"+code)
	if c.setNegErr != nil {
		return c.setNegErr
	}
	c.neg[code] = true
	return nil
}

func (c *fakeCache) DeleteNegative(_ context.Context, code string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.calls = append(c.calls, "delNeg:"+code)
	if c.delNegErr != nil {
		return c.delNegErr
	}
	delete(c.neg, code)
	return nil
}

func (c *fakeCache) Purge(_ context.Context, code string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.calls = append(c.calls, "purge:"+code)
	c.purgeCalls = append(c.purgeCalls, code)
	if c.purgeErr != nil {
		if !c.purgeErrOnce {
			return c.purgeErr // sticky failure
		}
		if !c.purgeOnceFired {
			c.purgeOnceFired = true
			return c.purgeErr // fail only the first purge
		}
	}
	delete(c.urls, code)
	delete(c.ttls, code)
	delete(c.neg, code)
	return nil
}

type fakeQueue struct {
	mu     sync.Mutex
	events []analytics.Event
	full   bool
	calls  int
}

func (q *fakeQueue) Enqueue(ev analytics.Event) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.calls++
	if q.full {
		return false
	}
	q.events = append(q.events, ev)
	return true
}

// --- harness ---------------------------------------------------------------

type harness struct {
	svc    *Service
	ring   *hashing.Ring
	shards map[string]*fakeShard
	cache  *fakeCache
	queue  *fakeQueue
	gen    *base62.Generator
	clk    *testClock
}

type testClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *testClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *testClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	c.mu.Unlock()
}

const testKey = "0123456789abcdef"

func newHarness(t *testing.T, mutate func(cfg *Config)) *harness {
	t.Helper()
	ring, err := hashing.NewRing([]string{"shard-0", "shard-1", "shard-2"}, 150)
	if err != nil {
		t.Fatalf("NewRing: %v", err)
	}
	gen, err := base62.NewGenerator([]byte(testKey))
	if err != nil {
		t.Fatalf("NewGenerator: %v", err)
	}
	shards := map[string]*fakeShard{
		"shard-0": newFakeShard("shard-0"),
		"shard-1": newFakeShard("shard-1"),
		"shard-2": newFakeShard("shard-2"),
	}
	stores := map[string]Store{}
	for id, sh := range shards {
		stores[id] = sh
	}
	c := newFakeCache()
	q := &fakeQueue{}
	clk := &testClock{now: time.Date(2027, 1, 1, 12, 0, 0, 0, time.UTC)}
	cfg := Config{
		Ring:      ring,
		Shards:    stores,
		Cache:     c,
		Queue:     q,
		Generator: gen,
		Now:       clk.Now,
	}
	if mutate != nil {
		mutate(&cfg)
	}
	svc, err := New(cfg)
	if err != nil {
		t.Fatalf("service.New: %v", err)
	}
	return &harness{svc: svc, ring: ring, shards: shards, cache: c, queue: q, gen: gen, clk: clk}
}

func (h *harness) shardFor(code string) *fakeShard {
	return h.shards[h.ring.ShardFor(code)]
}

func (h *harness) insertCalls() int {
	n := 0
	for _, sh := range h.shards {
		sh.mu.Lock()
		n += len(sh.inserts)
		sh.mu.Unlock()
	}
	return n
}

func (h *harness) totalGetCalls() int {
	n := 0
	for _, sh := range h.shards {
		sh.mu.Lock()
		n += sh.getCalls
		sh.mu.Unlock()
	}
	return n
}

// --- Shorten ---------------------------------------------------------------

func TestShortenGeneratesCachedCodeOnRingShard(t *testing.T) {
	h := newHarness(t, nil)
	res, err := h.svc.Shorten(context.Background(), CreateInput{LongURL: "https://example.com/a?b=c#d"})
	if err != nil {
		t.Fatalf("Shorten: %v", err)
	}
	if len(res.Code) != base62.Length {
		t.Fatalf("code = %q; want %d chars", res.Code, base62.Length)
	}
	if res.LongURL != "https://example.com/a?b=c#d" || res.ExpiresAt != nil {
		t.Fatalf("result = %+v", res)
	}
	shard := h.shardFor(res.Code)
	shard.mu.Lock()
	u, ok := shard.urls[res.Code]
	shard.mu.Unlock()
	if !ok {
		t.Fatalf("url was not inserted on the shard that owns code %q", res.Code)
	}
	if u.LongURL != res.LongURL || u.CustomAlias || u.ExpiresAt != nil {
		t.Fatalf("stored row = %+v", u)
	}
	// Allocator range was reserved from shard-0 (first ring shard).
	s0 := h.shards["shard-0"]
	s0.mu.Lock()
	ranges := append([]int64(nil), s0.rangeCalls...)
	s0.mu.Unlock()
	if len(ranges) != 1 || ranges[0] != DefaultRangeSize {
		t.Fatalf("allocator calls = %v; want one call of %d", ranges, DefaultRangeSize)
	}
	// Positive cache warmed with the 7-day default and no negative entry.
	h.cache.mu.Lock()
	cached, cachedOK := h.cache.urls[res.Code]
	ttl := h.cache.ttls[res.Code]
	neg := h.cache.neg[res.Code]
	h.cache.mu.Unlock()
	if !cachedOK || cached != res.LongURL || ttl != DefaultCacheTTL {
		t.Fatalf("cache entry = %q (ok=%v) ttl=%v; want URL with ttl %v", cached, cachedOK, ttl, DefaultCacheTTL)
	}
	if neg {
		t.Fatal("negative cache entry still present after create")
	}
}

func TestShortenCodesAreNonSequentialAndDecodeToAllocatedIDs(t *testing.T) {
	h := newHarness(t, nil)
	seen := map[string]bool{}
	var codes []string
	for i := 0; i < 5; i++ {
		res, err := h.svc.Shorten(context.Background(), CreateInput{LongURL: fmt.Sprintf("https://example.com/%d", i)})
		if err != nil {
			t.Fatalf("Shorten %d: %v", i, err)
		}
		if seen[res.Code] {
			t.Fatalf("duplicate code %q", res.Code)
		}
		seen[res.Code] = true
		codes = append(codes, res.Code)
	}
	// Consecutive ids must not produce codes that share long prefixes or differ
	// only in the last character.
	differing := 0
	for i := 0; i < len(codes[0]); i++ {
		if codes[0][i] != codes[1][i] {
			differing++
		}
	}
	if differing < 3 {
		t.Fatalf("codes[0]=%q codes[1]=%q differ in only %d positions; permutation looks weak", codes[0], codes[1], differing)
	}
	for wantID, code := range codes {
		id, err := h.gen.Decode(code)
		if err != nil {
			t.Fatalf("Decode(%q): %v", code, err)
		}
		if id != uint64(wantID) {
			t.Fatalf("code %q decodes to %d; want %d", code, id, wantID)
		}
	}
}

func TestShortenCustomAlias(t *testing.T) {
	h := newHarness(t, nil)
	h.cache.neg["promo-2027"] = true // a previous 404 must be cleared
	res, err := h.svc.Shorten(context.Background(), CreateInput{LongURL: "https://example.com/promo", Alias: "promo-2027"})
	if err != nil {
		t.Fatalf("Shorten: %v", err)
	}
	if res.Code != "promo-2027" {
		t.Fatalf("code = %q; want the alias", res.Code)
	}
	shard := h.shardFor("promo-2027")
	shard.mu.Lock()
	u, ok := shard.urls["promo-2027"]
	shard.mu.Unlock()
	if !ok || !u.CustomAlias {
		t.Fatalf("stored row = %+v (ok=%v); want custom_alias=true", u, ok)
	}
	if n := len(h.shards["shard-0"].rangeCalls); n != 0 {
		t.Fatalf("allocator called %d times for a custom alias; want 0", n)
	}
	h.cache.mu.Lock()
	_, cached := h.cache.urls["promo-2027"]
	neg := h.cache.neg["promo-2027"]
	h.cache.mu.Unlock()
	if !cached || neg {
		t.Fatalf("alias cache state: cached=%v negative=%v; want cached and not negative", cached, neg)
	}

	// Duplicate alias -> ErrAliasTaken (handler maps this to 409).
	_, err = h.svc.Shorten(context.Background(), CreateInput{LongURL: "https://example.com/other", Alias: "promo-2027"})
	if !errors.Is(err, ErrAliasTaken) {
		t.Fatalf("duplicate alias error = %v; want ErrAliasTaken", err)
	}
}

func TestShortenTTLCapsCacheTTL(t *testing.T) {
	h := newHarness(t, nil)
	ttl := int64(90)
	res, err := h.svc.Shorten(context.Background(), CreateInput{LongURL: "https://example.com/short-lived", TTLSeconds: &ttl})
	if err != nil {
		t.Fatalf("Shorten: %v", err)
	}
	if res.ExpiresAt == nil || !res.ExpiresAt.Equal(h.clk.Now().Add(90*time.Second)) {
		t.Fatalf("ExpiresAt = %v; want now+90s", res.ExpiresAt)
	}
	h.cache.mu.Lock()
	gotTTL := h.cache.ttls[res.Code]
	h.cache.mu.Unlock()
	if gotTTL != 90*time.Second {
		t.Fatalf("cache TTL = %v; want 90s (capped by URL expiry)", gotTTL)
	}
	shard := h.shardFor(res.Code)
	shard.mu.Lock()
	u := shard.urls[res.Code]
	shard.mu.Unlock()
	if u.ExpiresAt == nil || !u.ExpiresAt.Equal(*res.ExpiresAt) {
		t.Fatalf("stored ExpiresAt = %v; want %v", u.ExpiresAt, res.ExpiresAt)
	}
}

func TestShortenLongTTLIsCappedAtSevenDays(t *testing.T) {
	h := newHarness(t, nil)
	ttl := int64(30 * 24 * 3600)
	res, err := h.svc.Shorten(context.Background(), CreateInput{LongURL: "https://example.com/long-lived", TTLSeconds: &ttl})
	if err != nil {
		t.Fatalf("Shorten: %v", err)
	}
	h.cache.mu.Lock()
	gotTTL := h.cache.ttls[res.Code]
	h.cache.mu.Unlock()
	if gotTTL != DefaultCacheTTL {
		t.Fatalf("cache TTL = %v; want capped at %v", gotTTL, DefaultCacheTTL)
	}
}

func TestShortenValidation(t *testing.T) {
	h := newHarness(t, nil)
	long := func(n int) string {
		return "https://example.com/" + strings.Repeat("a", n)
	}
	hugeTTL := int64(MaxTTLSeconds + 1)
	zeroTTL := int64(0)
	negTTL := int64(-5)
	cases := []struct {
		name  string
		in    CreateInput
		field string
	}{
		{"empty url", CreateInput{LongURL: ""}, "url"},
		{"whitespace url", CreateInput{LongURL: "   "}, "url"},
		{"ftp scheme", CreateInput{LongURL: "ftp://example.com/x"}, "url"},
		{"javascript scheme", CreateInput{LongURL: "javascript:alert(1)"}, "url"},
		{"relative url", CreateInput{LongURL: "/just/a/path"}, "url"},
		{"missing host", CreateInput{LongURL: "https:///path"}, "url"},
		{"space inside", CreateInput{LongURL: "https://example.com/a b"}, "url"},
		{"newline inside", CreateInput{LongURL: "https://example.com/a\nb"}, "url"},
		{"too long", CreateInput{LongURL: long(MaxURLLength)}, "url"},
		{"short alias", CreateInput{LongURL: "https://example.com/x", Alias: "ab"}, "alias"},
		{"alias bad chars", CreateInput{LongURL: "https://example.com/x", Alias: "bad alias!"}, "alias"},
		{"reserved alias metrics", CreateInput{LongURL: "https://example.com/x", Alias: "metrics"}, "alias"},
		{"reserved alias case-insensitive", CreateInput{LongURL: "https://example.com/x", Alias: "HealthZ"}, "alias"},
		{"ttl zero", CreateInput{LongURL: "https://example.com/x", TTLSeconds: &zeroTTL}, "ttl_seconds"},
		{"ttl negative", CreateInput{LongURL: "https://example.com/x", TTLSeconds: &negTTL}, "ttl_seconds"},
		{"ttl too large", CreateInput{LongURL: "https://example.com/x", TTLSeconds: &hugeTTL}, "ttl_seconds"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := h.svc.Shorten(context.Background(), tc.in)
			if err == nil {
				t.Fatal("Shorten succeeded; want validation error")
			}
			var ve *ValidationError
			if !errors.As(err, &ve) {
				t.Fatalf("error %v (%T) is not *ValidationError", err, err)
			}
			if ve.Field != tc.field {
				t.Errorf("field = %q; want %q (%v)", ve.Field, tc.field, err)
			}
		})
	}
	if n := h.insertCalls(); n != 0 {
		t.Fatalf("invalid input reached the store %d times; want 0", n)
	}
	if len(h.cache.calls) != 0 {
		t.Fatalf("invalid input touched the cache: %v", h.cache.calls)
	}
}

func TestShortenAcceptsBoundaryInputs(t *testing.T) {
	h := newHarness(t, nil)
	maxURL := "https://example.com/" + strings.Repeat("a", MaxURLLength-len("https://example.com/"))
	res, err := h.svc.Shorten(context.Background(), CreateInput{LongURL: "  " + maxURL + "  "})
	if err != nil {
		t.Fatalf("max-length URL rejected: %v", err)
	}
	if res.LongURL != maxURL {
		t.Fatalf("stored URL was not trimmed: len=%d want len=%d", len(res.LongURL), len(maxURL))
	}
	ttl := int64(MaxTTLSeconds)
	if _, err := h.svc.Shorten(context.Background(), CreateInput{LongURL: "HTTP://EXAMPLE.COM/Upper", TTLSeconds: &ttl}); err != nil {
		t.Fatalf("uppercase scheme / max TTL rejected: %v", err)
	}
}

func TestShortenAllocatorErrorPropagates(t *testing.T) {
	h := newHarness(t, nil)
	boom := errors.New("shard-0 unavailable")
	h.shards["shard-0"].nextErr = boom
	_, err := h.svc.Shorten(context.Background(), CreateInput{LongURL: "https://example.com/x"})
	if !errors.Is(err, boom) {
		t.Fatalf("error = %v; want wrapped allocator error", err)
	}
	if len(h.cache.calls) != 0 {
		t.Fatalf("cache touched after allocator failure: %v", h.cache.calls)
	}
}

func TestShortenRetriesAfterGeneratedCodeCollision(t *testing.T) {
	h := newHarness(t, nil)
	// First generated insert fails with ErrCodeExists; the next id must be
	// tried and succeed.
	h.shards["shard-0"].insertErrs = nil
	firstCode := ""
	// Program every shard to fail the first insert only on the shard that will
	// receive it: determine the code for id 0 first.
	code0, err := h.gen.Encode(0)
	if err != nil {
		t.Fatal(err)
	}
	firstCode = code0
	h.shardFor(firstCode).insertErrs = []error{store.ErrCodeExists}

	res, err := h.svc.Shorten(context.Background(), CreateInput{LongURL: "https://example.com/x"})
	if err != nil {
		t.Fatalf("Shorten: %v", err)
	}
	id, err := h.gen.Decode(res.Code)
	if err != nil {
		t.Fatal(err)
	}
	if id != 1 {
		t.Fatalf("code %q decodes to id %d; want id 1 after collision on id 0", res.Code, id)
	}
	if len(h.cache.calls) == 0 {
		t.Fatal("cache was not warmed after retry success")
	}
}

func TestShortenFailsAfterRepeatedGeneratedCodeCollisions(t *testing.T) {
	h := newHarness(t, nil)
	for _, sh := range h.shards {
		sh.insertErr = store.ErrCodeExists
	}
	_, err := h.svc.Shorten(context.Background(), CreateInput{LongURL: "https://example.com/x"})
	if err == nil || !strings.Contains(err.Error(), "unique short code") {
		t.Fatalf("error = %v; want exhausted-attempts error", err)
	}
	total := 0
	for _, sh := range h.shards {
		sh.mu.Lock()
		total += len(sh.inserts)
		sh.mu.Unlock()
	}
	if total != maxCodeAttempts {
		t.Fatalf("insert attempts = %d; want %d", total, maxCodeAttempts)
	}
}

func TestShortenSucceedsWhenCacheWarmFails(t *testing.T) {
	h := newHarness(t, nil)
	h.cache.setURLErr = errors.New("redis down")
	h.cache.delNegErr = errors.New("redis down")
	res, err := h.svc.Shorten(context.Background(), CreateInput{LongURL: "https://example.com/x"})
	if err != nil {
		t.Fatalf("Shorten failed because cache warm failed: %v", err)
	}
	if u, ok := h.shardFor(res.Code).urls[res.Code]; !ok || u.LongURL != res.LongURL {
		t.Fatalf("row not stored despite cache failure")
	}
}

// --- Resolve ---------------------------------------------------------------

func TestResolveCacheHitReturnsURLAndEnqueuesClick(t *testing.T) {
	h := newHarness(t, nil)
	h.cache.urls["abc1234"] = "https://example.com/cached"
	meta := ClickMeta{
		Referrer:  "https://ref.example/\x00path\nline",
		UserAgent: "agent\x07/1.0",
		IPHash:    "hash123",
	}
	res, err := h.svc.Resolve(context.Background(), "abc1234", meta)
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	if res.Kind != ResolveFound || res.LongURL != "https://example.com/cached" || !res.CacheHit {
		t.Fatalf("result = %+v; want cache hit", res)
	}
	if n := h.totalGetCalls(); n != 0 {
		t.Fatalf("database was queried %d times on a cache hit; want 0", n)
	}
	if len(h.queue.events) != 1 {
		t.Fatalf("queued clicks = %d; want 1", len(h.queue.events))
	}
	ev := h.queue.events[0]
	if ev.Code != "abc1234" || ev.IPHash != "hash123" || !ev.ClickedAt.Equal(h.clk.Now()) {
		t.Fatalf("click event = %+v", ev)
	}
	if strings.ContainsAny(ev.Referrer, "\x00\n") || !strings.HasPrefix(ev.Referrer, "https://ref.example/path line") {
		t.Fatalf("referrer not sanitized: %q", ev.Referrer)
	}
	if strings.ContainsAny(ev.UserAgent, "\x07") || ev.UserAgent != "agent/1.0" {
		t.Fatalf("user agent not sanitized: %q", ev.UserAgent)
	}
}

func TestResolveNegativeCacheHitIsNotFoundWithoutDatabase(t *testing.T) {
	h := newHarness(t, nil)
	h.cache.neg["missing"] = true
	res, err := h.svc.Resolve(context.Background(), "missing", ClickMeta{})
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	if res.Kind != ResolveNotFound || !res.CacheHit {
		t.Fatalf("result = %+v; want NotFound with CacheHit=true", res)
	}
	if n := h.totalGetCalls(); n != 0 {
		t.Fatalf("database queried %d times for a negative-cache hit; want 0", n)
	}
	if len(h.queue.events) != 0 {
		t.Fatalf("click enqueued for a 404: %+v", h.queue.events)
	}
}

func TestResolveDatabaseMissNegativeCaches404(t *testing.T) {
	h := newHarness(t, nil)
	res, err := h.svc.Resolve(context.Background(), "nosuch1", ClickMeta{})
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	if res.Kind != ResolveNotFound || res.CacheHit {
		t.Fatalf("result = %+v; want NotFound cache miss", res)
	}
	if n := h.totalGetCalls(); n != 1 {
		t.Fatalf("database GetURL calls = %d; want 1", n)
	}
	if !h.cache.neg["nosuch1"] {
		t.Fatal("404 was not negative-cached")
	}
	if _, ok := h.cache.urls["nosuch1"]; ok {
		t.Fatal("404 was positive-cached")
	}
	if len(h.queue.events) != 0 {
		t.Fatal("click enqueued for a missing code")
	}
	// Second lookup is served from the negative cache.
	res, err = h.svc.Resolve(context.Background(), "nosuch1", ClickMeta{})
	if err != nil || res.Kind != ResolveNotFound || !res.CacheHit {
		t.Fatalf("second Resolve = %+v, %v; want negative cache hit", res, err)
	}
	if n := h.totalGetCalls(); n != 1 {
		t.Fatalf("database GetURL calls after negative cache = %d; want 1", n)
	}
}

func TestResolveDatabaseHitFillsPositiveCacheWithCappedTTL(t *testing.T) {
	h := newHarness(t, nil)
	now := h.clk.Now()
	exp := now.Add(2 * time.Hour)
	code := "dbhit01"
	h.shardFor(code).put(store.URL{Code: code, LongURL: "https://example.com/db", ExpiresAt: &exp, CreatedAt: now})

	res, err := h.svc.Resolve(context.Background(), code, ClickMeta{})
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	if res.Kind != ResolveFound || res.LongURL != "https://example.com/db" || res.CacheHit {
		t.Fatalf("result = %+v; want DB hit with CacheHit=false", res)
	}
	h.cache.mu.Lock()
	ttl := h.cache.ttls[code]
	cached := h.cache.urls[code]
	h.cache.mu.Unlock()
	if cached != "https://example.com/db" || ttl != 2*time.Hour {
		t.Fatalf("cache fill = %q ttl=%v; want URL with ttl 2h", cached, ttl)
	}
	if len(h.queue.events) != 1 {
		t.Fatalf("queued clicks = %d; want 1 (DB hits also count as clicks)", len(h.queue.events))
	}
}

func TestResolveDisabledAndExpiredRowsAreNotFoundAndNegativeCached(t *testing.T) {
	t.Run("disabled", func(t *testing.T) {
		h := newHarness(t, nil)
		h.shardFor("disabl1").put(store.URL{Code: "disabl1", LongURL: "https://example.com/x", Disabled: true})
		res, err := h.svc.Resolve(context.Background(), "disabl1", ClickMeta{})
		if err != nil || res.Kind != ResolveNotFound || res.CacheHit {
			t.Fatalf("Resolve = %+v, %v; want NotFound cache miss", res, err)
		}
		if !h.cache.neg["disabl1"] {
			t.Fatal("disabled row was not negative-cached")
		}
		if _, ok := h.cache.urls["disabl1"]; ok {
			t.Fatal("disabled row was positive-cached")
		}
		if len(h.queue.events) != 0 {
			t.Fatal("click enqueued for disabled link")
		}
	})
	t.Run("expired", func(t *testing.T) {
		h := newHarness(t, nil)
		past := h.clk.Now().Add(-time.Second)
		h.shardFor("expire1").put(store.URL{Code: "expire1", LongURL: "https://example.com/x", ExpiresAt: &past})
		res, err := h.svc.Resolve(context.Background(), "expire1", ClickMeta{})
		if err != nil || res.Kind != ResolveNotFound {
			t.Fatalf("Resolve = %+v, %v; want NotFound cache miss", res, err)
		}
		if !h.cache.neg["expire1"] {
			t.Fatal("expired row was not negative-cached")
		}
	})
	t.Run("expiring within one second is not cached", func(t *testing.T) {
		h := newHarness(t, nil)
		soon := h.clk.Now().Add(500 * time.Millisecond)
		h.shardFor("almost1").put(store.URL{Code: "almost1", LongURL: "https://example.com/x", ExpiresAt: &soon})
		res, err := h.svc.Resolve(context.Background(), "almost1", ClickMeta{})
		if err != nil || res.Kind != ResolveFound {
			t.Fatalf("Resolve = %+v, %v; want found", res, err)
		}
		if _, ok := h.cache.urls["almost1"]; ok {
			t.Fatal("link expiring in under a second was positive-cached")
		}
	})
}

func TestResolveDatabaseErrorIsNotNegativeCached(t *testing.T) {
	h := newHarness(t, nil)
	boom := errors.New("connection refused")
	h.shards[h.ring.ShardFor("dberr01")].getErr = boom
	res, err := h.svc.Resolve(context.Background(), "dberr01", ClickMeta{})
	if !errors.Is(err, boom) {
		t.Fatalf("error = %v; want wrapped DB error", err)
	}
	if res.Kind == ResolveFound {
		t.Fatal("DB error produced a found result")
	}
	if h.cache.neg["dberr01"] {
		t.Fatal("DB error was negative-cached (would turn an outage into 404s)")
	}
	if len(h.cache.calls) == 0 || h.cache.calls[len(h.cache.calls)-1] == "setNeg:dberr01" {
		t.Fatalf("cache calls = %v; DB error must not set a negative entry", h.cache.calls)
	}
}

func TestResolveFallsBackToDatabaseWhenRedisFails(t *testing.T) {
	h := newHarness(t, nil)
	code := "fallb01"
	h.cache.getURLErr = errors.New("i/o timeout")
	h.cache.getNegErr = errors.New("i/o timeout")
	h.cache.setURLErr = errors.New("i/o timeout")
	h.shardFor(code).put(store.URL{Code: code, LongURL: "https://example.com/fallback"})

	res, err := h.svc.Resolve(context.Background(), code, ClickMeta{})
	if err != nil {
		t.Fatalf("Resolve failed on Redis error: %v", err)
	}
	if res.Kind != ResolveFound || res.LongURL != "https://example.com/fallback" || res.CacheHit {
		t.Fatalf("result = %+v; want DB fallback", res)
	}
}

func TestResolveFailedNegativeCacheWriteIsIgnored(t *testing.T) {
	h := newHarness(t, nil)
	h.cache.setNegErr = errors.New("redis down")
	res, err := h.svc.Resolve(context.Background(), "nocache", ClickMeta{})
	if err != nil || res.Kind != ResolveNotFound {
		t.Fatalf("Resolve = %+v, %v; want NotFound despite cache write error", res, err)
	}
}

func TestResolveInvalidCodeSyntaxSkipsAllDependencies(t *testing.T) {
	h := newHarness(t, nil)
	for _, code := range []string{"has space", "semi;colon", "quote'", "toolongtoolongtoolongtoolongtoolongtoolong", "../etc", "ümlaut"} {
		res, err := h.svc.Resolve(context.Background(), code, ClickMeta{})
		if err != nil || res.Kind != ResolveNotFound {
			t.Errorf("Resolve(%q) = %+v, %v; want NotFound, nil", code, res, err)
		}
	}
	if len(h.cache.calls) != 0 || h.totalGetCalls() != 0 {
		t.Fatalf("invalid code touched cache (%v) or DB (%d)", h.cache.calls, h.totalGetCalls())
	}
}

func TestResolveFullQueueDropsClickWithoutFailing(t *testing.T) {
	h := newHarness(t, nil)
	h.queue.full = true
	h.cache.urls["full001"] = "https://example.com/x"
	res, err := h.svc.Resolve(context.Background(), "full001", ClickMeta{})
	if err != nil || res.Kind != ResolveFound {
		t.Fatalf("Resolve = %+v, %v; want found even when analytics queue is full", res, err)
	}
	if len(h.queue.events) != 0 {
		t.Fatal("event was stored despite queue reporting full")
	}
}

func TestResolveNilQueueDisablesAnalytics(t *testing.T) {
	h := newHarness(t, func(cfg *Config) { cfg.Queue = nil })
	h.cache.urls["noque01"] = "https://example.com/x"
	res, err := h.svc.Resolve(context.Background(), "noque01", ClickMeta{})
	if err != nil || res.Kind != ResolveFound {
		t.Fatalf("Resolve = %+v, %v; want found", res, err)
	}
}

// --- Delete ----------------------------------------------------------------

func TestDeleteDisablesThenPurges(t *testing.T) {
	h := newHarness(t, nil)
	code := "del0001"
	h.shardFor(code).put(store.URL{Code: code, LongURL: "https://example.com/x"})
	h.cache.urls[code] = "https://example.com/x"

	if err := h.svc.Delete(context.Background(), code); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	shard := h.shardFor(code)
	shard.mu.Lock()
	row := shard.urls[code]
	disables := shard.disableCalls
	shard.mu.Unlock()
	if !row.Disabled {
		t.Fatal("row was not marked disabled")
	}
	if disables != 1 {
		t.Fatalf("DisableURL calls = %d; want 1", disables)
	}
	if len(h.cache.purgeCalls) != 1 || h.cache.purgeCalls[0] != code {
		t.Fatalf("purge calls = %v; want [%s]", h.cache.purgeCalls, code)
	}
	if _, ok := h.cache.urls[code]; ok {
		t.Fatal("positive cache entry still present after delete")
	}
	// A redirect after delete must 404 from the database and negative-cache.
	res, err := h.svc.Resolve(context.Background(), code, ClickMeta{})
	if err != nil || res.Kind != ResolveNotFound || res.CacheHit {
		t.Fatalf("Resolve after delete = %+v, %v; want 404 cache miss", res, err)
	}
}

func TestDeleteIsIdempotent(t *testing.T) {
	h := newHarness(t, nil)
	code := "delidem"
	h.shardFor(code).put(store.URL{Code: code, LongURL: "https://example.com/x"})
	for i := 0; i < 2; i++ {
		if err := h.svc.Delete(context.Background(), code); err != nil {
			t.Fatalf("Delete #%d: %v", i+1, err)
		}
	}
	if len(h.cache.purgeCalls) != 2 {
		t.Fatalf("purge calls = %d; want 2 (purge retried on repeated delete)", len(h.cache.purgeCalls))
	}
}

func TestDeleteUnknownCodeIsNotFound(t *testing.T) {
	h := newHarness(t, nil)
	err := h.svc.Delete(context.Background(), "unknown")
	if !errors.Is(err, ErrNotFound) {
		t.Fatalf("Delete error = %v; want ErrNotFound", err)
	}
	if len(h.cache.purgeCalls) != 0 {
		t.Fatalf("cache purged for unknown code: %v", h.cache.purgeCalls)
	}
}

func TestDeleteInvalidCodeIsNotFound(t *testing.T) {
	h := newHarness(t, nil)
	if err := h.svc.Delete(context.Background(), "bad code!"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Delete error = %v; want ErrNotFound", err)
	}
}

func TestDeletePurgeFailureIsReportedAndRetrySucceeds(t *testing.T) {
	h := newHarness(t, nil)
	code := "delpurge"
	h.shardFor(code).put(store.URL{Code: code, LongURL: "https://example.com/x"})
	h.cache.urls[code] = "https://example.com/x"
	h.cache.purgeErr = errors.New("redis connection refused")
	h.cache.purgeErrOnce = true

	err := h.svc.Delete(context.Background(), code)
	if !errors.Is(err, ErrCachePurgeFailed) {
		t.Fatalf("Delete error = %v; want ErrCachePurgeFailed", err)
	}
	// The row is already disabled in Postgres even though the purge failed.
	shard := h.shardFor(code)
	shard.mu.Lock()
	disabled := shard.urls[code].Disabled
	shard.mu.Unlock()
	if !disabled {
		t.Fatal("row not disabled before purge attempt")
	}
	// Retrying the idempotent DELETE purges the cache entry.
	if err := h.svc.Delete(context.Background(), code); err != nil {
		t.Fatalf("second Delete: %v", err)
	}
	if _, ok := h.cache.urls[code]; ok {
		t.Fatal("cache entry still present after successful retry")
	}
}

func TestDeleteDatabaseErrorWrapsAndDoesNotPurge(t *testing.T) {
	h := newHarness(t, nil)
	boom := errors.New("shard timeout")
	shard := h.shards[h.ring.ShardFor("deldberr")]
	shard.disableErr = boom
	err := h.svc.Delete(context.Background(), "deldberr")
	if !errors.Is(err, boom) {
		t.Fatalf("Delete error = %v; want wrapped DB error", err)
	}
	if errors.Is(err, ErrCachePurgeFailed) {
		t.Fatal("DB error was reported as cache purge failure")
	}
	if len(h.cache.purgeCalls) != 0 {
		t.Fatalf("cache purged despite DB error: %v", h.cache.purgeCalls)
	}
}

// --- helpers ---------------------------------------------------------------

func TestHashIP(t *testing.T) {
	a := HashIP("salt", "203.0.113.7")
	b := HashIP("salt", "203.0.113.7")
	c := HashIP("other", "203.0.113.7")
	d := HashIP("salt", "203.0.113.8")
	if a == "" || len(a) != 32 {
		t.Fatalf("hash = %q; want 32 hex chars", a)
	}
	if a != b {
		t.Fatal("HashIP is not deterministic")
	}
	if a == c || a == d {
		t.Fatal("HashIP does not depend on both salt and IP")
	}
	if strings.Contains(a, "203.0.113.7") {
		t.Fatal("hash contains the raw IP")
	}
	if HashIP("salt", "") != "" {
		t.Fatal("HashIP of empty IP should be empty")
	}
}

func TestSanitizeClickText(t *testing.T) {
	long := strings.Repeat("é", 300) // 600 bytes
	got := SanitizeClickText(long, MaxClickUserAgentLen)
	if len(got) > MaxClickUserAgentLen {
		t.Fatalf("len = %d bytes; want <= %d", len(got), MaxClickUserAgentLen)
	}
	if !strings.HasPrefix(long, got) {
		t.Fatal("truncation split or altered a rune")
	}
	// Newlines and tabs become spaces; other control characters are dropped.
	if out := SanitizeClickText("a\x00b\nc\td", 100); out != "ab c d" {
		t.Fatalf("control chars: got %q; want %q", out, "ab c d")
	}
	if out := SanitizeClickText(string([]byte{0xff, 'o', 'k'}), 100); out != "ok" {
		t.Fatalf("invalid UTF-8: got %q", out)
	}
	if out := SanitizeClickText("abc", 0); out != "" {
		t.Fatalf("maxBytes=0: got %q", out)
	}
}

func TestNewValidation(t *testing.T) {
	ring, _ := hashing.NewRing([]string{"shard-0", "shard-1", "shard-2"}, 150)
	gen, _ := base62.NewGenerator([]byte(testKey))
	cache := newFakeCache()
	stores := map[string]Store{"shard-0": newFakeShard("shard-0"), "shard-1": newFakeShard("shard-1"), "shard-2": newFakeShard("shard-2")}
	if _, err := New(Config{}); err == nil {
		t.Error("New(empty config) succeeded")
	}
	if _, err := New(Config{Ring: ring, Shards: stores, Cache: cache}); err == nil {
		t.Error("New without generator succeeded")
	}
	if _, err := New(Config{Ring: ring, Shards: stores, Generator: gen}); err == nil {
		t.Error("New without cache succeeded")
	}
	missing := map[string]Store{"shard-0": newFakeShard("shard-0"), "shard-1": newFakeShard("shard-1")}
	if _, err := New(Config{Ring: ring, Shards: missing, Cache: cache, Generator: gen}); err == nil {
		t.Error("New with a missing shard succeeded")
	}
	if _, err := New(Config{Ring: ring, Shards: stores, Cache: cache, Generator: gen, CacheTTL: -1}); err == nil {
		t.Error("New with negative CacheTTL succeeded")
	}
	if _, err := New(Config{Ring: ring, Shards: stores, Cache: cache, Generator: gen, RangeSize: -1}); err == nil {
		t.Error("New with negative RangeSize succeeded")
	}
}
