package limiter

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"shortener/internal/breaker"
	"shortener/internal/httpx"
)

func mustMiddleware(t *testing.T, l *Limiter, cfg RouteConfig, next http.Handler) http.Handler {
	t.Helper()
	h, err := l.Middleware(cfg, next)
	if err != nil {
		t.Fatalf("Middleware: %v", err)
	}
	return h
}

func countingHandler(calls *int, status int, body string) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		*calls++
		w.WriteHeader(status)
		_, _ = w.Write([]byte(body))
	})
}

func newRequest(remoteAddr string) *http.Request {
	req := httptest.NewRequest(http.MethodGet, "http://api.test/abc1234", nil)
	req.RemoteAddr = remoteAddr
	return req
}

func TestMiddlewareValidation(t *testing.T) {
	runner := newFakeRunner()
	l, err := New(runner)
	if err != nil {
		t.Fatal(err)
	}
	next := http.HandlerFunc(func(http.ResponseWriter, *http.Request) {})
	if _, err := l.Middleware(RouteConfig{Route: "bad route"}, next); err == nil {
		t.Fatal("Middleware accepted an invalid config")
	}
	if _, err := l.Middleware(testTokenBucketConfig(), nil); err == nil {
		t.Fatal("Middleware accepted a nil next handler")
	}
	if len(runner.calls()) != 0 {
		t.Fatalf("Redis calls = %v; want none", runner.callNames())
	}
}

func TestMiddlewareAllowedPassesThroughWithHeaders(t *testing.T) {
	runner := newFakeRunner()
	runner.replyFn = func(string, []string, []any) (any, error) {
		return []any{int64(1), int64(198), testResetUnix, int64(0)}, nil
	}
	clk := newLimiterClock()
	l := newPreloadedLimiter(t, runner, WithBreakerConfig(deterministicBreaker(clk)), WithNow(clk.Now))
	calls := 0
	h := mustMiddleware(t, l, testTokenBucketConfig(), countingHandler(&calls, http.StatusOK, "redirected"))

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, newRequest("203.0.113.9:4567"))

	if rec.Code != http.StatusOK || rec.Body.String() != "redirected" || calls != 1 {
		t.Fatalf("response = %d %q, handler calls = %d; want 200 redirected once", rec.Code, rec.Body.String(), calls)
	}
	hdr := rec.Header()
	if got := hdr.Get("X-RateLimit-Limit"); got != "200" {
		t.Errorf("X-RateLimit-Limit = %q; want 200", got)
	}
	if got := hdr.Get("X-RateLimit-Remaining"); got != "198" {
		t.Errorf("X-RateLimit-Remaining = %q; want 198", got)
	}
	if got := hdr.Get("X-RateLimit-Reset"); got != strconv.FormatInt(testResetUnix, 10) {
		t.Errorf("X-RateLimit-Reset = %q; want %d", got, testResetUnix)
	}
	if got := hdr.Get("Retry-After"); got != "" {
		t.Errorf("Retry-After = %q on an allowed request; want empty", got)
	}
	// Default subject is the IP from RemoteAddr (no port).
	var evalsha *recordedCall
	for _, c := range runner.calls() {
		if c.name == "evalsha" {
			cc := c
			evalsha = &cc
		}
	}
	if evalsha == nil || len(evalsha.keys) != 1 || evalsha.keys[0] != "rl:{redirect:203.0.113.9}:tb" {
		t.Fatalf("evalsha call = %+v; want key rl:{redirect:203.0.113.9}:tb", evalsha)
	}
}

func TestMiddlewareRateLimitedReturns429JSON(t *testing.T) {
	runner := newFakeRunner()
	runner.replyFn = func(string, []string, []any) (any, error) {
		return []any{int64(0), int64(0), testResetUnix, int64(1500)}, nil
	}
	clk := newLimiterClock()
	l := newPreloadedLimiter(t, runner, WithBreakerConfig(deterministicBreaker(clk)), WithNow(clk.Now))
	calls := 0
	// The handler writes a header that must not appear: it is never called.
	next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		w.Header().Set("X-Handler-Ran", "yes")
		w.WriteHeader(http.StatusOK)
	})
	h := mustMiddleware(t, l, testSlidingWindowConfig(), next)

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "http://api.test/api/v1/shorten", nil)
	req.RemoteAddr = "203.0.113.9:4567"
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("status = %d; want 429", rec.Code)
	}
	if calls != 0 {
		t.Fatalf("next handler ran %d times; want 0", calls)
	}
	hdr := rec.Header()
	if got := hdr.Get("X-RateLimit-Limit"); got != "20" {
		t.Errorf("X-RateLimit-Limit = %q; want 20", got)
	}
	if got := hdr.Get("X-RateLimit-Remaining"); got != "0" {
		t.Errorf("X-RateLimit-Remaining = %q; want 0", got)
	}
	if got := hdr.Get("X-RateLimit-Reset"); got != strconv.FormatInt(testResetUnix, 10) {
		t.Errorf("X-RateLimit-Reset = %q; want %d", got, testResetUnix)
	}
	if got := hdr.Get("Retry-After"); got != "2" {
		t.Errorf("Retry-After = %q; want 2 (ceil of 1.5s)", got)
	}
	if got := hdr.Get("X-Handler-Ran"); got != "" {
		t.Errorf("next handler header leaked: %q", got)
	}
	if ct := hdr.Get("Content-Type"); ct != "application/json; charset=utf-8" {
		t.Errorf("Content-Type = %q", ct)
	}
	var body httpx.ErrorBody
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("body is not JSON: %v (%q)", err, rec.Body.String())
	}
	if body.Error.Code != "rate_limited" || body.Error.Message == "" {
		t.Fatalf("error body = %+v", body)
	}
}

func TestMiddlewareRetryAfterRoundsUpAndMinimumOneSecond(t *testing.T) {
	for _, tc := range []struct {
		retryMS int64
		want    string
	}{
		{1, "1"},
		{1000, "1"},
		{1001, "2"},
		{2500, "3"},
	} {
		runner := newFakeRunner()
		ms := tc.retryMS
		runner.replyFn = func(string, []string, []any) (any, error) {
			return []any{int64(0), int64(0), testResetUnix, ms}, nil
		}
		clk := newLimiterClock()
		l := newPreloadedLimiter(t, runner, WithBreakerConfig(deterministicBreaker(clk)), WithNow(clk.Now))
		calls := 0
		h := mustMiddleware(t, l, testTokenBucketConfig(), countingHandler(&calls, http.StatusOK, "x"))
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, newRequest("203.0.113.9:1"))
		if rec.Code != http.StatusTooManyRequests {
			t.Fatalf("retry %dms: status = %d; want 429", tc.retryMS, rec.Code)
		}
		if got := rec.Header().Get("Retry-After"); got != tc.want {
			t.Fatalf("retry %dms: Retry-After = %q; want %q", tc.retryMS, got, tc.want)
		}
	}
}

func TestMiddlewareFailOpenAllowsWhenRedisUnavailable(t *testing.T) {
	runner := newFakeRunner()
	runner.evalShaHook = func(context.Context, string, []string, []any) (any, error) {
		return nil, errors.New("dial tcp: connection refused")
	}
	clk := newLimiterClock()
	l := newPreloadedLimiter(t, runner, WithBreakerConfig(deterministicBreaker(clk)), WithNow(clk.Now))
	calls := 0
	h := mustMiddleware(t, l, testTokenBucketConfig(), countingHandler(&calls, http.StatusOK, "ok"))

	wantReset := strconv.FormatInt(clk.Now().Add(time.Second).Unix(), 10)
	for i := 0; i < 7; i++ {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, newRequest("203.0.113.9:1"))
		if rec.Code != http.StatusOK || rec.Body.String() != "ok" {
			t.Fatalf("request %d: response = %d %q; want 200 ok", i, rec.Code, rec.Body.String())
		}
		hdr := rec.Header()
		if hdr.Get("X-RateLimit-Limit") != "200" || hdr.Get("X-RateLimit-Remaining") != "200" || hdr.Get("X-RateLimit-Reset") != wantReset {
			t.Fatalf("request %d: rate headers = limit %q remaining %q reset %q", i,
				hdr.Get("X-RateLimit-Limit"), hdr.Get("X-RateLimit-Remaining"), hdr.Get("X-RateLimit-Reset"))
		}
		if hdr.Get("Retry-After") != "" {
			t.Fatalf("request %d: Retry-After = %q on fail_open pass-through; want empty", i, hdr.Get("Retry-After"))
		}
	}
	if calls != 7 {
		t.Fatalf("handler calls = %d; want 7", calls)
	}
	if got := l.BreakerState(); got != breaker.Open {
		t.Fatalf("breaker state = %v; want open after 5 failures", got)
	}
}

func TestMiddlewareFailClosedReturns503WhenRedisUnavailable(t *testing.T) {
	runner := newFakeRunner()
	runner.evalShaHook = func(context.Context, string, []string, []any) (any, error) {
		return nil, errors.New("i/o timeout")
	}
	clk := newLimiterClock()
	cfg := breaker.Config{Now: clk.Now, Rand: func() float64 { return 0.5 }, BaseBackoff: 3 * time.Second}
	l := newPreloadedLimiter(t, runner, WithBreakerConfig(cfg), WithNow(clk.Now))
	calls := 0
	h := mustMiddleware(t, l, testSlidingWindowConfig(), countingHandler(&calls, http.StatusOK, "should not run"))
	req := func() *http.Request {
		r := httptest.NewRequest(http.MethodPost, "http://api.test/api/v1/shorten", nil)
		r.RemoteAddr = "203.0.113.9:1"
		return r
	}

	// First failure: breaker still closed, Retry-After falls back to 1 second.
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req())
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("first failure: status = %d; want 503", rec.Code)
	}
	hdr := rec.Header()
	if hdr.Get("X-RateLimit-Limit") != "20" || hdr.Get("X-RateLimit-Remaining") != "0" {
		t.Fatalf("degraded headers: limit %q remaining %q", hdr.Get("X-RateLimit-Limit"), hdr.Get("X-RateLimit-Remaining"))
	}
	if hdr.Get("X-RateLimit-Reset") == "" {
		t.Fatal("X-RateLimit-Reset missing on 503")
	}
	if got := hdr.Get("Retry-After"); got != "1" {
		t.Fatalf("Retry-After = %q; want 1", got)
	}
	var body httpx.ErrorBody
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("503 body is not JSON: %v (%q)", err, rec.Body.String())
	}
	if body.Error.Code != "rate_limiter_unavailable" {
		t.Fatalf("error code = %q; want rate_limiter_unavailable", body.Error.Code)
	}
	// No internals leak into the response.
	for _, secret := range []string{"i/o timeout", "redis", "goroutine", "dial"} {
		if strings.Contains(strings.ToLower(rec.Body.String()), secret) {
			t.Fatalf("503 body leaks internals (%q): %s", secret, rec.Body.String())
		}
	}

	// Failures 2..5 still hit Redis (breaker closed); the fifth opens it.
	for i := 2; i <= 5; i++ {
		r := httptest.NewRecorder()
		h.ServeHTTP(r, req())
		if r.Code != http.StatusServiceUnavailable {
			t.Fatalf("failure %d: status = %d; want 503", i, r.Code)
		}
	}
	if got := l.BreakerState(); got != breaker.Open {
		t.Fatalf("breaker state = %v; want open", got)
	}

	// While open: fast 503 with Retry-After derived from the 3s backoff, no Redis call.
	callsBefore := len(runner.calls())
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req())
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("open-breaker status = %d; want 503", rec.Code)
	}
	if got := rec.Header().Get("Retry-After"); got != "3" {
		t.Fatalf("open-breaker Retry-After = %q; want 3", got)
	}
	if len(runner.calls()) != callsBefore {
		t.Fatal("Redis was called while the breaker was open")
	}
	if calls != 0 {
		t.Fatalf("shorten handler ran %d times; want 0", calls)
	}
}

func TestMiddlewarePerRoutePolicyIsolation(t *testing.T) {
	runner := newFakeRunner()
	runner.evalShaHook = func(context.Context, string, []string, []any) (any, error) {
		return nil, errors.New("connection reset by peer")
	}
	clk := newLimiterClock()
	var degradedRoutes []string
	l := newPreloadedLimiter(t, runner,
		WithBreakerConfig(deterministicBreaker(clk)),
		WithNow(clk.Now),
		WithObserver(Observer{OnDegraded: func(c RouteConfig) { degradedRoutes = append(degradedRoutes, c.Route) }}),
	)
	getCalls, postCalls := 0, 0
	getH := mustMiddleware(t, l, testTokenBucketConfig(), countingHandler(&getCalls, http.StatusFound, ""))
	postH := mustMiddleware(t, l, testSlidingWindowConfig(), countingHandler(&postCalls, http.StatusCreated, ""))

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "http://api.test/abc1234", nil)
	req.RemoteAddr = "203.0.113.9:1"
	getH.ServeHTTP(rec, req)
	if rec.Code != http.StatusFound || getCalls != 1 {
		t.Fatalf("GET redirect under Redis outage = %d (handler calls %d); want 302 pass-through (fail_open)", rec.Code, getCalls)
	}

	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodPost, "http://api.test/api/v1/shorten", nil)
	req.RemoteAddr = "203.0.113.9:1"
	postH.ServeHTTP(rec, req)
	if rec.Code != http.StatusServiceUnavailable || postCalls != 0 {
		t.Fatalf("POST shorten under Redis outage = %d (handler calls %d); want 503 rejected (fail_closed)", rec.Code, postCalls)
	}

	if len(degradedRoutes) != 2 || degradedRoutes[0] != "redirect" || degradedRoutes[1] != "shorten" {
		t.Fatalf("degraded observer routes = %v; want [redirect shorten]", degradedRoutes)
	}
}

func TestMiddlewareCustomSubjectFuncAndFallbacks(t *testing.T) {
	newLimiter := func(t *testing.T, fn SubjectFunc) (*Limiter, *fakeRunner) {
		t.Helper()
		runner := newFakeRunner()
		clk := newLimiterClock()
		opts := []Option{WithBreakerConfig(deterministicBreaker(clk)), WithNow(clk.Now)}
		if fn != nil {
			opts = append(opts, WithSubjectFunc(fn))
		}
		l, err := New(runner, opts...)
		if err != nil {
			t.Fatal(err)
		}
		if err := l.Preload(context.Background()); err != nil {
			t.Fatal(err)
		}
		return l, runner
	}
	lastEvalShaKey := func(t *testing.T, runner *fakeRunner) string {
		t.Helper()
		for i := len(runner.calls()) - 1; i >= 0; i-- {
			if runner.calls()[i].name == "evalsha" {
				return runner.calls()[i].keys[0]
			}
		}
		t.Fatal("no evalsha call recorded")
		return ""
	}

	t.Run("custom subject from header", func(t *testing.T) {
		l, runner := newLimiter(t, func(r *http.Request) string {
			if v := r.Header.Get("X-Real-IP"); v != "" {
				return v
			}
			return "fallback"
		})
		h := mustMiddleware(t, l, testTokenBucketConfig(), http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusNoContent)
		}))
		req := httptest.NewRequest(http.MethodGet, "http://api.test/abc1234", nil)
		req.RemoteAddr = "10.0.0.1:9999"
		req.Header.Set("X-Real-IP", "198.51.100.23")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusNoContent {
			t.Fatalf("status = %d; want 204", rec.Code)
		}
		if got := lastEvalShaKey(t, runner); got != "rl:{redirect:198.51.100.23}:tb" {
			t.Fatalf("key = %q; want custom subject 198.51.100.23", got)
		}
	})

	t.Run("remote addr without port", func(t *testing.T) {
		l, runner := newLimiter(t, nil)
		h := mustMiddleware(t, l, testTokenBucketConfig(), http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusNoContent)
		}))
		h.ServeHTTP(httptest.NewRecorder(), newRequest("192.0.2.77"))
		if got := lastEvalShaKey(t, runner); got != "rl:{redirect:192.0.2.77}:tb" {
			t.Fatalf("key = %q; want rl:{redirect:192.0.2.77}:tb", got)
		}
	})

	t.Run("empty remote addr uses unknown subject", func(t *testing.T) {
		l, runner := newLimiter(t, nil)
		h := mustMiddleware(t, l, testTokenBucketConfig(), http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusNoContent)
		}))
		h.ServeHTTP(httptest.NewRecorder(), newRequest(""))
		if got := lastEvalShaKey(t, runner); got != "rl:{redirect:unknown}:tb" {
			t.Fatalf("key = %q; want rl:{redirect:unknown}:tb", got)
		}
	})
}

func TestCeilSeconds(t *testing.T) {
	for _, tc := range []struct {
		d    time.Duration
		want int64
	}{
		{0, 1},
		{-5 * time.Second, 1},
		{time.Millisecond, 1},
		{time.Second, 1},
		{time.Second + time.Nanosecond, 2},
		{1500 * time.Millisecond, 2},
		{2500 * time.Millisecond, 3},
	} {
		if got := ceilSeconds(tc.d); got != tc.want {
			t.Errorf("ceilSeconds(%v) = %d; want %d", tc.d, got, tc.want)
		}
	}
}
