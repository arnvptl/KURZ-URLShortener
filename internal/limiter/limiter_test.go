package limiter

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"shortener/internal/breaker"
)

const testResetUnix = int64(1767225600)

type limiterClock struct {
	mu  sync.Mutex
	now time.Time
}

func newLimiterClock() *limiterClock {
	return &limiterClock{now: time.Unix(1767225600, 0).UTC()}
}

func (c *limiterClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *limiterClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	c.mu.Unlock()
}

// deterministicBreaker returns a breaker config with no jitter and a fake clock.
func deterministicBreaker(clk *limiterClock) breaker.Config {
	return breaker.Config{Now: clk.Now, Rand: func() float64 { return 0.5 }}
}

func testTokenBucketConfig() RouteConfig {
	return RouteConfig{
		Route:         "redirect",
		Algorithm:     AlgorithmTokenBucket,
		FailurePolicy: FailOpen,
		Burst:         200,
		RefillRate:    100,
	}
}

func testSlidingWindowConfig() RouteConfig {
	return RouteConfig{
		Route:         "shorten",
		Algorithm:     AlgorithmSlidingWindowCounter,
		FailurePolicy: FailClosed,
		Limit:         20,
		Window:        time.Minute,
	}
}

func newPreloadedLimiter(t *testing.T, runner *fakeRunner, opts ...Option) *Limiter {
	t.Helper()
	l, err := New(runner, opts...)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := l.Preload(context.Background()); err != nil {
		t.Fatalf("Preload: %v", err)
	}
	return l
}

func TestAllowTokenBucketSuccess(t *testing.T) {
	runner := newFakeRunner()
	runner.replyFn = func(name string, keys []string, args []any) (any, error) {
		return []any{int64(1), int64(199), testResetUnix, int64(0)}, nil
	}
	clk := newLimiterClock()
	var limited, degraded int
	l := newPreloadedLimiter(t, runner,
		WithBreakerConfig(deterministicBreaker(clk)),
		WithNow(clk.Now),
		WithObserver(Observer{
			OnRateLimited: func(RouteConfig) { limited++ },
			OnDegraded:    func(RouteConfig) { degraded++ },
		}),
	)
	cfg := testTokenBucketConfig()

	d, err := l.Allow(context.Background(), cfg, "203.0.113.7")
	if err != nil {
		t.Fatalf("Allow: %v", err)
	}
	if d.Outcome != OutcomeAllowed || !d.Allowed() || d.Degraded() {
		t.Fatalf("outcome = %q; want allowed", d.Outcome)
	}
	if d.Limit != 200 || d.Remaining != 199 || d.RetryAfter != 0 {
		t.Fatalf("decision = %+v", d)
	}
	if got := d.Reset.Unix(); got != testResetUnix {
		t.Fatalf("Reset = %d; want %d", got, testResetUnix)
	}
	if d.BreakerState != breaker.Closed {
		t.Fatalf("BreakerState = %v; want closed", d.BreakerState)
	}
	if limited != 0 || degraded != 0 {
		t.Fatalf("observer calls: limited=%d degraded=%d; want 0/0", limited, degraded)
	}

	calls := runner.calls()
	if len(calls) != 3 || calls[0].name != "scriptload" || calls[1].name != "scriptload" || calls[2].name != "evalsha" {
		t.Fatalf("calls = %v; want [scriptload scriptload evalsha]", runner.callNames())
	}
	last := calls[2]
	if last.sha != l.scripts.tokenBucket.sha {
		t.Fatalf("evalsha sha = %q; want token bucket sha", last.sha)
	}
	if len(last.keys) != 1 || last.keys[0] != "rl:{redirect:203.0.113.7}:tb" {
		t.Fatalf("keys = %v", last.keys)
	}
	if len(last.args) != 3 || last.args[0] != 200 || last.args[1] != 100.0 || last.args[2] != 1 {
		t.Fatalf("args = %#v; want [200 100 1]", last.args)
	}
}

func TestAllowSlidingWindowRateLimited(t *testing.T) {
	runner := newFakeRunner()
	runner.replyFn = func(name string, keys []string, args []any) (any, error) {
		return []any{int64(0), int64(0), testResetUnix, int64(1500)}, nil
	}
	clk := newLimiterClock()
	var limitedCfg []RouteConfig
	var degraded int
	l := newPreloadedLimiter(t, runner,
		WithBreakerConfig(deterministicBreaker(clk)),
		WithNow(clk.Now),
		WithObserver(Observer{
			OnRateLimited: func(c RouteConfig) { limitedCfg = append(limitedCfg, c) },
			OnDegraded:    func(RouteConfig) { degraded++ },
		}),
	)
	cfg := testSlidingWindowConfig()

	d, err := l.Allow(context.Background(), cfg, "203.0.113.7")
	if err != nil {
		t.Fatalf("Allow: %v", err)
	}
	if d.Outcome != OutcomeRateLimited || d.Allowed() || d.Degraded() {
		t.Fatalf("outcome = %q; want rate_limited", d.Outcome)
	}
	if d.Limit != 20 || d.Remaining != 0 || d.RetryAfter != 1500*time.Millisecond {
		t.Fatalf("decision = %+v", d)
	}
	if d.Reset.Unix() != testResetUnix {
		t.Fatalf("Reset = %d; want %d", d.Reset.Unix(), testResetUnix)
	}
	if len(limitedCfg) != 1 || limitedCfg[0] != cfg || degraded != 0 {
		t.Fatalf("observer: limited=%v degraded=%d; want one rate-limited callback", limitedCfg, degraded)
	}

	var evalsha *recordedCall
	for _, c := range runner.calls() {
		if c.name == "evalsha" {
			cc := c
			evalsha = &cc
		}
	}
	if evalsha == nil {
		t.Fatalf("no EVALSHA call recorded: %v", runner.callNames())
	}
	if len(evalsha.keys) != 1 || evalsha.keys[0] != "rl:{shorten:203.0.113.7}:sw" {
		t.Fatalf("keys = %v", evalsha.keys)
	}
	if len(evalsha.args) != 3 || evalsha.args[0] != int64(60000) || evalsha.args[1] != 20 || evalsha.args[2] != 1 {
		t.Fatalf("args = %#v; want [60000 20 1]", evalsha.args)
	}
}

func TestAllowFallsBackAfterSimulatedScriptFlush(t *testing.T) {
	runner := newFakeRunner()
	clk := newLimiterClock()
	l := newPreloadedLimiter(t, runner, WithBreakerConfig(deterministicBreaker(clk)), WithNow(clk.Now))
	cfg := testTokenBucketConfig()

	if d, err := l.Allow(context.Background(), cfg, "198.51.100.1"); err != nil || d.Outcome != OutcomeAllowed {
		t.Fatalf("first Allow = %+v, %v; want allowed", d, err)
	}
	runner.flushScripts() // emulate Redis SCRIPT FLUSH / restart
	if d, err := l.Allow(context.Background(), cfg, "198.51.100.1"); err != nil || d.Outcome != OutcomeAllowed {
		t.Fatalf("Allow after flush = %+v, %v; want allowed via EVAL fallback", d, err)
	}
	// EVAL re-cached the script, so the third call is EVALSHA again.
	if _, err := l.Allow(context.Background(), cfg, "198.51.100.1"); err != nil {
		t.Fatalf("third Allow: %v", err)
	}
	names := runner.callNames()
	want := []string{"scriptload", "scriptload", "evalsha", "evalsha", "eval", "evalsha"}
	if len(names) != len(want) {
		t.Fatalf("calls = %v; want %v", names, want)
	}
	for i := range want {
		if names[i] != want[i] {
			t.Fatalf("calls = %v; want %v", names, want)
		}
	}
	if got := l.BreakerState(); got != breaker.Closed {
		t.Fatalf("breaker state = %v; want closed (NOSCRIPT is not an outage)", got)
	}
}

func TestFailOpenDegradesOnRedisErrorAndThenFailsFast(t *testing.T) {
	redisErr := errors.New("dial tcp 127.0.0.1:6379: connectex: connection refused")
	runner := newFakeRunner()
	runner.evalShaHook = func(context.Context, string, []string, []any) (any, error) {
		return nil, redisErr
	}
	clk := newLimiterClock()
	var limited, degraded int
	l := newPreloadedLimiter(t, runner,
		WithBreakerConfig(deterministicBreaker(clk)),
		WithNow(clk.Now),
		WithObserver(Observer{
			OnRateLimited: func(RouteConfig) { limited++ },
			OnDegraded:    func(RouteConfig) { degraded++ },
		}),
	)
	cfg := testTokenBucketConfig()
	now := clk.Now()

	for i := 1; i <= 5; i++ {
		d, err := l.Allow(context.Background(), cfg, "203.0.113.7")
		if err != nil {
			t.Fatalf("failure %d: unexpected error %v", i, err)
		}
		if d.Outcome != OutcomeDegradedAllowed || !d.Allowed() || !d.Degraded() {
			t.Fatalf("failure %d: outcome = %q; want degraded_allowed", i, d.Outcome)
		}
		if d.Limit != 200 || d.Remaining != 200 || d.RetryAfter != 0 {
			t.Fatalf("failure %d: decision = %+v", i, d)
		}
		if !d.Reset.Equal(now.Add(time.Second)) {
			t.Fatalf("failure %d: Reset = %v; want %v", i, d.Reset, now.Add(time.Second))
		}
		wantState := breaker.Closed
		if i == 5 {
			wantState = breaker.Open
		}
		if d.BreakerState != wantState || l.BreakerState() != wantState {
			t.Fatalf("failure %d: breaker state = %v/%v; want %v", i, d.BreakerState, l.BreakerState(), wantState)
		}
	}

	// While open, requests are admitted without touching Redis at all.
	callsBefore := len(runner.calls())
	for i := 0; i < 10; i++ {
		d, err := l.Allow(context.Background(), cfg, "203.0.113.7")
		if err != nil || d.Outcome != OutcomeDegradedAllowed || d.BreakerState != breaker.Open {
			t.Fatalf("open-breaker request %d: decision = %+v, err = %v", i, d, err)
		}
	}
	if callsAfter := len(runner.calls()); callsAfter != callsBefore {
		t.Fatalf("Redis was called %d times while the breaker was open; want 0", callsAfter-callsBefore)
	}
	if limited != 0 || degraded != 15 {
		t.Fatalf("observer: limited=%d degraded=%d; want 0/15", limited, degraded)
	}
	for _, c := range runner.calls() {
		if c.name == "eval" {
			t.Fatal("EVAL fallback ran for a non-NOSCRIPT connection error")
		}
	}
}

func TestFailOpenRecoversThroughHalfOpenProbe(t *testing.T) {
	runner := newFakeRunner()
	failing := true
	runner.evalShaHook = func(ctx context.Context, sha string, keys []string, args []any) (any, error) {
		if failing {
			return nil, errors.New("i/o timeout")
		}
		return []any{int64(1), int64(199), testResetUnix, int64(0)}, nil
	}
	clk := newLimiterClock()
	l := newPreloadedLimiter(t, runner, WithBreakerConfig(deterministicBreaker(clk)), WithNow(clk.Now))
	cfg := testTokenBucketConfig()

	for i := 0; i < 5; i++ {
		if _, err := l.Allow(context.Background(), cfg, "203.0.113.7"); err != nil {
			t.Fatal(err)
		}
	}
	if got := l.BreakerState(); got != breaker.Open {
		t.Fatalf("breaker state = %v; want open", got)
	}

	// Before the backoff elapses the probe is refused and Redis is not called.
	clk.Advance(249 * time.Millisecond)
	callsBefore := len(runner.calls())
	if d, _ := l.Allow(context.Background(), cfg, "203.0.113.7"); d.Outcome != OutcomeDegradedAllowed || d.BreakerState != breaker.Open {
		t.Fatalf("decision before backoff = %+v", d)
	}
	if len(runner.calls()) != callsBefore {
		t.Fatal("Redis was called before the backoff elapsed")
	}

	// At the deadline the breaker permits one probe. Redis has recovered.
	failing = false
	clk.Advance(time.Millisecond)
	d, err := l.Allow(context.Background(), cfg, "203.0.113.7")
	if err != nil {
		t.Fatalf("probe: %v", err)
	}
	if d.Outcome != OutcomeAllowed || d.BreakerState != breaker.Closed || d.Remaining != 199 {
		t.Fatalf("probe decision = %+v; want allowed and closed", d)
	}
	if len(runner.calls()) != callsBefore+1 {
		t.Fatalf("probe made %d Redis calls; want 1", len(runner.calls())-callsBefore)
	}
	if got := l.BreakerState(); got != breaker.Closed {
		t.Fatalf("breaker state after probe = %v; want closed", got)
	}
}

func TestFailClosedDegradesWithRetryAfter(t *testing.T) {
	runner := newFakeRunner()
	runner.evalShaHook = func(context.Context, string, []string, []any) (any, error) {
		return nil, errors.New("i/o timeout")
	}
	clk := newLimiterClock()
	var degraded int
	l := newPreloadedLimiter(t, runner,
		WithBreakerConfig(deterministicBreaker(clk)),
		WithNow(clk.Now),
		WithObserver(Observer{OnDegraded: func(RouteConfig) { degraded++ }}),
	)
	cfg := testSlidingWindowConfig() // fail_closed

	for i := 1; i <= 4; i++ {
		d, err := l.Allow(context.Background(), cfg, "203.0.113.7")
		if err != nil {
			t.Fatalf("failure %d: %v", i, err)
		}
		if d.Outcome != OutcomeDegradedDenied || d.Allowed() || !d.Degraded() {
			t.Fatalf("failure %d: outcome = %q; want degraded_denied", i, d.Outcome)
		}
		if d.Limit != 20 || d.Remaining != 0 || d.RetryAfter != 0 || d.BreakerState != breaker.Closed {
			t.Fatalf("failure %d: decision = %+v", i, d)
		}
	}

	// Fifth consecutive failure opens the breaker; Retry-After reflects backoff.
	d, err := l.Allow(context.Background(), cfg, "203.0.113.7")
	if err != nil {
		t.Fatal(err)
	}
	if d.Outcome != OutcomeDegradedDenied || d.BreakerState != breaker.Open || d.RetryAfter != 250*time.Millisecond {
		t.Fatalf("fifth decision = %+v; want degraded_denied, open, retry 250ms", d)
	}
	if !d.Reset.Equal(clk.Now().Add(250 * time.Millisecond)) {
		t.Fatalf("Reset = %v; want now+250ms", d.Reset)
	}

	// While open, no Redis call is made and RetryAfter counts down.
	clk.Advance(100 * time.Millisecond)
	callsBefore := len(runner.calls())
	d, err = l.Allow(context.Background(), cfg, "203.0.113.7")
	if err != nil {
		t.Fatal(err)
	}
	if d.Outcome != OutcomeDegradedDenied || d.RetryAfter != 150*time.Millisecond || d.BreakerState != breaker.Open {
		t.Fatalf("open decision = %+v; want retry 150ms", d)
	}
	if len(runner.calls()) != callsBefore {
		t.Fatal("Redis was called while the breaker was open")
	}
	if degraded != 6 {
		t.Fatalf("degraded observer calls = %d; want 6", degraded)
	}
}

func TestSlowReplyOver50msIsTreatedAsTimeout(t *testing.T) {
	runner := newFakeRunner()
	const delay = 70 * time.Millisecond
	// This hook deliberately ignores ctx and returns a valid-looking reply
	// after 70ms, proving the elapsed-time guard works even for a misbehaving
	// runner that does not honour deadlines.
	runner.evalShaHook = func(context.Context, string, []string, []any) (any, error) {
		time.Sleep(delay)
		return []any{int64(1), int64(199), testResetUnix, int64(0)}, nil
	}
	clk := newLimiterClock()
	l := newPreloadedLimiter(t, runner, WithBreakerConfig(deterministicBreaker(clk)), WithNow(clk.Now))
	cfg := testTokenBucketConfig()

	start := time.Now()
	d, err := l.Allow(context.Background(), cfg, "203.0.113.7")
	elapsed := time.Since(start)
	if err != nil {
		t.Fatalf("Allow: %v", err)
	}
	if elapsed < delay {
		t.Fatalf("elapsed = %v; test hook did not actually delay", elapsed)
	}
	if d.Outcome != OutcomeDegradedAllowed || !d.Degraded() {
		t.Fatalf("outcome = %q; want degraded_allowed for a >50ms reply", d.Outcome)
	}
	if got := l.BreakerState(); got != breaker.Closed {
		t.Fatalf("breaker state after 1 slow call = %v; want closed", got)
	}
	for i := 0; i < 4; i++ {
		if _, err := l.Allow(context.Background(), cfg, "203.0.113.7"); err != nil {
			t.Fatal(err)
		}
	}
	if got := l.BreakerState(); got != breaker.Open {
		t.Fatalf("breaker state after 5 slow calls = %v; want open", got)
	}
}

func TestRespectsContextDeadlineAt50ms(t *testing.T) {
	runner := newFakeRunner()
	runner.evalShaHook = func(ctx context.Context, _ string, _ []string, _ []any) (any, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	clk := newLimiterClock()
	l := newPreloadedLimiter(t, runner, WithBreakerConfig(deterministicBreaker(clk)), WithNow(clk.Now))

	start := time.Now()
	d, err := l.Allow(context.Background(), testTokenBucketConfig(), "203.0.113.7")
	elapsed := time.Since(start)
	if err != nil {
		t.Fatalf("Allow: %v", err)
	}
	if elapsed < 45*time.Millisecond || elapsed > 500*time.Millisecond {
		t.Fatalf("Allow returned after %v; want about 50ms", elapsed)
	}
	if d.Outcome != OutcomeDegradedAllowed {
		t.Fatalf("outcome = %q; want degraded_allowed", d.Outcome)
	}
}

func TestCallerCancellationDoesNotTripBreaker(t *testing.T) {
	runner := newFakeRunner()
	runner.evalShaHook = func(ctx context.Context, _ string, _ []string, _ []any) (any, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	clk := newLimiterClock()
	var degraded int
	l := newPreloadedLimiter(t, runner,
		WithBreakerConfig(deterministicBreaker(clk)),
		WithNow(clk.Now),
		WithObserver(Observer{OnDegraded: func(RouteConfig) { degraded++ }}),
	)
	cfg := testTokenBucketConfig()

	for i := 0; i < 7; i++ {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		d, err := l.Allow(ctx, cfg, "203.0.113.7")
		if err != nil {
			t.Fatalf("canceled call %d: %v", i, err)
		}
		if d.Outcome != OutcomeDegradedAllowed {
			t.Fatalf("canceled call %d: outcome = %q; want degraded_allowed (fail_open)", i, d.Outcome)
		}
		if got := l.BreakerState(); got != breaker.Closed {
			t.Fatalf("canceled call %d opened the breaker (state %v)", i, got)
		}
	}
	if degraded != 0 {
		t.Fatalf("degraded observer called %d times for canceled requests; want 0", degraded)
	}

	// A canceled fail-closed call degrades to denied without tripping the breaker.
	runner.evalShaHook = nil
	if d, _ := l.Allow(context.Background(), testSlidingWindowConfig(), "203.0.113.7"); d.Outcome != OutcomeAllowed {
		t.Fatalf("healthy fail_closed call = %+v; want allowed", d)
	}
}

func TestCanceledHalfOpenProbeReleasesProbeWithoutPenalty(t *testing.T) {
	runner := newFakeRunner()
	runner.evalShaHook = func(ctx context.Context, _ string, _ []string, _ []any) (any, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	clk := newLimiterClock()
	l := newPreloadedLimiter(t, runner, WithBreakerConfig(deterministicBreaker(clk)), WithNow(clk.Now))
	cfg := testTokenBucketConfig()

	for i := 0; i < 5; i++ {
		if _, err := l.Allow(context.Background(), cfg, "203.0.113.7"); err != nil {
			t.Fatal(err)
		}
	}
	if got := l.BreakerState(); got != breaker.Open {
		t.Fatalf("breaker state = %v; want open", got)
	}
	clk.Advance(250 * time.Millisecond)

	// The half-open probe is abandoned by the caller.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if d, _ := l.Allow(ctx, cfg, "203.0.113.7"); d.Outcome != OutcomeDegradedAllowed || d.BreakerState != breaker.HalfOpen {
		t.Fatalf("canceled probe decision = %+v; want degraded_allowed in half_open", d)
	}
	if got := l.BreakerState(); got != breaker.HalfOpen {
		t.Fatalf("breaker state after canceled probe = %v; want half_open (probe released)", got)
	}

	// The next caller can probe immediately and recovers the breaker.
	runner.evalShaHook = nil
	d, err := l.Allow(context.Background(), cfg, "203.0.113.7")
	if err != nil {
		t.Fatal(err)
	}
	if d.Outcome != OutcomeAllowed || d.BreakerState != breaker.Closed {
		t.Fatalf("recovery probe decision = %+v; want allowed and closed", d)
	}
}

func TestMalformedRepliesAreTreatedAsFailures(t *testing.T) {
	badReplies := map[string]any{
		"nil reply":             nil,
		"not an array":          "OK",
		"short array":           []any{int64(1), int64(0), testResetUnix},
		"long array":            []any{int64(1), int64(0), testResetUnix, int64(0), int64(0)},
		"string number":         []any{"1", int64(0), testResetUnix, int64(0)},
		"bool allowed":          []any{true, int64(0), testResetUnix, int64(0)},
		"allowed out of range":  []any{int64(2), int64(0), testResetUnix, int64(0)},
		"negative remaining":    []any{int64(1), int64(-1), testResetUnix, int64(0)},
		"zero reset":            []any{int64(1), int64(0), int64(0), int64(0)},
		"negative reset":        []any{int64(1), int64(0), int64(-5), int64(0)},
		"negative retry":        []any{int64(0), int64(0), testResetUnix, int64(-1)},
		"remaining not integer": []any{int64(1), 1.5, testResetUnix, int64(0)},
	}
	for name, reply := range badReplies {
		t.Run(name, func(t *testing.T) {
			runner := newFakeRunner()
			runner.replyFn = func(string, []string, []any) (any, error) { return reply, nil }
			clk := newLimiterClock()
			l := newPreloadedLimiter(t, runner, WithBreakerConfig(deterministicBreaker(clk)), WithNow(clk.Now))
			d, err := l.Allow(context.Background(), testTokenBucketConfig(), "203.0.113.7")
			if err != nil {
				t.Fatalf("Allow returned error for malformed reply: %v", err)
			}
			if d.Outcome != OutcomeDegradedAllowed || !d.Degraded() {
				t.Fatalf("outcome = %q for reply %#v; want degraded_allowed", d.Outcome, reply)
			}
			for i := 0; i < 4; i++ {
				if _, err := l.Allow(context.Background(), testTokenBucketConfig(), "203.0.113.7"); err != nil {
					t.Fatal(err)
				}
			}
			if got := l.BreakerState(); got != breaker.Open {
				t.Fatalf("breaker state after 5 malformed replies = %v; want open", got)
			}
		})
	}
}

func TestAllowRejectsInvalidConfigWithoutCallingRedis(t *testing.T) {
	runner := newFakeRunner()
	l, err := New(runner)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	bad := RouteConfig{Route: "redirect", Algorithm: AlgorithmTokenBucket, FailurePolicy: FailOpen}
	if _, err := l.Allow(context.Background(), bad, "1.2.3.4"); err == nil {
		t.Fatal("Allow accepted an invalid config")
	}
	if len(runner.calls()) != 0 {
		t.Fatalf("Redis calls = %v; want none for an invalid config", runner.callNames())
	}
}

func TestPreloadFailureStillAllowsRequestsViaEvalFallback(t *testing.T) {
	runner := newFakeRunner()
	runner.loadHook = func(context.Context, string) (string, error) {
		return "", errors.New("LOADING Redis is loading the dataset in memory")
	}
	clk := newLimiterClock()
	l, err := New(runner, WithBreakerConfig(deterministicBreaker(clk)), WithNow(clk.Now))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := l.Preload(context.Background()); err == nil {
		t.Fatal("Preload succeeded; want error")
	}

	d, err := l.Allow(context.Background(), testTokenBucketConfig(), "203.0.113.7")
	if err != nil {
		t.Fatalf("Allow: %v", err)
	}
	if d.Outcome != OutcomeAllowed {
		t.Fatalf("outcome = %q; want allowed through EVAL fallback", d.Outcome)
	}
	if got := runner.callNames(); len(got) != 3 || got[0] != "scriptload" || got[1] != "evalsha" || got[2] != "eval" {
		t.Fatalf("calls = %v; want [scriptload evalsha eval]", got)
	}
	if _, err := l.Allow(context.Background(), testTokenBucketConfig(), "203.0.113.7"); err != nil {
		t.Fatalf("second Allow: %v", err)
	}
	got := runner.callNames()
	if got[len(got)-1] != "evalsha" {
		t.Fatalf("calls after EVAL fallback = %v; want EVALSHA again", got)
	}
	if l.BreakerState() != breaker.Closed {
		t.Fatalf("breaker state = %v; want closed", l.BreakerState())
	}
}

func TestBreakerLogsOnlyStateTransitions(t *testing.T) {
	var buf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
	runner := newFakeRunner()
	runner.evalShaHook = func(context.Context, string, []string, []any) (any, error) {
		return nil, errors.New("dial tcp: connection refused")
	}
	clk := newLimiterClock()
	l := newPreloadedLimiter(t, runner,
		WithLogger(logger),
		WithBreakerConfig(deterministicBreaker(clk)),
		WithNow(clk.Now),
	)
	cfg := testTokenBucketConfig()
	for i := 0; i < 5; i++ {
		_, _ = l.Allow(context.Background(), cfg, "203.0.113.7")
	}
	for i := 0; i < 20; i++ {
		_, _ = l.Allow(context.Background(), cfg, "203.0.113.7")
	}
	clk.Advance(250 * time.Millisecond)
	runner.evalShaHook = nil
	_, _ = l.Allow(context.Background(), cfg, "203.0.113.7") // open -> half_open -> closed

	out := buf.String()
	lines := 0
	for _, line := range strings.Split(strings.TrimSpace(out), "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		lines++
		if !strings.Contains(line, "redis circuit breaker state changed") {
			t.Errorf("unexpected log line: %q", line)
		}
	}
	if lines != 3 {
		t.Fatalf("log lines = %d; want 3 transitions (closed->open, open->half_open, half_open->closed)\n%s", lines, out)
	}
	for _, want := range []string{"from=closed to=open", "from=open to=half_open", "from=half_open to=closed"} {
		if !strings.Contains(out, want) {
			t.Errorf("log output missing %q:\n%s", want, out)
		}
	}
}

func TestNewValidatesRunnerAndBreakerConfig(t *testing.T) {
	if _, err := New(nil); err == nil {
		t.Fatal("New(nil) succeeded; want error")
	}
	bad := breaker.Config{FailureThreshold: -1}
	if _, err := New(newFakeRunner(), WithBreakerConfig(bad)); err == nil {
		t.Fatal("New with invalid breaker config succeeded; want error")
	}
}

func TestObserverNotCalledWhenNil(t *testing.T) {
	runner := newFakeRunner()
	runner.replyFn = func(string, []string, []any) (any, error) {
		return []any{int64(0), int64(0), testResetUnix, int64(1000)}, nil
	}
	clk := newLimiterClock()
	l := newPreloadedLimiter(t, runner, WithBreakerConfig(deterministicBreaker(clk)), WithNow(clk.Now))
	if d, err := l.Allow(context.Background(), testTokenBucketConfig(), "203.0.113.7"); err != nil || d.Outcome != OutcomeRateLimited {
		t.Fatalf("Allow = %+v, %v", d, err)
	}
}
