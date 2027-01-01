package limiter

import (
	"context"
	"fmt"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"shortener/internal/breaker"
	"shortener/internal/redisclient"
)

// The tests in this file execute the real Lua scripts (internal/limiter/
// scripts/*.lua) against a live Redis 7 server. They are skipped unless
// REDIS_TEST_ADDR is set (for example REDIS_TEST_ADDR=127.0.0.1:6379), so the
// default `go test ./...` stays hermetic. Run them with the compose stack up:
//
//	docker compose exec redis redis-cli ... (or publish 6379 on the host)
//	REDIS_TEST_ADDR=127.0.0.1:6379 go test -race -v -run TestLive ./internal/limiter/
//
// REDIS_TEST_USERNAME / REDIS_TEST_PASSWORD are passed through when set.
// The tests use unique rate-limit subjects and only delete the keys they
// created, except TestLiveEvalFallbackOnColdScriptCache which runs SCRIPT FLUSH
// and therefore needs a Redis instance dedicated to testing.

func liveRedisClient(t *testing.T) *redisclient.Client {
	t.Helper()
	addr := strings.TrimSpace(os.Getenv("REDIS_TEST_ADDR"))
	if addr == "" {
		t.Skip("REDIS_TEST_ADDR not set; skipping live Redis limiter test")
	}
	client, err := redisclient.New(redisclient.Config{
		Addr:        addr,
		Username:    os.Getenv("REDIS_TEST_USERNAME"),
		Password:    os.Getenv("REDIS_TEST_PASSWORD"),
		DB:          0,
		PoolSize:    64,
		DialTimeout: 2 * time.Second,
		OpTimeout:   2 * time.Second,
	})
	if err != nil {
		t.Fatalf("redisclient.New: %v", err)
	}
	t.Cleanup(func() { _ = client.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := client.Ping(ctx); err != nil {
		t.Fatalf("Redis at %s is not reachable: %v", addr, err)
	}
	return client
}

func newLiveLimiter(t *testing.T, client *redisclient.Client, preload bool) *Limiter {
	t.Helper()
	l, err := New(NewRedisRunner(client))
	if err != nil {
		t.Fatalf("limiter.New: %v", err)
	}
	if preload {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if err := l.Preload(ctx); err != nil {
			t.Fatalf("Preload: %v", err)
		}
	}
	return l
}

// deleteKeys removes every key matching pattern. Only used for cleanup in
// tests with unique subjects.
func deleteKeys(t *testing.T, client *redisclient.Client, pattern string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	reply, err := client.Do(ctx, "KEYS", pattern)
	if err != nil {
		t.Logf("cleanup KEYS %q: %v", pattern, err)
		return
	}
	arr, _ := reply.([]any)
	keys := make([]string, 0, len(arr))
	for _, v := range arr {
		if s, ok := v.(string); ok {
			keys = append(keys, s)
		}
	}
	if len(keys) > 0 {
		if _, err := client.Del(ctx, keys...); err != nil {
			t.Logf("cleanup DEL: %v", err)
		}
	}
}

// TestLiveEvalFallbackOnColdScriptCache verifies the EVALSHA -> EVAL fallback
// against the real Redis NOSCRIPT error (not a simulated one), and that the
// EVAL call repopulates the script cache so the next call uses EVALSHA again.
func TestLiveEvalFallbackOnColdScriptCache(t *testing.T) {
	client := liveRedisClient(t)
	ctx := context.Background()
	if _, err := client.Do(ctx, "SCRIPT", "FLUSH"); err != nil {
		t.Fatalf("SCRIPT FLUSH: %v", err)
	}
	l := newLiveLimiter(t, client, false)

	cfg := RouteConfig{Route: "redirect", Algorithm: AlgorithmTokenBucket, FailurePolicy: FailOpen, Burst: 5, RefillRate: 0.000001}
	subject := fmt.Sprintf("live-fallback-%d", time.Now().UnixNano())
	defer deleteKeys(t, client, fmt.Sprintf("rl:{redirect:%s}:tb", subject))

	// First call: EVALSHA fails with NOSCRIPT, EVAL loads the script and answers.
	d, err := l.Allow(ctx, cfg, subject)
	if err != nil {
		t.Fatalf("Allow: %v", err)
	}
	if d.Outcome != OutcomeAllowed || d.Degraded() {
		t.Fatalf("first call after SCRIPT FLUSH = %+v; want a real allowed decision via EVAL fallback", d)
	}
	if d.Limit != 5 || d.Remaining != 4 {
		t.Errorf("decision = limit %d remaining %d; want 5/4", d.Limit, d.Remaining)
	}
	if d.Reset.Before(time.Now().Add(-time.Minute)) {
		t.Errorf("reset = %v; want a future time from Redis TIME", d.Reset)
	}
	// The script must now be cached server-side (EVAL caches it): SCRIPT EXISTS
	// reports 1 for both limiter scripts after a second call on another route.
	sw := RouteConfig{Route: "shorten", Algorithm: AlgorithmSlidingWindowCounter, FailurePolicy: FailClosed, Limit: 3, Window: time.Minute}
	swSubject := fmt.Sprintf("live-fallback-sw-%d", time.Now().UnixNano())
	defer deleteKeys(t, client, fmt.Sprintf("rl:{shorten:%s}:sw:*", swSubject))
	d2, err := l.Allow(ctx, sw, swSubject)
	if err != nil || d2.Outcome != OutcomeAllowed || d2.Limit != 3 || d2.Remaining != 2 {
		t.Fatalf("sliding window after SCRIPT FLUSH = %+v, %v; want allowed with limit 3 remaining 2", d2, err)
	}
	for _, sc := range l.scripts.all() {
		reply, err := client.Do(ctx, "SCRIPT", "EXISTS", sc.sha)
		if err != nil {
			t.Fatalf("SCRIPT EXISTS: %v", err)
		}
		arr, ok := reply.([]any)
		if !ok || len(arr) != 1 || fmt.Sprint(arr[0]) != "1" {
			t.Errorf("SCRIPT EXISTS %s = %v; want [1] (script cached after EVAL fallback)", sc.name, reply)
		}
	}
	if l.BreakerState() != breaker.Closed {
		t.Errorf("breaker state = %v after NOSCRIPT fallback; want closed", l.BreakerState())
	}
}

// TestLiveTokenBucketExactLimitUnderContention races 50 goroutines across two
// independent Limiter instances (standing in for two API replicas) against the
// same Redis key. Exactly Burst requests may be admitted.
func TestLiveTokenBucketExactLimitUnderContention(t *testing.T) {
	clientA := liveRedisClient(t)
	clientB := liveRedisClient(t)
	lA := newLiveLimiter(t, clientA, true)
	lB := newLiveLimiter(t, clientB, true)

	const (
		goroutines = 50
		burst      = 25
	)
	cfg := RouteConfig{
		Route: "redirect", Algorithm: AlgorithmTokenBucket, FailurePolicy: FailOpen,
		// A negligible refill rate keeps the admitted count deterministic:
		// no tokens are meaningfully refilled for the duration of the burst.
		Burst: burst, RefillRate: 0.000001,
	}
	subject := fmt.Sprintf("live-tb-%d", time.Now().UnixNano())
	defer deleteKeys(t, clientA, fmt.Sprintf("rl:{redirect:%s}:tb", subject))

	ctx := context.Background()
	start := make(chan struct{})
	var allowed, limited, degraded, wrongLimit atomic.Int64
	var zeroRetry atomic.Int64
	var wg sync.WaitGroup
	for i := 0; i < goroutines; i++ {
		wg.Add(1)
		l := lA
		if i%2 == 1 {
			l = lB
		}
		go func(l *Limiter) {
			defer wg.Done()
			<-start
			d, err := l.Allow(ctx, cfg, subject)
			if err != nil {
				t.Errorf("Allow: %v", err)
				return
			}
			if d.Limit != burst {
				wrongLimit.Add(1)
			}
			switch d.Outcome {
			case OutcomeAllowed:
				if d.Remaining < 0 || d.Remaining >= burst {
					// remaining strictly decreases from burst-1 to 0
					t.Errorf("allowed decision has remaining %d; want in [0, %d)", d.Remaining, burst)
				}
				allowed.Add(1)
			case OutcomeRateLimited:
				if d.Remaining != 0 {
					t.Errorf("rate-limited decision has remaining %d; want 0", d.Remaining)
				}
				if d.RetryAfter <= 0 {
					zeroRetry.Add(1)
				}
				limited.Add(1)
			default:
				degraded.Add(1)
			}
		}(l)
	}
	close(start)
	wg.Wait()

	if got := allowed.Load(); got != burst {
		t.Fatalf("allowed = %d across %d concurrent requests from 2 limiters; want exactly %d (burst)", got, goroutines, burst)
	}
	if got := limited.Load(); got != goroutines-burst {
		t.Errorf("rate limited = %d; want %d", got, goroutines-burst)
	}
	if got := degraded.Load(); got != 0 {
		t.Errorf("degraded decisions = %d; want 0 (Redis was healthy)", got)
	}
	if wrongLimit.Load() != 0 {
		t.Errorf("%d decisions reported the wrong limit", wrongLimit.Load())
	}
	if zeroRetry.Load() != 0 {
		t.Errorf("%d rate-limited decisions had a non-positive RetryAfter", zeroRetry.Load())
	}
	if s := lA.BreakerState(); s != breaker.Closed {
		t.Errorf("limiter A breaker = %v; want closed", s)
	}
	if s := lB.BreakerState(); s != breaker.Closed {
		t.Errorf("limiter B breaker = %v; want closed", s)
	}

	// The bucket is empty: another request is denied, and the state is shared
	// (replica B sees the same exhausted bucket).
	for name, l := range map[string]*Limiter{"A": lA, "B": lB} {
		d, err := l.Allow(ctx, cfg, subject)
		if err != nil {
			t.Fatalf("limiter %s Allow after exhaustion: %v", name, err)
		}
		if d.Outcome != OutcomeRateLimited || d.Remaining != 0 || d.RetryAfter <= 0 {
			t.Errorf("limiter %s after exhaustion = %+v; want rate limited with retry hint", name, d)
		}
	}

	// A different subject has an independent bucket.
	other := subject + "-other"
	defer deleteKeys(t, clientA, fmt.Sprintf("rl:{redirect:%s}:tb", other))
	d, err := lA.Allow(ctx, cfg, other)
	if err != nil || d.Outcome != OutcomeAllowed || d.Remaining != burst-1 {
		t.Fatalf("independent subject = %+v, %v; want allowed with remaining %d", d, err, burst-1)
	}
}

// TestLiveSlidingWindowExactLimitUnderContention races 50 goroutines across two
// independent Limiter instances for two requests each (100 attempts). A fresh
// subject has no previous-window count, so exactly Limit requests may pass.
func TestLiveSlidingWindowExactLimitUnderContention(t *testing.T) {
	clientA := liveRedisClient(t)
	clientB := liveRedisClient(t)
	lA := newLiveLimiter(t, clientA, true)
	lB := newLiveLimiter(t, clientB, true)

	const (
		goroutines    = 50
		attemptsEach  = 2
		limit         = 40
		totalAttempts = goroutines * attemptsEach
	)
	cfg := RouteConfig{
		Route: "shorten", Algorithm: AlgorithmSlidingWindowCounter, FailurePolicy: FailClosed,
		Limit: limit, Window: time.Minute,
	}
	subject := fmt.Sprintf("live-sw-%d", time.Now().UnixNano())
	defer deleteKeys(t, clientA, fmt.Sprintf("rl:{shorten:%s}:sw:*", subject))

	ctx := context.Background()
	start := make(chan struct{})
	var allowed, limited, degraded, badReset atomic.Int64
	var zeroRetry atomic.Int64
	var wg sync.WaitGroup
	for i := 0; i < goroutines; i++ {
		wg.Add(1)
		l := lA
		if i%2 == 1 {
			l = lB
		}
		go func(l *Limiter) {
			defer wg.Done()
			<-start
			for j := 0; j < attemptsEach; j++ {
				d, err := l.Allow(ctx, cfg, subject)
				if err != nil {
					t.Errorf("Allow: %v", err)
					return
				}
				if d.Limit != limit || d.Reset.IsZero() {
					badReset.Add(1)
				}
				switch d.Outcome {
				case OutcomeAllowed:
					if d.Remaining < 0 || d.Remaining >= limit {
						t.Errorf("allowed decision has remaining %d; want in [0, %d)", d.Remaining, limit)
					}
					allowed.Add(1)
				case OutcomeRateLimited:
					if d.Remaining != 0 {
						t.Errorf("rate-limited decision has remaining %d; want 0", d.Remaining)
					}
					if d.RetryAfter <= 0 {
						zeroRetry.Add(1)
					}
					limited.Add(1)
				default:
					degraded.Add(1)
				}
			}
		}(l)
	}
	close(start)
	wg.Wait()

	if got := allowed.Load(); got != limit {
		t.Fatalf("allowed = %d across %d concurrent attempts from 2 limiters; want exactly %d", got, totalAttempts, limit)
	}
	if got := limited.Load(); got != totalAttempts-limit {
		t.Errorf("rate limited = %d; want %d", got, totalAttempts-limit)
	}
	if got := degraded.Load(); got != 0 {
		t.Errorf("degraded decisions = %d; want 0", got)
	}
	if badReset.Load() != 0 {
		t.Errorf("%d decisions had an unexpected limit or zero reset time", badReset.Load())
	}
	if zeroRetry.Load() != 0 {
		t.Errorf("%d rate-limited decisions had a non-positive RetryAfter", zeroRetry.Load())
	}
	if s := lA.BreakerState(); s != breaker.Closed {
		t.Errorf("limiter A breaker = %v; want closed", s)
	}

	// The window is exhausted for both replicas; retry-after must be positive
	// and no larger than the window plus a millisecond.
	for name, l := range map[string]*Limiter{"A": lA, "B": lB} {
		d, err := l.Allow(ctx, cfg, subject)
		if err != nil {
			t.Fatalf("limiter %s Allow after exhaustion: %v", name, err)
		}
		if d.Outcome != OutcomeRateLimited || d.Remaining != 0 {
			t.Errorf("limiter %s after exhaustion = %+v; want rate limited with 0 remaining", name, d)
		}
		if d.RetryAfter <= 0 || d.RetryAfter > time.Minute+time.Millisecond {
			t.Errorf("limiter %s retry-after = %v; want in (0, 1m]", name, d.RetryAfter)
		}
	}

	// A different subject gets its own window.
	other := subject + "-other"
	defer deleteKeys(t, clientA, fmt.Sprintf("rl:{shorten:%s}:sw:*", other))
	d, err := lA.Allow(ctx, cfg, other)
	if err != nil || d.Outcome != OutcomeAllowed || d.Remaining != limit-1 {
		t.Fatalf("independent subject = %+v, %v; want allowed with remaining %d", d, err, limit-1)
	}
}

// TestLiveTokenBucketRefillsOverTime checks the refill path of the real script:
// after the burst is spent, waiting long enough for one token to refill admits
// exactly one more request.
func TestLiveTokenBucketRefillsOverTime(t *testing.T) {
	client := liveRedisClient(t)
	l := newLiveLimiter(t, client, true)
	if testing.Short() {
		t.Skip("skipping refill timing test in -short mode")
	}
	cfg := RouteConfig{Route: "redirect", Algorithm: AlgorithmTokenBucket, FailurePolicy: FailOpen, Burst: 2, RefillRate: 10} // 1 token per 100ms
	subject := fmt.Sprintf("live-refill-%d", time.Now().UnixNano())
	defer deleteKeys(t, client, fmt.Sprintf("rl:{redirect:%s}:tb", subject))
	ctx := context.Background()

	for i := 0; i < 2; i++ {
		d, err := l.Allow(ctx, cfg, subject)
		if err != nil || d.Outcome != OutcomeAllowed {
			t.Fatalf("burst request %d = %+v, %v; want allowed", i, d, err)
		}
	}
	d, err := l.Allow(ctx, cfg, subject)
	if err != nil || d.Outcome != OutcomeRateLimited {
		t.Fatalf("request after burst = %+v, %v; want rate limited", d, err)
	}
	if d.RetryAfter <= 0 || d.RetryAfter > 200*time.Millisecond {
		t.Errorf("retry-after = %v; want about one refill interval (100ms)", d.RetryAfter)
	}
	time.Sleep(160 * time.Millisecond)
	d, err = l.Allow(ctx, cfg, subject)
	if err != nil || d.Outcome != OutcomeAllowed {
		t.Fatalf("request after refill wait = %+v, %v; want allowed", d, err)
	}
	// At most one token has refilled in 160ms (capacity 2, spent 2, +~1.6 -> 1 token left after this request is 0).
	if d.Remaining > 1 {
		t.Errorf("remaining = %d after one refill interval; want <= 1", d.Remaining)
	}
}
