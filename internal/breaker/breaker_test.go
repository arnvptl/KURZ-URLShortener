package breaker

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func newFakeClock() *fakeClock {
	return &fakeClock{now: time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	c.mu.Unlock()
}

func newTestBreaker(t *testing.T, clk *fakeClock, mutate func(*Config)) *Breaker {
	t.Helper()
	cfg := Config{
		FailureThreshold: 5,
		BaseBackoff:      250 * time.Millisecond,
		MaxBackoff:       8 * time.Second,
		Now:              clk.Now,
		Rand:             func() float64 { return 0.5 },
	}
	if mutate != nil {
		mutate(&cfg)
	}
	b, err := New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return b
}

func TestClosedCountsConsecutiveFailures(t *testing.T) {
	clk := newFakeClock()
	b := newTestBreaker(t, clk, nil)

	for i := 0; i < 4; i++ {
		if ok, st := b.Allow(); !ok || st != Closed {
			t.Fatalf("failure %d: Allow() = %v, %v; want true, closed", i+1, ok, st)
		}
		b.Record(Failure)
		if got := b.State(); got != Closed {
			t.Fatalf("after %d failures state = %v; want closed", i+1, got)
		}
	}
	// A success resets the consecutive count.
	b.Record(Success)
	for i := 0; i < 4; i++ {
		b.Allow()
		b.Record(Failure)
	}
	if got := b.State(); got != Closed {
		t.Fatalf("state after a success and 4 failures = %v; want closed", got)
	}
	b.Allow()
	b.Record(Failure)
	if got := b.State(); got != Open {
		t.Fatalf("state after 5 consecutive failures = %v; want open", got)
	}
}

func TestOpenRejectsUntilBackoffElapses(t *testing.T) {
	clk := newFakeClock()
	b := newTestBreaker(t, clk, nil)
	for i := 0; i < 5; i++ {
		b.Record(Failure) // ignored while Closed? no: Record applies while Closed
	}
	if got := b.State(); got != Open {
		t.Fatalf("state = %v; want open", got)
	}
	if ok, st := b.Allow(); ok || st != Open {
		t.Fatalf("Allow() while open = %v, %v; want false, open", ok, st)
	}
	if got := b.RetryAfter(); got != 250*time.Millisecond {
		t.Fatalf("RetryAfter() = %v; want 250ms", got)
	}
	clk.Advance(250*time.Millisecond - time.Nanosecond)
	if ok, st := b.Allow(); ok || st != Open {
		t.Fatalf("Allow() just before deadline = %v, %v; want false, open", ok, st)
	}
	clk.Advance(time.Nanosecond)
	if ok, st := b.Allow(); !ok || st != HalfOpen {
		t.Fatalf("Allow() at deadline = %v, %v; want true, half_open", ok, st)
	}
	if got := b.RetryAfter(); got != 0 {
		t.Fatalf("RetryAfter() in half-open = %v; want 0", got)
	}
}

func TestHalfOpenAllowsSingleProbe(t *testing.T) {
	clk := newFakeClock()
	b := newTestBreaker(t, clk, nil)
	for i := 0; i < 5; i++ {
		b.Record(Failure)
	}
	clk.Advance(250 * time.Millisecond)

	if ok, st := b.Allow(); !ok || st != HalfOpen {
		t.Fatalf("first Allow after backoff = %v, %v; want true, half_open", ok, st)
	}
	if ok, st := b.Allow(); ok || st != HalfOpen {
		t.Fatalf("second concurrent Allow = %v, %v; want false, half_open", ok, st)
	}
	b.Record(Success)
	if got := b.State(); got != Closed {
		t.Fatalf("state after successful probe = %v; want closed", got)
	}
	if ok, st := b.Allow(); !ok || st != Closed {
		t.Fatalf("Allow after recovery = %v, %v; want true, closed", ok, st)
	}
	// Failure threshold must be rebuilt from zero after recovery.
	for i := 0; i < 4; i++ {
		b.Record(Failure)
	}
	if got := b.State(); got != Closed {
		t.Fatalf("state after 4 failures post-recovery = %v; want closed", got)
	}
}

func TestFailedProbeDoublesBackoffUpToCap(t *testing.T) {
	clk := newFakeClock()
	b := newTestBreaker(t, clk, nil)
	for i := 0; i < 5; i++ {
		b.Record(Failure)
	}
	want := []time.Duration{
		500 * time.Millisecond,
		1000 * time.Millisecond,
		2000 * time.Millisecond,
		4000 * time.Millisecond,
		8000 * time.Millisecond,
		8000 * time.Millisecond, // capped
	}
	for i, w := range want {
		// Wait out the current open period.
		clk.Advance(b.RetryAfter())
		if ok, st := b.Allow(); !ok || st != HalfOpen {
			t.Fatalf("round %d: probe Allow = %v, %v; want true, half_open", i, ok, st)
		}
		b.Record(Failure)
		if got := b.State(); got != Open {
			t.Fatalf("round %d: state after failed probe = %v; want open", i, got)
		}
		if got := b.RetryAfter(); got != w {
			t.Fatalf("round %d: RetryAfter = %v; want %v", i, got, w)
		}
	}
}

func TestNeutralReleasesProbeWithoutStateChange(t *testing.T) {
	clk := newFakeClock()
	b := newTestBreaker(t, clk, nil)
	for i := 0; i < 5; i++ {
		b.Record(Failure)
	}
	clk.Advance(250 * time.Millisecond)
	if ok, _ := b.Allow(); !ok {
		t.Fatal("expected probe permit")
	}
	b.Record(Neutral)
	if got := b.State(); got != HalfOpen {
		t.Fatalf("state after neutral probe = %v; want half_open", got)
	}
	if ok, st := b.Allow(); !ok || st != HalfOpen {
		t.Fatalf("Allow after neutral probe = %v, %v; want true, half_open", ok, st)
	}
	// Neutral in Closed is a no-op and does not reset the failure count.
	b2 := newTestBreaker(t, clk, nil)
	for i := 0; i < 4; i++ {
		b2.Record(Failure)
	}
	b2.Record(Neutral)
	b2.Record(Failure)
	if got := b2.State(); got != Open {
		t.Fatalf("state = %v; want open (Neutral must not reset failures)", got)
	}
}

func TestStaleOutcomesDuringOpenAreIgnored(t *testing.T) {
	clk := newFakeClock()
	b := newTestBreaker(t, clk, nil)
	for i := 0; i < 5; i++ {
		b.Record(Failure)
	}
	clk.Advance(100 * time.Millisecond)
	if got := b.RetryAfter(); got != 150*time.Millisecond {
		t.Fatalf("RetryAfter before stale records = %v; want 150ms", got)
	}
	b.Record(Success)
	if got := b.State(); got != Open {
		t.Fatalf("state after stale success = %v; want open", got)
	}
	if got := b.RetryAfter(); got != 150*time.Millisecond {
		t.Fatalf("RetryAfter after stale success = %v; want 150ms", got)
	}
	b.Record(Failure)
	if got := b.RetryAfter(); got != 150*time.Millisecond {
		t.Fatalf("RetryAfter after stale failure = %v; want 150ms (must not double)", got)
	}
}

func TestJitterBounds(t *testing.T) {
	for _, tc := range []struct {
		name string
		rand float64
		want time.Duration
	}{
		{"lower", 0, 200 * time.Millisecond},
		{"middle", 0.5, 250 * time.Millisecond},
		{"upper", 0.999999, 250*time.Millisecond + time.Duration(0.199999*float64(250*time.Millisecond))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clk := newFakeClock()
			b := newTestBreaker(t, clk, func(c *Config) {
				c.Jitter = 0.2
				c.Rand = func() float64 { return tc.rand }
			})
			for i := 0; i < 5; i++ {
				b.Record(Failure)
			}
			got := b.RetryAfter()
			if tc.rand == 0 && got != tc.want {
				t.Fatalf("RetryAfter = %v; want %v", got, tc.want)
			}
			if got < 200*time.Millisecond || got > 300*time.Millisecond {
				t.Fatalf("RetryAfter = %v outside [200ms, 300ms]", got)
			}
		})
	}
}

func TestStateChangeCallback(t *testing.T) {
	clk := newFakeClock()
	type transition struct{ from, to State }
	var got []transition
	var b *Breaker
	cfg := Config{
		Now:    clk.Now,
		Rand:   func() float64 { return 0.5 },
		Jitter: 0,
		OnStateChange: func(from, to State) {
			_ = b.State() // must not deadlock: callback runs without locks held
			got = append(got, transition{from, to})
		},
	}
	var err error
	b, err = New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 4; i++ {
		b.Record(Failure)
	}
	if len(got) != 0 {
		t.Fatalf("callback fired before opening: %v", got)
	}
	b.Record(Failure) // Closed -> Open
	clk.Advance(250 * time.Millisecond)
	b.Allow()         // Open -> HalfOpen
	b.Record(Failure) // HalfOpen -> Open
	clk.Advance(500 * time.Millisecond)
	b.Allow()         // Open -> HalfOpen
	b.Record(Success) // HalfOpen -> Closed
	want := []transition{{Closed, Open}, {Open, HalfOpen}, {HalfOpen, Open}, {Open, HalfOpen}, {HalfOpen, Closed}}
	if len(got) != len(want) {
		t.Fatalf("transitions = %v; want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("transition %d = %v; want %v", i, got[i], want[i])
		}
	}
}

func TestHalfOpenNeverHasTwoProbesConcurrently(t *testing.T) {
	clk := newFakeClock()
	b, err := New(Config{FailureThreshold: 1, Now: clk.Now, Rand: func() float64 { return 0.5 }})
	if err != nil {
		t.Fatal(err)
	}
	b.Record(Failure)
	clk.Advance(250 * time.Millisecond)

	var probesInFlight atomic.Int32
	var maxProbes atomic.Int32
	var probes atomic.Int32
	var wg sync.WaitGroup
	for g := 0; g < 50; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				ok, st := b.Allow()
				if !ok {
					continue
				}
				if st == HalfOpen {
					n := probesInFlight.Add(1)
					if n > maxProbes.Load() {
						maxProbes.Store(n)
					}
					probes.Add(1)
					// Fail the probe so the breaker reopens and the test cycles.
					b.Record(Failure)
					probesInFlight.Add(-1)
				} else {
					b.Record(Success)
				}
			}
		}()
	}
	wg.Wait()
	if got := maxProbes.Load(); got > 1 {
		t.Fatalf("observed %d concurrent half-open probes; want at most 1", got)
	}
	if probes.Load() == 0 {
		t.Fatal("expected at least one half-open probe during the test")
	}
}

func TestConfigValidation(t *testing.T) {
	for _, tc := range []struct {
		name string
		cfg  Config
	}{
		{"negative threshold", Config{FailureThreshold: -1}},
		{"negative base", Config{BaseBackoff: -time.Second}},
		{"negative max", Config{MaxBackoff: -time.Second}},
		{"max below base", Config{BaseBackoff: time.Second, MaxBackoff: time.Millisecond}},
		{"jitter too high", Config{Jitter: 1.5}},
		{"jitter negative", Config{Jitter: -0.1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := New(tc.cfg); err == nil {
				t.Fatal("New succeeded; want error")
			}
		})
	}

	def := DefaultConfig()
	b, err := New(def)
	if err != nil {
		t.Fatalf("New(DefaultConfig()): %v", err)
	}
	if got := b.State(); got != Closed {
		t.Fatalf("initial state = %v; want closed", got)
	}
	// Defaults: opens after 5 failures and stays open for 250ms +/- 20%.
	for i := 0; i < 5; i++ {
		b.Record(Failure)
	}
	if got := b.State(); got != Open {
		t.Fatalf("state after 5 failures = %v; want open", got)
	}
	if d := b.RetryAfter(); d < 200*time.Millisecond || d > 300*time.Millisecond {
		t.Fatalf("default RetryAfter = %v; want within [200ms, 300ms]", d)
	}
}

func TestStateString(t *testing.T) {
	for st, want := range map[State]string{Closed: "closed", Open: "open", HalfOpen: "half_open", State(9): "unknown(9)"} {
		if got := st.String(); got != want {
			t.Errorf("State(%d).String() = %q; want %q", int(st), got, want)
		}
	}
}
