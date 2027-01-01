// Package breaker implements a small, dependency-free circuit breaker with
// exponential backoff and single-probe half-open recovery.
//
// It is used for the Redis dependency of the rate limiter: when Redis fails or
// answers slower than the caller's deadline, the breaker opens so that later
// requests fail fast according to each route's failure policy instead of each
// waiting on a dead Redis.
package breaker

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"
	"time"
)

// State is the circuit breaker state. Its numeric values are exposed as the
// redis_circuit_breaker_state Prometheus gauge (0 closed, 1 open, 2 half-open).
type State int

const (
	// Closed means Redis calls are permitted and failures are being counted.
	Closed State = iota
	// Open means Redis calls are rejected immediately until the backoff elapses.
	Open
	// HalfOpen means one probe request is allowed to test whether Redis recovered.
	HalfOpen
)

// String returns the lower-case state name used in logs and docs.
func (s State) String() string {
	switch s {
	case Closed:
		return "closed"
	case Open:
		return "open"
	case HalfOpen:
		return "half_open"
	default:
		return fmt.Sprintf("unknown(%d)", int(s))
	}
}

// Outcome is how a permitted call finished, as reported to Record.
type Outcome int

const (
	// Success means Redis answered within the deadline.
	Success Outcome = iota
	// Failure means Redis timed out, was unreachable, or returned a malformed reply.
	Failure
	// Neutral means the call was abandoned by the caller (for example the client
	// disconnected). It neither trips the breaker nor counts as recovery.
	Neutral
)

// Config configures a Breaker. The zero value of the duration and threshold
// fields selects the defaults documented on each field. Jitter is not
// defaulted: 0 disables jitter, use DefaultConfig to get the production value.
type Config struct {
	// FailureThreshold is the number of consecutive failures that opens a
	// closed breaker. Default 5.
	FailureThreshold int
	// BaseBackoff is how long the breaker stays open after first opening.
	// Default 250ms.
	BaseBackoff time.Duration
	// MaxBackoff caps the exponentially growing open period. Default 8s.
	MaxBackoff time.Duration
	// Jitter is the fraction of the backoff used for symmetric jitter, in
	// [0, 1]. With 0.2 the actual open period is uniformly distributed in
	// [0.8*d, 1.2*d]. Zero disables jitter (useful in tests).
	Jitter float64
	// Now returns the current time. Defaults to time.Now.
	Now func() time.Time
	// Rand returns a value in [0, 1). Defaults to math/rand/v2.Float64.
	Rand func() float64
	// OnStateChange, when set, is called after a state transition. It is
	// invoked without internal locks held, so it may call State or RetryAfter.
	OnStateChange func(from, to State)
}

// DefaultConfig returns the production defaults: 5 failures, 250ms base
// backoff doubling to an 8s cap, with +/-20% jitter.
func DefaultConfig() Config {
	return Config{
		FailureThreshold: 5,
		BaseBackoff:      250 * time.Millisecond,
		MaxBackoff:       8 * time.Second,
		Jitter:           0.2,
	}
}

func (c *Config) applyDefaults() error {
	if c.FailureThreshold < 0 {
		return errors.New("breaker: FailureThreshold must be >= 0")
	}
	if c.FailureThreshold == 0 {
		c.FailureThreshold = 5
	}
	if c.BaseBackoff < 0 || c.MaxBackoff < 0 {
		return errors.New("breaker: backoff durations must be >= 0")
	}
	if c.BaseBackoff == 0 {
		c.BaseBackoff = 250 * time.Millisecond
	}
	if c.MaxBackoff == 0 {
		c.MaxBackoff = 8 * time.Second
	}
	if c.MaxBackoff < c.BaseBackoff {
		return errors.New("breaker: MaxBackoff must be >= BaseBackoff")
	}
	if c.Jitter < 0 || c.Jitter > 1 {
		return errors.New("breaker: Jitter must be within [0, 1]")
	}
	if c.Now == nil {
		c.Now = time.Now
	}
	if c.Rand == nil {
		c.Rand = rand.Float64
	}
	return nil
}

// Breaker is a concurrency-safe circuit breaker. The zero value is not usable;
// construct one with New.
type Breaker struct {
	cfg Config

	mu            sync.Mutex
	state         State
	failures      int           // consecutive failures while Closed
	backoff       time.Duration // open period used for the current Open state
	openUntil     time.Time     // when an Open breaker may start probing
	probeInFlight bool          // a HalfOpen probe has been permitted and not yet recorded
}

// New validates cfg, applies defaults and returns a closed breaker.
func New(cfg Config) (*Breaker, error) {
	cfgCopy := cfg
	if err := cfgCopy.applyDefaults(); err != nil {
		return nil, err
	}
	return &Breaker{cfg: cfgCopy, state: Closed}, nil
}

// Allow reports whether a call may proceed and the state at that moment.
//
// While Open, calls are rejected until the open period elapses; the first call
// after that transitions the breaker to HalfOpen and becomes the single probe.
// All concurrent calls while that probe is in flight are rejected. A Neutral
// outcome releases the probe so the next caller may probe again.
func (b *Breaker) Allow() (bool, State) {
	b.mu.Lock()
	from := b.state
	permitted := false
	now := b.cfg.Now()

	switch b.state {
	case Closed:
		permitted = true
	case Open:
		if now.Before(b.openUntil) {
			permitted = false
		} else {
			b.state = HalfOpen
			b.probeInFlight = true
			permitted = true
		}
	case HalfOpen:
		if !b.probeInFlight {
			b.probeInFlight = true
			permitted = true
		}
	}
	to := b.state
	cb := b.cfg.OnStateChange
	b.mu.Unlock()

	if cb != nil && from != to {
		cb(from, to)
	}
	return permitted, to
}

// Record reports the outcome of a call that was permitted by Allow. Outcomes
// reported while the breaker is Open are ignored: they belong to calls that
// started before the breaker opened and must not flap its state.
func (b *Breaker) Record(o Outcome) {
	b.mu.Lock()
	from := b.state
	now := b.cfg.Now()
	changed := false

	switch b.state {
	case Closed:
		switch o {
		case Success:
			b.failures = 0
			b.backoff = 0
		case Failure:
			b.failures++
			if b.failures >= b.cfg.FailureThreshold {
				b.backoff = b.cfg.BaseBackoff
				b.openUntil = now.Add(b.jitter(b.backoff))
				b.state = Open
				b.probeInFlight = false
				changed = true
			}
		case Neutral:
			// No health signal either way.
		}
	case Open:
		// Stale outcomes from calls admitted before the breaker opened.
	case HalfOpen:
		if !b.probeInFlight {
			break
		}
		b.probeInFlight = false
		switch o {
		case Success:
			b.state = Closed
			b.failures = 0
			b.backoff = 0
			changed = true
		case Failure:
			b.backoff = b.nextBackoff()
			b.openUntil = now.Add(b.jitter(b.backoff))
			b.state = Open
			changed = true
		case Neutral:
			// Stay HalfOpen with no probe in flight: the next Allow probes.
		}
	}
	to := b.state
	cb := b.cfg.OnStateChange
	b.mu.Unlock()

	if changed && cb != nil {
		cb(from, to)
	}
}

// State returns the current state.
func (b *Breaker) State() State {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.state
}

// RetryAfter returns how long until the breaker will permit a probe. It is
// zero while Closed or HalfOpen.
func (b *Breaker) RetryAfter() time.Duration {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.state != Open {
		return 0
	}
	d := b.openUntil.Sub(b.cfg.Now())
	if d < 0 {
		return 0
	}
	return d
}

// nextBackoff doubles the previous open period, capped at MaxBackoff. Must be
// called with b.mu held.
func (b *Breaker) nextBackoff() time.Duration {
	if b.backoff <= 0 {
		return b.cfg.BaseBackoff
	}
	next := b.backoff * 2
	if next > b.cfg.MaxBackoff || next < b.backoff { // second check guards overflow
		return b.cfg.MaxBackoff
	}
	return next
}

// jitter applies symmetric jitter in [1-J, 1+J] and clamps at zero.
func (b *Breaker) jitter(d time.Duration) time.Duration {
	if b.cfg.Jitter == 0 || d <= 0 {
		return d
	}
	factor := 1 - b.cfg.Jitter + 2*b.cfg.Jitter*b.cfg.Rand()
	jittered := time.Duration(float64(d) * factor)
	if jittered < 0 {
		return 0
	}
	return jittered
}
