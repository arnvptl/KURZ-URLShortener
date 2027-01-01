package limiter

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"strconv"
	"time"

	"shortener/internal/breaker"
)

const (
	// redisTimeout is the hard budget for one limiter script call. A Redis call
	// that errors or answers after this budget is a breaker failure; the spec
	// requires the 50 ms threshold to be enforced, so it is a constant rather
	// than a tunable.
	redisTimeout = 50 * time.Millisecond
	// preloadTimeout bounds startup SCRIPT LOAD calls so an unavailable Redis
	// cannot stall process start.
	preloadTimeout = 2 * time.Second
)

// Outcome classifies a limiter decision.
type Outcome string

const (
	// OutcomeAllowed means Redis answered and the request is within the limit.
	OutcomeAllowed Outcome = "allowed"
	// OutcomeRateLimited means Redis answered and the request exceeded the limit.
	OutcomeRateLimited Outcome = "rate_limited"
	// OutcomeDegradedAllowed means Redis could not answer (timeout/outage/open
	// breaker) and the route's fail_open policy admitted the request.
	OutcomeDegradedAllowed Outcome = "degraded_allowed"
	// OutcomeDegradedDenied means Redis could not answer and the route's
	// fail_closed policy rejected the request.
	OutcomeDegradedDenied Outcome = "degraded_denied"
)

// Decision is the result of one limiter check. Redis availability failures are
// never returned as Go errors; they are encoded as degraded outcomes so the
// route's failure policy is always applied in one place.
type Decision struct {
	Outcome      Outcome
	Limit        int
	Remaining    int
	Reset        time.Time
	RetryAfter   time.Duration
	BreakerState breaker.State
}

// Allowed reports whether the request may proceed to the route handler.
func (d Decision) Allowed() bool {
	return d.Outcome == OutcomeAllowed || d.Outcome == OutcomeDegradedAllowed
}

// Degraded reports whether the decision was made without a Redis answer.
func (d Decision) Degraded() bool {
	return d.Outcome == OutcomeDegradedAllowed || d.Outcome == OutcomeDegradedDenied
}

// Observer receives lightweight decision callbacks so the API layer can update
// Prometheus counters without the limiter importing the metrics package.
// Callbacks run synchronously on the request path and must be fast and
// non-blocking. Any field may be nil.
type Observer struct {
	OnRateLimited func(cfg RouteConfig)
	OnDegraded    func(cfg RouteConfig)
}

// SubjectFunc extracts the rate-limit subject (usually the client IP) from a
// request. The API sets a trusted-proxy-aware implementation so replicas behind
// NGINX key on the real client; the default uses RemoteAddr.
type SubjectFunc func(*http.Request) string

// Options configures a Limiter.
type Options struct {
	// Logger receives circuit breaker state transition warnings and internal
	// errors. Defaults to a discard logger. Request bodies and stack traces are
	// never logged.
	Logger *slog.Logger
	// Breaker is the circuit breaker configuration. Nil selects
	// breaker.DefaultConfig (5 failures, 250ms base backoff doubling to 8s,
	// +/-20% jitter).
	Breaker *breaker.Config
	// Now is the clock used for degraded decision reset times. Defaults to time.Now.
	Now func() time.Time
	// SubjectFunc extracts the rate-limit subject from an HTTP request.
	SubjectFunc SubjectFunc
	// Observer receives decision callbacks for metrics.
	Observer Observer
	// StateChangeHook, when set, is called after circuit breaker transitions.
	// It is invoked without limiter locks held.
	StateChangeHook func(from, to breaker.State)
}

// Option mutates Options during construction.
type Option func(*Options)

// WithLogger sets the structured logger.
func WithLogger(l *slog.Logger) Option { return func(o *Options) { o.Logger = l } }

// WithBreakerConfig overrides the circuit breaker configuration.
func WithBreakerConfig(c breaker.Config) Option { return func(o *Options) { o.Breaker = &c } }

// WithNow overrides the clock used for degraded decisions (tests).
func WithNow(fn func() time.Time) Option { return func(o *Options) { o.Now = fn } }

// WithSubjectFunc overrides how the rate-limit subject is derived from requests.
func WithSubjectFunc(fn SubjectFunc) Option { return func(o *Options) { o.SubjectFunc = fn } }

// WithObserver registers decision callbacks (metrics).
func WithObserver(obs Observer) Option { return func(o *Options) { o.Observer = obs } }

// WithStateChangeHook registers a circuit breaker transition hook (tests/metrics).
func WithStateChangeHook(fn func(from, to breaker.State)) Option {
	return func(o *Options) { o.StateChangeHook = fn }
}

// Limiter is the process-wide rate limiter. It is safe for concurrent use by
// all HTTP handlers. The circuit breaker is shared across routes because Redis
// is the shared dependency; failure policies, algorithms and key namespaces
// are per route.
type Limiter struct {
	runner          ScriptRunner
	scripts         *scriptSet
	br              *breaker.Breaker
	log             *slog.Logger
	now             func() time.Time
	subject         SubjectFunc
	observer        Observer
	stateChangeHook func(from, to breaker.State)
}

// New constructs a Limiter around a ScriptRunner. Call Preload once at startup
// to register the Lua scripts in Redis.
func New(runner ScriptRunner, opts ...Option) (*Limiter, error) {
	if runner == nil {
		return nil, errors.New("limiter: nil script runner")
	}
	o := Options{}
	for _, opt := range opts {
		if opt != nil {
			opt(&o)
		}
	}
	if o.Logger == nil {
		o.Logger = slog.New(slog.DiscardHandler)
	}
	if o.Now == nil {
		o.Now = time.Now
	}
	if o.SubjectFunc == nil {
		o.SubjectFunc = defaultSubject
	}

	l := &Limiter{
		runner:          runner,
		scripts:         newScriptSet(),
		log:             o.Logger,
		now:             o.Now,
		subject:         o.SubjectFunc,
		observer:        o.Observer,
		stateChangeHook: o.StateChangeHook,
	}

	var bcfg breaker.Config
	if o.Breaker != nil {
		bcfg = *o.Breaker
	} else {
		bcfg = breaker.DefaultConfig()
	}
	bcfg.Now = o.Now
	bcfg.OnStateChange = l.onBreakerStateChange
	br, err := breaker.New(bcfg)
	if err != nil {
		return nil, fmt.Errorf("limiter: %w", err)
	}
	l.br = br
	return l, nil
}

func (l *Limiter) onBreakerStateChange(from, to breaker.State) {
	// Log only transitions, never per-request errors: during an outage this
	// keeps logging O(state changes) instead of O(requests).
	l.log.Warn("redis circuit breaker state changed",
		slog.String("from", from.String()),
		slog.String("to", to.String()),
	)
	if l.stateChangeHook != nil {
		l.stateChangeHook(from, to)
	}
}

// BreakerState returns the current limiter circuit breaker state.
func (l *Limiter) BreakerState() breaker.State { return l.br.State() }

// Preload registers both Lua scripts with SCRIPT LOAD. An error is safe to
// log and continue: Allow always tries EVALSHA first and falls back to EVAL on
// NOSCRIPT, which also caches the script server-side.
func (l *Limiter) Preload(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, preloadTimeout)
	defer cancel()
	return l.scripts.preload(ctx, l.runner)
}

// Allow applies cfg for subject and returns the decision. A non-nil error
// indicates a programming or configuration mistake (invalid RouteConfig); Redis
// unavailability is always expressed as a degraded Decision with a nil error.
func (l *Limiter) Allow(ctx context.Context, cfg RouteConfig, subject string) (Decision, error) {
	if err := cfg.Validate(); err != nil {
		return Decision{}, err
	}

	var (
		sc   *script
		keys []string
		args []any
	)
	switch cfg.Algorithm {
	case AlgorithmTokenBucket:
		key, kerr := tokenBucketKey(cfg.Route, subject)
		if kerr != nil {
			return Decision{}, kerr
		}
		sc, keys, args = l.scripts.tokenBucket, []string{key}, []any{cfg.Burst, cfg.RefillRate, 1}
	case AlgorithmSlidingWindowCounter:
		base, kerr := slidingWindowBaseKey(cfg.Route, subject)
		if kerr != nil {
			return Decision{}, kerr
		}
		sc, keys, args = l.scripts.slidingWindow, []string{base}, []any{cfg.Window.Milliseconds(), cfg.Limit, 1}
	default:
		return Decision{}, fmt.Errorf("limiter: unsupported algorithm %q", cfg.Algorithm)
	}

	permit, state := l.br.Allow()
	if !permit {
		// Fast path while the breaker is open (or a half-open probe is already
		// in flight): no Redis call, apply the route's failure policy immediately.
		l.observeDegraded(cfg)
		return l.degraded(cfg, state), nil
	}

	callCtx, cancel := context.WithTimeout(ctx, redisTimeout)
	start := time.Now()
	reply, callErr := l.scripts.run(callCtx, l.runner, sc, keys, args...)
	elapsed := time.Since(start)
	cancel()

	if callErr == nil && elapsed > redisTimeout {
		// A runner that ignores context deadlines could still return late; the
		// spec classifies anything slower than 50 ms as a timeout.
		callErr = context.DeadlineExceeded
	}
	if callErr != nil {
		if ctx.Err() != nil {
			// The caller went away (client disconnect or a shorter caller
			// deadline). That is not evidence that Redis is unhealthy.
			l.br.Record(breaker.Neutral)
			return l.degraded(cfg, l.br.State()), nil
		}
		l.br.Record(breaker.Failure)
		l.observeDegraded(cfg)
		return l.degraded(cfg, l.br.State()), nil
	}

	decision, ok := parseScriptReply(reply, cfg)
	if !ok {
		// A reply that does not match the script contract is treated like any
		// other failed Redis interaction.
		l.br.Record(breaker.Failure)
		l.observeDegraded(cfg)
		return l.degraded(cfg, l.br.State()), nil
	}

	l.br.Record(breaker.Success)
	decision.BreakerState = l.br.State()
	if decision.Outcome == OutcomeRateLimited && l.observer.OnRateLimited != nil {
		l.observer.OnRateLimited(cfg)
	}
	return decision, nil
}

// observeDegraded notifies the observer. It is never called for requests whose
// caller already disconnected.
func (l *Limiter) observeDegraded(cfg RouteConfig) {
	if l.observer.OnDegraded != nil {
		l.observer.OnDegraded(cfg)
	}
}

// degraded builds the decision for a request that could not be evaluated by
// Redis, applying the route's failure policy.
//
// fail_open  -> admit, advertise a full allowance (Remaining = Limit), no Retry-After.
// fail_closed -> reject, Remaining = 0, RetryAfter = time until the breaker
//
//	will probe again (middleware clamps the header to at least 1 second).
func (l *Limiter) degraded(cfg RouteConfig, state breaker.State) Decision {
	now := l.now()
	limit := cfg.LimitValue()
	if cfg.FailurePolicy == FailOpen {
		return Decision{
			Outcome:      OutcomeDegradedAllowed,
			Limit:        limit,
			Remaining:    limit,
			Reset:        now.Add(time.Second),
			BreakerState: state,
		}
	}
	retry := l.br.RetryAfter()
	reset := now.Add(retry)
	if !reset.After(now) {
		reset = now.Add(time.Second)
	}
	return Decision{
		Outcome:      OutcomeDegradedDenied,
		Limit:        limit,
		Remaining:    0,
		Reset:        reset,
		RetryAfter:   retry,
		BreakerState: state,
	}
}

// parseScriptReply converts the Lua { allowed, remaining, reset_unix_s,
// retry_after_ms } reply into a Decision. It returns ok=false when the reply
// does not match the contract.
func parseScriptReply(reply any, cfg RouteConfig) (Decision, bool) {
	arr, ok := reply.([]any)
	if !ok || len(arr) != 4 {
		return Decision{}, false
	}
	allowed, ok1 := toInt64(arr[0])
	remaining, ok2 := toInt64(arr[1])
	resetUnix, ok3 := toInt64(arr[2])
	retryMS, ok4 := toInt64(arr[3])
	if !ok1 || !ok2 || !ok3 || !ok4 {
		return Decision{}, false
	}
	if (allowed != 0 && allowed != 1) || remaining < 0 || resetUnix <= 0 || retryMS < 0 {
		return Decision{}, false
	}
	limit := cfg.LimitValue()
	if remaining > int64(limit) {
		remaining = int64(limit)
	}
	d := Decision{
		Limit:     limit,
		Remaining: int(remaining),
		Reset:     time.Unix(resetUnix, 0).UTC(),
	}
	if allowed == 1 {
		d.Outcome = OutcomeAllowed
		return d, true
	}
	d.Outcome = OutcomeRateLimited
	d.RetryAfter = time.Duration(retryMS) * time.Millisecond
	return d, true
}

func toInt64(v any) (int64, bool) {
	switch n := v.(type) {
	case int64:
		return n, true
	case int:
		return int64(n), true
	case int32:
		return int64(n), true
	case int16:
		return int64(n), true
	case int8:
		return int64(n), true
	case uint64:
		if n > 1<<62 {
			return 0, false
		}
		return int64(n), true
	case uint32:
		return int64(n), true
	case uint16:
		return int64(n), true
	case uint8:
		return int64(n), true
	default:
		return 0, false
	}
}

// defaultSubject returns the client IP from RemoteAddr, or the raw value if it
// is not in host:port form. An empty result becomes "unknown" in the key builder.
func defaultSubject(r *http.Request) string {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err == nil && host != "" {
		return host
	}
	return r.RemoteAddr
}

// ceilSeconds converts a duration to a whole number of seconds, rounding up,
// with a minimum of 1. It is used for the Retry-After header.
func ceilSeconds(d time.Duration) int64 {
	secs := int64((d + time.Second - 1) / time.Second)
	if secs < 1 {
		return 1
	}
	return secs
}

// resetHeader renders the X-RateLimit-Reset value: Unix seconds.
func resetHeader(t time.Time) string {
	return strconv.FormatInt(t.Unix(), 10)
}
