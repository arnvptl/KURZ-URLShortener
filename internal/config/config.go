// Package config loads the API server configuration from environment
// variables. No secrets or DSNs are hard-coded: the database DSNs, Redis
// credentials and the code permutation key must come from the environment.
package config

import (
	"errors"
	"fmt"
	"log/slog"
	"math"
	"os"
	"strconv"
	"strings"
	"time"

	"shortener/internal/limiter"
)

// Fixed shard identifiers. They are the node names of the consistent hash ring
// and must match across every API replica so that all replicas map a code to
// the same Postgres shard.
var shardIDs = []string{"shard-0", "shard-1", "shard-2"}

// Defaults applied when the corresponding environment variable is unset.
const (
	DefaultHTTPAddr              = ":8080"
	DefaultPublicBaseURL         = "http://localhost:8080"
	DefaultLogLevel              = "info"
	DefaultIPHashSalt            = "shortener-default-ip-salt"
	DefaultPostgresMaxOpenConns  = 16
	DefaultPostgresConnectTO     = 2 * time.Second
	DefaultPostgresOpTO          = 5 * time.Second
	DefaultRedisAddr             = "localhost:6379"
	DefaultRedisPoolSize         = 32
	DefaultRedirectBurst         = 200
	DefaultRedirectRefillPerSec  = 100
	DefaultShortenLimit          = 30
	DefaultShortenWindow         = time.Minute
	DefaultDeleteLimit           = 30
	DefaultDeleteWindow          = time.Minute
	DefaultAnalyticsCapacity     = 8192
	DefaultAnalyticsBatchSize    = 500
	DefaultAnalyticsFlushEvery   = time.Second
	DefaultAnalyticsWriteTimeout = 5 * time.Second
	DefaultShutdownTimeout       = 15 * time.Second
	DefaultReadHeaderTimeout     = 5 * time.Second
	DefaultReadTimeout           = 10 * time.Second
	DefaultWriteTimeout          = 15 * time.Second
	DefaultIdleTimeout           = 60 * time.Second
	// MinPermutationKeyLen is the minimum length in bytes of
	// CODE_PERMUTATION_KEY. Shorter keys are rejected at startup.
	MinPermutationKeyLen = 16
)

// PostgresShard is the configuration for one Postgres shard.
type PostgresShard struct {
	ID             string
	DSN            string
	MaxOpenConns   int
	ConnectTimeout time.Duration
	OpTimeout      time.Duration
}

// Redis is the Redis connection configuration.
type Redis struct {
	Addr     string
	Username string
	Password string
	DB       int
	PoolSize int
}

// Analytics is the click queue configuration.
type Analytics struct {
	QueueCapacity int
	BatchSize     int
	FlushInterval time.Duration
	WriteTimeout  time.Duration
}

// Server holds HTTP server timeouts.
type Server struct {
	ReadHeaderTimeout time.Duration
	ReadTimeout       time.Duration
	WriteTimeout      time.Duration
	IdleTimeout       time.Duration
	ShutdownTimeout   time.Duration
}

// Config is the fully validated server configuration.
type Config struct {
	HTTPAddr          string
	PublicBaseURL     string
	LogLevel          slog.Level
	TrustProxyHeaders bool
	IPHashSalt        string
	PermutationKey    []byte

	// Shards is ordered shard-0, shard-1, shard-2. The first shard in this
	// list (shard-0) hosts the short-code id allocator.
	Shards map[string]PostgresShard
	Redis  Redis

	// Per-route rate-limit policies. Redirect is token_bucket/fail_open,
	// Shorten is sliding_window_counter/fail_closed, Delete is
	// sliding_window_counter/fail_closed.
	Redirect limiter.RouteConfig
	Shorten  limiter.RouteConfig
	Delete   limiter.RouteConfig

	Analytics Analytics
	Server    Server
}

// LookupFunc matches os.LookupEnv so tests can inject a fake environment.
type LookupFunc func(key string) (string, bool)

// ShardOrder returns the canonical shard IDs in ring/allocation order.
func ShardOrder() []string { return append([]string(nil), shardIDs...) }

// Load reads configuration from the process environment.
func Load() (Config, error) {
	return LoadFrom(os.LookupEnv)
}

// LoadFrom reads configuration using the supplied lookup function. All
// validation errors are joined so a misconfigured deployment reports every
// problem at once.
func LoadFrom(lookup LookupFunc) (Config, error) {
	e := &envReader{lookup: lookup}
	cfg := Config{
		HTTPAddr:          e.str("HTTP_ADDR", DefaultHTTPAddr),
		PublicBaseURL:     e.str("PUBLIC_BASE_URL", DefaultPublicBaseURL),
		TrustProxyHeaders: e.boolean("TRUST_PROXY_HEADERS", false),
		IPHashSalt:        e.str("IP_HASH_SALT", DefaultIPHashSalt),
		Shards:            make(map[string]PostgresShard, len(shardIDs)),
	}

	cfg.LogLevel = e.logLevel("LOG_LEVEL", DefaultLogLevel)

	key := e.raw("CODE_PERMUTATION_KEY")
	if key == "" {
		e.add("CODE_PERMUTATION_KEY", errors.New("is required and must be at least 16 bytes"))
	} else if len(key) < MinPermutationKeyLen {
		e.add("CODE_PERMUTATION_KEY", fmt.Errorf("must be at least %d bytes (got %d)", MinPermutationKeyLen, len(key)))
	} else {
		cfg.PermutationKey = []byte(key)
	}

	maxOpen := e.intRange("POSTGRES_MAX_OPEN_CONNS", DefaultPostgresMaxOpenConns, 1, 256)
	connectTO := e.duration("POSTGRES_CONNECT_TIMEOUT", DefaultPostgresConnectTO, time.Millisecond, time.Minute)
	opTO := e.duration("POSTGRES_OP_TIMEOUT", DefaultPostgresOpTO, time.Millisecond, time.Minute)
	for i, id := range shardIDs {
		envName := fmt.Sprintf("POSTGRES_SHARD_%d_DSN", i)
		dsn := strings.TrimSpace(e.raw(envName))
		if dsn == "" {
			e.add(envName, errors.New("is required (Postgres DSN for "+id+")"))
			continue
		}
		cfg.Shards[id] = PostgresShard{
			ID:             id,
			DSN:            dsn,
			MaxOpenConns:   maxOpen,
			ConnectTimeout: connectTO,
			OpTimeout:      opTO,
		}
	}

	cfg.Redis = Redis{
		Addr:     e.str("REDIS_ADDR", DefaultRedisAddr),
		Username: e.raw("REDIS_USERNAME"),
		Password: e.raw("REDIS_PASSWORD"),
		DB:       e.intRange("REDIS_DB", 0, 0, 15),
		PoolSize: e.intRange("REDIS_POOL_SIZE", DefaultRedisPoolSize, 1, 1024),
	}

	redirectBurst := e.intRange("REDIRECT_RATE_LIMIT_BURST", DefaultRedirectBurst, 1, 10_000_000)
	redirectRefill := e.floatRange("REDIRECT_RATE_LIMIT_REFILL_PER_SEC", DefaultRedirectRefillPerSec, 0.000001, 10_000_000)
	cfg.Redirect = limiter.RouteConfig{
		Route:         "redirect",
		Algorithm:     limiter.AlgorithmTokenBucket,
		FailurePolicy: limiter.FailOpen,
		Burst:         redirectBurst,
		RefillRate:    redirectRefill,
	}

	cfg.Shorten = limiter.RouteConfig{
		Route:         "shorten",
		Algorithm:     limiter.AlgorithmSlidingWindowCounter,
		FailurePolicy: limiter.FailClosed,
		Limit:         e.intRange("SHORTEN_RATE_LIMIT", DefaultShortenLimit, 1, 1_000_000),
		Window:        e.duration("SHORTEN_RATE_WINDOW", DefaultShortenWindow, time.Millisecond, time.Hour),
	}
	cfg.Delete = limiter.RouteConfig{
		Route:         "delete",
		Algorithm:     limiter.AlgorithmSlidingWindowCounter,
		FailurePolicy: limiter.FailClosed,
		Limit:         e.intRange("DELETE_RATE_LIMIT", DefaultDeleteLimit, 1, 1_000_000),
		Window:        e.duration("DELETE_RATE_WINDOW", DefaultDeleteWindow, time.Millisecond, time.Hour),
	}

	cfg.Analytics = Analytics{
		QueueCapacity: e.intRange("ANALYTICS_QUEUE_CAPACITY", DefaultAnalyticsCapacity, 1, 10_000_000),
		BatchSize:     e.intRange("ANALYTICS_BATCH_SIZE", DefaultAnalyticsBatchSize, 1, 100_000),
		FlushInterval: e.duration("ANALYTICS_FLUSH_INTERVAL", DefaultAnalyticsFlushEvery, time.Millisecond, time.Minute),
		WriteTimeout:  e.duration("ANALYTICS_WRITE_TIMEOUT", DefaultAnalyticsWriteTimeout, 100*time.Millisecond, 5*time.Minute),
	}

	cfg.Server = Server{
		ReadHeaderTimeout: DefaultReadHeaderTimeout,
		ReadTimeout:       DefaultReadTimeout,
		WriteTimeout:      DefaultWriteTimeout,
		IdleTimeout:       DefaultIdleTimeout,
		ShutdownTimeout:   DefaultShutdownTimeout,
	}

	e.validate(&cfg)
	if err := errors.Join(e.errs...); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

// validate checks cross-field rules that individual readers cannot express.
func (e *envReader) validate(cfg *Config) {
	base := cfg.PublicBaseURL
	if base == "" {
		e.add("PUBLIC_BASE_URL", errors.New("must not be empty"))
	} else if !strings.HasPrefix(base, "http://") && !strings.HasPrefix(base, "https://") {
		e.add("PUBLIC_BASE_URL", errors.New("must start with http:// or https://"))
	} else if strings.HasSuffix(base, "/") {
		e.add("PUBLIC_BASE_URL", errors.New("must not end with '/' (it is prefixed to /{code})"))
	}
	if cfg.HTTPAddr == "" {
		e.add("HTTP_ADDR", errors.New("must not be empty"))
	}
	for name, rc := range map[string]limiter.RouteConfig{"redirect": cfg.Redirect, "shorten": cfg.Shorten, "delete": cfg.Delete} {
		if err := rc.Validate(); err != nil {
			e.add(strings.ToUpper(name)+"_RATE_LIMIT", err)
		}
	}
	// Batch size larger than the queue capacity is legal (a batch simply never
	// fills by size alone) but almost always a mistake; reject it so the
	// misconfiguration is visible at startup.
	if cfg.Analytics.BatchSize > cfg.Analytics.QueueCapacity {
		e.add("ANALYTICS_BATCH_SIZE", fmt.Errorf("must not exceed ANALYTICS_QUEUE_CAPACITY (%d)", cfg.Analytics.QueueCapacity))
	}
}

// envReader accumulates variable-specific errors.
type envReader struct {
	lookup LookupFunc
	errs   []error
}

func (e *envReader) add(name string, err error) {
	e.errs = append(e.errs, fmt.Errorf("%s: %w", name, err))
}

// raw returns the trimmed value or "" when unset.
func (e *envReader) raw(name string) string {
	v, ok := e.lookup(name)
	if !ok {
		return ""
	}
	return strings.TrimSpace(v)
}

// str returns the trimmed value or def when unset/empty.
func (e *envReader) str(name, def string) string {
	if v := e.raw(name); v != "" {
		return v
	}
	return def
}

func (e *envReader) intRange(name string, def, min, max int) int {
	v := e.raw(name)
	if v == "" {
		return def
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		e.add(name, fmt.Errorf("must be an integer (got %q)", v))
		return def
	}
	if n < min || n > max {
		e.add(name, fmt.Errorf("must be between %d and %d (got %d)", min, max, n))
		return def
	}
	return n
}

func (e *envReader) floatRange(name string, def, min, max float64) float64 {
	v := e.raw(name)
	if v == "" {
		return def
	}
	f, err := strconv.ParseFloat(v, 64)
	if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
		e.add(name, fmt.Errorf("must be a finite number (got %q)", v))
		return def
	}
	if f < min || f > max {
		e.add(name, fmt.Errorf("must be between %g and %g (got %g)", min, max, f))
		return def
	}
	return f
}

func (e *envReader) duration(name string, def, min, max time.Duration) time.Duration {
	v := e.raw(name)
	if v == "" {
		return def
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		e.add(name, fmt.Errorf("must be a Go duration such as 1s or 500ms (got %q)", v))
		return def
	}
	if d < min || d > max {
		e.add(name, fmt.Errorf("must be between %v and %v (got %v)", min, max, d))
		return def
	}
	return d
}

func (e *envReader) boolean(name string, def bool) bool {
	v := e.raw(name)
	if v == "" {
		return def
	}
	b, err := strconv.ParseBool(v)
	if err != nil {
		e.add(name, fmt.Errorf("must be true or false (got %q)", v))
		return def
	}
	return b
}

func (e *envReader) logLevel(name, def string) slog.Level {
	v := strings.ToLower(e.str(name, def))
	switch v {
	case "debug":
		return slog.LevelDebug
	case "info":
		return slog.LevelInfo
	case "warn", "warning":
		return slog.LevelWarn
	case "error":
		return slog.LevelError
	default:
		e.add(name, fmt.Errorf("must be one of debug, info, warn, error (got %q)", v))
		return slog.LevelInfo
	}
}
