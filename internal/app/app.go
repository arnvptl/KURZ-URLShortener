// Package app wires the HTTP API together: storage shards, Redis, the rate
// limiter, the click analytics queue, Prometheus metrics and the HTTP routes.
package app

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"time"

	"shortener/internal/analytics"
	"shortener/internal/base62"
	"shortener/internal/cache"
	"shortener/internal/config"
	"shortener/internal/hashing"
	"shortener/internal/limiter"
	"shortener/internal/metrics"
	"shortener/internal/pg"
	"shortener/internal/redisclient"
	"shortener/internal/service"
	"shortener/internal/store"
)

// Defaults for the dependency clients.
const (
	// ringVirtualNodes is the number of virtual nodes each shard owns on the
	// consistent hash ring (hard architectural rule: 150 per shard).
	ringVirtualNodes = 150

	redisDialTimeout      = 2 * time.Second
	redisOpTimeout        = 500 * time.Millisecond
	readinessCheckTimeout = 2 * time.Second
)

// readyCheck is one dependency probed by GET /readyz.
type readyCheck struct {
	name  string
	check func(ctx context.Context) error
}

// App owns every long-lived dependency of one API process and the HTTP handler.
type App struct {
	cfg     config.Config
	log     *slog.Logger
	metrics *metrics.Metrics
	mux     *http.ServeMux

	redis   *redisclient.Client
	limiter *limiter.Limiter
	service *service.Service
	queue   *analytics.Queue
	shards  map[string]*store.Shard
	dbs     []*pg.DB

	readyChecks []readyCheck
	handler     http.Handler
}

// New builds an App from cfg. It performs no network I/O (clients connect
// lazily); call Bootstrap before serving traffic.
func New(cfg config.Config, log *slog.Logger, m *metrics.Metrics) (*App, error) {
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	if m == nil {
		m = metrics.New()
	}

	order := config.ShardOrder()
	ring, err := hashing.NewRing(order, ringVirtualNodes)
	if err != nil {
		return nil, fmt.Errorf("app: hash ring: %w", err)
	}

	shards := make(map[string]*store.Shard, len(order))
	var dbs []*pg.DB
	closeDBs := func() {
		for _, db := range dbs {
			_ = db.Close()
		}
	}
	for _, id := range order {
		sc, ok := cfg.Shards[id]
		if !ok {
			closeDBs()
			return nil, fmt.Errorf("app: missing configuration for shard %s", id)
		}
		db, err := pg.New(pg.Config{
			DSN:            sc.DSN,
			MaxOpenConns:   sc.MaxOpenConns,
			ConnectTimeout: sc.ConnectTimeout,
			OpTimeout:      sc.OpTimeout,
		})
		if err != nil {
			closeDBs()
			return nil, fmt.Errorf("app: shard %s: %w", id, err)
		}
		dbs = append(dbs, db)
		shard, err := store.NewShard(id, db)
		if err != nil {
			closeDBs()
			return nil, fmt.Errorf("app: shard %s: %w", id, err)
		}
		shards[id] = shard
	}

	redisClient, err := redisclient.New(redisclient.Config{
		Addr:        cfg.Redis.Addr,
		Username:    cfg.Redis.Username,
		Password:    cfg.Redis.Password,
		DB:          cfg.Redis.DB,
		PoolSize:    cfg.Redis.PoolSize,
		DialTimeout: redisDialTimeout,
		OpTimeout:   redisOpTimeout,
	})
	if err != nil {
		closeDBs()
		return nil, fmt.Errorf("app: redis client: %w", err)
	}

	urlCache, err := cache.New(redisClient)
	if err != nil {
		_ = redisClient.Close()
		closeDBs()
		return nil, fmt.Errorf("app: cache: %w", err)
	}

	generator, err := base62.NewGenerator(cfg.PermutationKey)
	if err != nil {
		_ = redisClient.Close()
		closeDBs()
		return nil, fmt.Errorf("app: code generator: %w", err)
	}

	clickWriters := make(map[string]analytics.ShardWriter, len(order))
	for id, shard := range shards {
		clickWriters[id] = shard
	}
	sink, err := analytics.NewSink(ring, clickWriters)
	if err != nil {
		_ = redisClient.Close()
		closeDBs()
		return nil, fmt.Errorf("app: analytics sink: %w", err)
	}
	queue, err := analytics.NewQueue(sink, analytics.Config{
		Capacity:      cfg.Analytics.QueueCapacity,
		BatchSize:     cfg.Analytics.BatchSize,
		FlushInterval: cfg.Analytics.FlushInterval,
		WriteTimeout:  cfg.Analytics.WriteTimeout,
		Logger:        log,
		Metrics:       m,
	})
	if err != nil {
		_ = redisClient.Close()
		closeDBs()
		return nil, fmt.Errorf("app: analytics queue: %w", err)
	}

	urlStores := make(map[string]service.Store, len(order))
	for id, shard := range shards {
		urlStores[id] = shard
	}
	svc, err := service.New(service.Config{
		Ring:      ring,
		Shards:    urlStores,
		Cache:     urlCache,
		Queue:     queue,
		Generator: generator,
		Logger:    log,
	})
	if err != nil {
		_ = redisClient.Close()
		closeDBs()
		return nil, fmt.Errorf("app: service: %w", err)
	}

	trustProxy := cfg.TrustProxyHeaders
	lim, err := limiter.New(limiter.NewRedisRunner(redisClient),
		limiter.WithLogger(log),
		limiter.WithSubjectFunc(func(r *http.Request) string { return clientIP(r, trustProxy) }),
		limiter.WithObserver(limiter.Observer{
			OnRateLimited: func(rc limiter.RouteConfig) {
				m.IncRateLimitExceeded(rc.Route, string(rc.Algorithm))
			},
			OnDegraded: func(rc limiter.RouteConfig) {
				m.IncLimiterDegraded(rc.Route, string(rc.FailurePolicy))
			},
		}),
	)
	if err != nil {
		_ = redisClient.Close()
		closeDBs()
		return nil, fmt.Errorf("app: limiter: %w", err)
	}

	a := &App{
		cfg:     cfg,
		log:     log,
		metrics: m,
		redis:   redisClient,
		limiter: lim,
		service: svc,
		queue:   queue,
		shards:  shards,
		dbs:     dbs,
	}
	a.readyChecks = []readyCheck{
		{name: "redis", check: func(ctx context.Context) error { return redisClient.Ping(ctx) }},
	}
	for _, id := range order {
		shard := shards[id]
		a.readyChecks = append(a.readyChecks, readyCheck{
			name:  id,
			check: func(ctx context.Context) error { return shard.Ping(ctx) },
		})
	}
	if err := a.buildRoutes(); err != nil {
		_ = redisClient.Close()
		closeDBs()
		return nil, err
	}
	return a, nil
}

// Handler returns the root HTTP handler, including the outer middleware
// (panic recovery and Prometheus request observation).
func (a *App) Handler() http.Handler { return a.handler }

// Bootstrap prepares the process to serve traffic: it creates the schema on
// every shard (idempotent), preloads the Lua scripts and starts the analytics
// worker. It should be called once before the HTTP server starts listening.
func (a *App) Bootstrap(ctx context.Context) error {
	for _, id := range config.ShardOrder() {
		shard := a.shards[id]
		if err := shard.EnsureSchema(ctx); err != nil {
			return fmt.Errorf("app: bootstrap %s: %w", id, err)
		}
	}
	// Script preloading is an optimisation: if Redis is unreachable at start
	// the limiter still falls back to EVAL on NOSCRIPT, and fail_open /
	// fail_closed policies apply until Redis recovers.
	if err := a.limiter.Preload(ctx); err != nil {
		a.log.Warn("lua script preload failed; falling back to EVAL on first use", slog.String("error", err.Error()))
	}
	a.queue.Start()
	return nil
}

// Close drains the analytics queue, then closes Redis and Postgres clients.
// The HTTP server must already be shut down so no new work arrives.
func (a *App) Close(ctx context.Context) error {
	var errs []error
	if err := a.queue.Close(ctx); err != nil {
		errs = append(errs, fmt.Errorf("analytics queue drain: %w", err))
	}
	if err := a.redis.Close(); err != nil {
		errs = append(errs, fmt.Errorf("redis close: %w", err))
	}
	for _, db := range a.dbs {
		if err := db.Close(); err != nil {
			errs = append(errs, fmt.Errorf("postgres close: %w", err))
		}
	}
	return errors.Join(errs...)
}

// buildRoutes registers every route. Rate-limited handlers are wrapped with
// their own per-route policy; static endpoints stay unprivileged so health
// checks and Prometheus scrapes work during a Redis outage.
func (a *App) buildRoutes() error {
	mux := http.NewServeMux()

	redirect, err := a.limiter.Middleware(a.cfg.Redirect, http.HandlerFunc(a.handleRedirect))
	if err != nil {
		return fmt.Errorf("app: redirect middleware: %w", err)
	}
	shorten, err := a.limiter.Middleware(a.cfg.Shorten, http.HandlerFunc(a.handleShorten))
	if err != nil {
		return fmt.Errorf("app: shorten middleware: %w", err)
	}
	del, err := a.limiter.Middleware(a.cfg.Delete, http.HandlerFunc(a.handleDelete))
	if err != nil {
		return fmt.Errorf("app: delete middleware: %w", err)
	}

	mux.Handle("GET /{code}", redirect)
	mux.Handle("POST /api/v1/shorten", shorten)
	mux.Handle("DELETE /api/v1/urls/{code}", del)
	mux.Handle("GET /metrics", http.HandlerFunc(a.handleMetrics))
	mux.Handle("GET /healthz", http.HandlerFunc(a.handleHealthz))
	mux.Handle("GET /readyz", http.HandlerFunc(a.handleReadyz))

	a.mux = mux
	a.handler = a.observe(mux)
	return nil
}

// BreakerStates returns the current circuit breaker state for each
// rate-limited route, keyed by logical route name. Used by tests and the
// metrics handler.
func (a *App) BreakerStates() map[string]float64 {
	states := make(map[string]float64, 3)
	for _, rc := range []limiter.RouteConfig{a.cfg.Redirect, a.cfg.Shorten, a.cfg.Delete} {
		// The limiter has one shared breaker, so every route reports the same
		// underlying state.
		states[rc.Route] = float64(a.limiter.BreakerState())
	}
	return states
}
