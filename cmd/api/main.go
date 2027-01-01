// Command api runs one URL shortener API replica: the rate-limited HTTP API,
// the Redis read-through cache, the three Postgres shards, the click analytics
// batch writer and the Prometheus metrics endpoint.
package main

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"shortener/internal/app"
	"shortener/internal/config"
	"shortener/internal/metrics"
)

// bootstrapTimeout bounds startup schema creation and script preloading.
const bootstrapTimeout = 30 * time.Second

// finalDrainTimeout bounds the analytics drain after the HTTP server stops.
const finalDrainTimeout = 15 * time.Second

func main() {
	os.Exit(run())
}

func run() int {
	cfg, err := config.Load()
	if err != nil {
		// Configuration errors are the only place we log to stderr before the
		// structured logger exists. Values are never echoed: only variable
		// names and validation reasons (see config.LoadFrom).
		slog.New(slog.NewTextHandler(os.Stderr, nil)).Error("invalid configuration", slog.String("error", err.Error()))
		return 1
	}

	log := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: cfg.LogLevel}))
	slog.SetDefault(log)

	m := metrics.New()
	application, err := app.New(cfg, log, m)
	if err != nil {
		log.Error("failed to initialise application", slog.String("error", err.Error()))
		return 1
	}

	bootCtx, cancelBoot := context.WithTimeout(context.Background(), bootstrapTimeout)
	err = application.Bootstrap(bootCtx)
	cancelBoot()
	if err != nil {
		log.Error("application bootstrap failed", slog.String("error", err.Error()))
		closeApp(application, log)
		return 1
	}

	ln, err := net.Listen("tcp", cfg.HTTPAddr)
	if err != nil {
		log.Error("failed to listen", slog.String("addr", cfg.HTTPAddr), slog.String("error", err.Error()))
		closeApp(application, log)
		return 1
	}

	srv := &http.Server{
		Handler:           application.Handler(),
		ReadHeaderTimeout: cfg.Server.ReadHeaderTimeout,
		ReadTimeout:       cfg.Server.ReadTimeout,
		WriteTimeout:      cfg.Server.WriteTimeout,
		IdleTimeout:       cfg.Server.IdleTimeout,
	}

	serveErr := make(chan error, 1)
	go func() {
		serveErr <- srv.Serve(ln)
	}()
	log.Info("api listening",
		slog.String("addr", ln.Addr().String()),
		slog.String("public_base_url", cfg.PublicBaseURL),
	)

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	defer signal.Stop(sigCh)

	exitCode := 0
	select {
	case sig := <-sigCh:
		log.Info("shutdown signal received", slog.String("signal", sig.String()))
	case err := <-serveErr:
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("http server stopped unexpectedly", slog.String("error", err.Error()))
			exitCode = 1
		}
	}

	// Stop accepting new requests and wait for in-flight handlers. Redirects
	// that are already running finish enqueueing their click events here.
	shutdownCtx, cancelShutdown := context.WithTimeout(context.Background(), cfg.Server.ShutdownTimeout)
	err = srv.Shutdown(shutdownCtx)
	cancelShutdown()
	if err != nil {
		log.Warn("graceful http shutdown timed out; forcing close", slog.String("error", err.Error()))
		_ = srv.Close()
	}

	// Drain the analytics queue, then close Redis and Postgres.
	closeApp(application, log)
	log.Info("shutdown complete")
	return exitCode
}

func closeApp(application *app.App, log *slog.Logger) {
	ctx, cancel := context.WithTimeout(context.Background(), finalDrainTimeout)
	defer cancel()
	if err := application.Close(ctx); err != nil {
		log.Warn("shutdown finished with errors", slog.String("error", err.Error()))
	}
}
