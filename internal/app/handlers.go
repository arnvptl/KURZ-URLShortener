package app

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"mime"
	"net/http"
	"time"

	"shortener/internal/httpx"
	"shortener/internal/limiter"
	"shortener/internal/service"
)

// maxShortenBodyBytes bounds the POST /api/v1/shorten request body. The
// largest valid request (a 2048-byte URL plus JSON scaffolding) fits
// comfortably.
const maxShortenBodyBytes = 8 << 10

// shortenRequest is the JSON body accepted by POST /api/v1/shorten.
type shortenRequest struct {
	URL        string `json:"url"`
	Alias      string `json:"alias,omitempty"`
	TTLSeconds *int64 `json:"ttl_seconds,omitempty"`
}

// shortenResponse is returned with 201 Created.
type shortenResponse struct {
	Code      string     `json:"code"`
	ShortURL  string     `json:"short_url"`
	LongURL   string     `json:"long_url"`
	ExpiresAt *time.Time `json:"expires_at,omitempty"`
}

// handleShorten implements POST /api/v1/shorten.
func (a *App) handleShorten(w http.ResponseWriter, r *http.Request) {
	h := w.Header()
	h.Set("Cache-Control", "no-store")

	// Require a JSON content type (parameters such as charset are allowed).
	ct := r.Header.Get("Content-Type")
	if ct == "" {
		httpx.WriteError(w, http.StatusUnsupportedMediaType, "unsupported_media_type", "Content-Type must be application/json")
		return
	}
	mediaType, _, err := mime.ParseMediaType(ct)
	if err != nil || mediaType != "application/json" {
		httpx.WriteError(w, http.StatusUnsupportedMediaType, "unsupported_media_type", "Content-Type must be application/json")
		return
	}

	r.Body = http.MaxBytesReader(w, r.Body, maxShortenBodyBytes)
	defer r.Body.Close()
	dec := json.NewDecoder(r.Body)
	var req shortenRequest
	if err := dec.Decode(&req); err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			httpx.WriteError(w, http.StatusRequestEntityTooLarge, "request_too_large", "request body is too large")
			return
		}
		httpx.WriteError(w, http.StatusBadRequest, "invalid_json", "request body must be a JSON object with a string \"url\" field")
		return
	}
	// Reject trailing data after the first JSON value.
	if err := dec.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		httpx.WriteError(w, http.StatusBadRequest, "invalid_json", "request body must contain exactly one JSON object")
		return
	}

	res, err := a.service.Shorten(r.Context(), service.CreateInput{
		LongURL:    req.URL,
		Alias:      req.Alias,
		TTLSeconds: req.TTLSeconds,
	})
	if err != nil {
		a.writeServiceError(w, "shorten", err)
		return
	}

	shortURL := a.cfg.PublicBaseURL + "/" + res.Code
	w.Header().Set("Location", shortURL)
	httpx.WriteJSON(w, http.StatusCreated, shortenResponse{
		Code:      res.Code,
		ShortURL:  shortURL,
		LongURL:   res.LongURL,
		ExpiresAt: res.ExpiresAt,
	})
}

// handleRedirect implements GET /{code}: cache-first lookup, 302 Found on
// success, 404 for unknown/disabled/expired codes. Clicks are enqueued
// asynchronously by the service and never delay the response.
func (a *App) handleRedirect(w http.ResponseWriter, r *http.Request) {
	code := r.PathValue("code")
	h := w.Header()
	h.Set("Cache-Control", "no-store")

	ip := clientIP(r, a.cfg.TrustProxyHeaders)
	res, err := a.service.Resolve(r.Context(), code, service.ClickMeta{
		Referrer:  r.Referer(),
		UserAgent: r.UserAgent(),
		IPHash:    service.HashIP(a.cfg.IPHashSalt, ip),
	})
	// A Redis outage or a negative-cache entry both present as a cache miss
	// here; Resolve reports CacheHit only for cache-served decisions.
	if err == nil && res.CacheHit {
		a.metrics.IncCacheHit("redirect")
	} else {
		a.metrics.IncCacheMiss("redirect")
	}
	if err != nil {
		a.log.Error("redirect lookup failed",
			slog.String("route", "redirect"),
			slog.String("error", err.Error()),
		)
		httpx.WriteError(w, http.StatusServiceUnavailable, "service_unavailable", "service temporarily unavailable")
		return
	}
	if res.Kind != service.ResolveFound {
		httpx.WriteError(w, http.StatusNotFound, "not_found", "short link not found")
		return
	}
	// 302 Found (not 301) so browsers do not cache the mapping and takedown /
	// click analytics keep working accurately. No HTML body is written.
	h.Set("Location", res.LongURL)
	w.WriteHeader(http.StatusFound)
}

// handleDelete implements DELETE /api/v1/urls/{code}: disable in Postgres and
// actively purge Redis. If the purge fails the row is already disabled, and
// the endpoint returns 503 so the idempotent DELETE can be retried.
func (a *App) handleDelete(w http.ResponseWriter, r *http.Request) {
	h := w.Header()
	h.Set("Cache-Control", "no-store")
	code := r.PathValue("code")
	if err := a.service.Delete(r.Context(), code); err != nil {
		a.writeServiceError(w, "delete", err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// writeServiceError maps service-layer errors to structured JSON responses.
// Internal error strings are logged (never with request bodies) and replaced
// by a generic message in the response.
func (a *App) writeServiceError(w http.ResponseWriter, route string, err error) {
	var ve *service.ValidationError
	switch {
	case errors.As(err, &ve):
		httpx.WriteError(w, http.StatusBadRequest, "invalid_request", ve.Error())
	case errors.Is(err, service.ErrAliasTaken):
		httpx.WriteError(w, http.StatusConflict, "alias_taken", "alias is already in use")
	case errors.Is(err, service.ErrNotFound):
		httpx.WriteError(w, http.StatusNotFound, "not_found", "short link not found")
	case errors.Is(err, service.ErrCachePurgeFailed):
		a.log.Error("cache purge failed after disabling url",
			slog.String("route", route),
			slog.String("error", err.Error()),
		)
		httpx.WriteError(w, http.StatusServiceUnavailable, "cache_purge_failed", "link disabled but cache purge failed; retry the request")
	default:
		a.log.Error("request failed",
			slog.String("route", route),
			slog.String("error", err.Error()),
		)
		httpx.WriteError(w, http.StatusInternalServerError, "internal_error", "internal server error")
	}
}

// handleHealthz is a liveness probe: it only proves the process is serving and
// deliberately does not touch Redis or Postgres.
func (a *App) handleHealthz(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	httpx.WriteJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

// readyCheckResult is one dependency's readiness outcome.
type readyCheckResult struct {
	Name string `json:"name"`
	OK   bool   `json:"ok"`
}

// handleReadyz probes Redis and every Postgres shard concurrently with a short
// timeout. It returns 200 only when all dependencies answered. Failure details
// are reduced to ok/not-ok per dependency so no DSNs or hostnames leak.
func (a *App) handleReadyz(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	ctx, cancel := context.WithTimeout(r.Context(), readinessCheckTimeout)
	defer cancel()

	type outcome struct {
		idx int
		ok  bool
	}
	results := make([]readyCheckResult, len(a.readyChecks))
	ch := make(chan outcome, len(a.readyChecks))
	for i, rc := range a.readyChecks {
		results[i].Name = rc.name
		go func(i int, check func(context.Context) error) {
			ch <- outcome{idx: i, ok: check(ctx) == nil}
		}(i, rc.check)
	}
	allOK := true
	for range a.readyChecks {
		o := <-ch
		results[o.idx].OK = o.ok
		if !o.ok {
			allOK = false
		}
	}
	if !allOK {
		httpx.WriteJSON(w, http.StatusServiceUnavailable, map[string]any{
			"status": "unavailable",
			"checks": results,
		})
		return
	}
	httpx.WriteJSON(w, http.StatusOK, map[string]any{
		"status": "ok",
		"checks": results,
	})
}

// handleMetrics refreshes the circuit breaker gauge for every rate-limited
// route and then serves the Prometheus text exposition.
func (a *App) handleMetrics(w http.ResponseWriter, r *http.Request) {
	state := float64(a.limiter.BreakerState())
	for _, rc := range []limiter.RouteConfig{a.cfg.Redirect, a.cfg.Shorten, a.cfg.Delete} {
		a.metrics.SetCircuitBreakerState(rc.Route, state)
	}
	a.metrics.Handler().ServeHTTP(w, r)
}
