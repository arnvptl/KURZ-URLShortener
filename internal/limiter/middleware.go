package limiter

import (
	"errors"
	"net/http"
	"strconv"

	"shortener/internal/httpx"
)

// Middleware wraps next with the rate limiter for one route. The app mounts it
// per route, so each route picks its own algorithm and failure policy:
//
//	mux.Handle("GET /{code}", must(l.Middleware(redirectCfg, redirectHandler)))
//	mux.Handle("POST /api/v1/shorten", must(l.Middleware(shortenCfg, shortenHandler)))
//
// cfg is validated once here, so per-request code cannot fail on configuration.
// next may not be nil.
func (l *Limiter) Middleware(cfg RouteConfig, next http.Handler) (http.Handler, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if next == nil {
		return nil, errors.New("limiter: nil next handler")
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		d, err := l.Allow(r.Context(), cfg, l.subject(r))
		if err != nil {
			// Validated config and normalized subjects make this unreachable in
			// practice; never leak the internal error to the client or log bodies.
			l.log.Error("rate limiter failed to evaluate request",
				"route", cfg.Route, "error", err.Error())
			httpx.WriteError(w, http.StatusInternalServerError, "internal_error", "internal server error")
			return
		}

		h := w.Header()
		h.Set("X-RateLimit-Limit", strconv.Itoa(d.Limit))
		h.Set("X-RateLimit-Remaining", strconv.Itoa(d.Remaining))
		h.Set("X-RateLimit-Reset", resetHeader(d.Reset))

		switch d.Outcome {
		case OutcomeAllowed, OutcomeDegradedAllowed:
			next.ServeHTTP(w, r)
		case OutcomeRateLimited:
			h.Set("Retry-After", strconv.FormatInt(ceilSeconds(d.RetryAfter), 10))
			httpx.WriteError(w, http.StatusTooManyRequests, "rate_limited", "rate limit exceeded; retry later")
		case OutcomeDegradedDenied:
			h.Set("Retry-After", strconv.FormatInt(ceilSeconds(d.RetryAfter), 10))
			httpx.WriteError(w, http.StatusServiceUnavailable, "rate_limiter_unavailable", "rate limiter unavailable; retry later")
		default:
			// Defensive: unknown outcome must not be treated as allowed.
			l.log.Error("rate limiter returned unknown outcome", "route", cfg.Route, "outcome", string(d.Outcome))
			httpx.WriteError(w, http.StatusInternalServerError, "internal_error", "internal server error")
		}
	}), nil
}
