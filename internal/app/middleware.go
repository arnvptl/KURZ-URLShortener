package app

import (
	"encoding/json"
	"log/slog"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"

	"shortener/internal/httpx"
)

// statusWriter records the status code and whether the header was already
// sent, so the recoverer knows if it can still emit a JSON 500. When intercept
// is set (unmatched route) it also rewrites ServeMux's plain-text 404/405
// bodies into the same structured JSON envelope every other error uses.
type statusWriter struct {
	http.ResponseWriter
	status      int
	wroteHeader bool
	intercept   bool
	suppress    bool
}

func (w *statusWriter) WriteHeader(code int) {
	if w.wroteHeader {
		return
	}
	w.status = code
	w.wroteHeader = true
	if w.intercept && (code == http.StatusNotFound || code == http.StatusMethodNotAllowed) {
		// The mux has already set Allow (405) and the text/plain content type;
		// replace the body with JSON and drop the plain-text payload that the
		// mux's Write call would append.
		errCode, msg := "not_found", "resource not found"
		if code == http.StatusMethodNotAllowed {
			errCode, msg = "method_not_allowed", "method not allowed for this resource"
		}
		payload, _ := json.Marshal(httpx.ErrorBody{Error: httpx.ErrorDetail{Code: errCode, Message: msg}})
		h := w.Header()
		h.Del("Content-Length")
		h.Set("Content-Type", "application/json; charset=utf-8")
		h.Set("X-Content-Type-Options", "nosniff")
		h.Set("Cache-Control", "no-store")
		h.Set("Content-Length", strconv.Itoa(len(payload)))
		w.suppress = true
		w.ResponseWriter.WriteHeader(code)
		_, _ = w.ResponseWriter.Write(payload)
		return
	}
	w.ResponseWriter.WriteHeader(code)
}

func (w *statusWriter) Write(p []byte) (int, error) {
	if !w.wroteHeader {
		w.WriteHeader(http.StatusOK)
	}
	if w.suppress {
		return len(p), nil
	}
	return w.ResponseWriter.Write(p)
}

// Unwrap lets http.ResponseController reach the underlying writer (flushing,
// deadlines) without exposing it through this wrapper.
func (w *statusWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

// routeLabel maps a ServeMux pattern to a bounded logical route name used in
// Prometheus labels and limiter keys. Unknown routes collapse to "not_found"
// so cardinality stays bounded no matter what paths clients request.
func routeLabel(pattern string) string {
	switch pattern {
	case "GET /{code}":
		return "redirect"
	case "POST /api/v1/shorten":
		return "shorten"
	case "DELETE /api/v1/urls/{code}":
		return "delete"
	case "GET /metrics":
		return "metrics"
	case "GET /healthz":
		return "healthz"
	case "GET /readyz":
		return "readyz"
	default:
		return "not_found"
	}
}

// observe wraps the mux with panic recovery and Prometheus request metrics.
// It is the outermost handler, so even panics and 404s are counted once, under
// a bounded route label.
func (a *App) observe(mux *http.ServeMux) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		// Classify the request without running it. For matched patterns the
		// mux returns the registered pattern (for example "GET /{code}");
		// unmatched paths and 405s yield an empty pattern.
		_, pattern := mux.Handler(r)
		route := routeLabel(pattern)

		sw := &statusWriter{ResponseWriter: w, status: http.StatusOK, intercept: pattern == ""}
		defer func() {
			if rec := recover(); rec != nil {
				// Never log stack traces or request bodies on the hot path.
				a.log.Error("panic while handling request",
					slog.String("method", r.Method),
					slog.String("route", route),
				)
				if !sw.wroteHeader {
					sw.Header().Set("Cache-Control", "no-store")
					httpx.WriteError(sw, http.StatusInternalServerError, "internal_error", "internal server error")
				}
			}
			a.metrics.ObserveHTTPRequest(r.Method, route, sw.status, time.Since(start).Seconds())
		}()

		sw.Header().Set("X-Content-Type-Options", "nosniff")
		mux.ServeHTTP(sw, r)
	})
}

// clientIP extracts the client IP used as the rate-limit subject and as the
// input to the hashed click IP.
//
// Behind NGINX (TRUST_PROXY_HEADERS=true) the trusted proxy sets X-Real-IP to
// the TCP peer address it observed, overwriting any client-supplied value.
// Without that flag the header is ignored so clients cannot spoof their
// identity and bypass per-IP limits.
func clientIP(r *http.Request, trustProxy bool) string {
	if trustProxy {
		if v := strings.TrimSpace(r.Header.Get("X-Real-IP")); v != "" {
			if ip := net.ParseIP(v); ip != nil {
				return ip.String()
			}
		}
	}
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err == nil && host != "" {
		return host
	}
	if ip := net.ParseIP(strings.TrimSpace(r.RemoteAddr)); ip != nil {
		return ip.String()
	}
	return strings.TrimSpace(r.RemoteAddr)
}
