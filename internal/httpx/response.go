// Package httpx holds tiny HTTP helpers shared by the API handlers so every
// error response has the same structured JSON shape and never leaks internals.
package httpx

import (
	"encoding/json"
	"net/http"
	"strconv"
)

// ErrorDetail is the machine-readable error payload.
type ErrorDetail struct {
	// Code is a stable, low-cardinality identifier such as "rate_limited".
	Code string `json:"code"`
	// Message is a short human-readable explanation safe to show to clients.
	Message string `json:"message"`
}

// ErrorBody is the envelope for every non-2xx JSON response:
//
//	{"error":{"code":"rate_limited","message":"..."}}
type ErrorBody struct {
	Error ErrorDetail `json:"error"`
}

// WriteError writes a structured JSON error response. It sets
// Content-Type, X-Content-Type-Options and, if body is already known, the
// status code. It intentionally never includes stack traces, request bodies
// or internal error strings.
func WriteError(w http.ResponseWriter, status int, code, message string) {
	WriteJSON(w, status, ErrorBody{Error: ErrorDetail{Code: code, Message: message}})
}

// WriteJSON marshals v before writing any bytes so a marshaling failure cannot
// leave a half-written response. It sets the standard JSON headers.
func WriteJSON(w http.ResponseWriter, status int, v any) {
	payload, err := json.Marshal(v)
	if err != nil {
		// All callers pass plain structs, so this is unreachable in practice.
		// Fall back to a static 500 without echoing the marshaling error.
		status = http.StatusInternalServerError
		payload = []byte(`{"error":{"code":"internal_error","message":"internal server error"}}`)
	}
	h := w.Header()
	h.Set("Content-Type", "application/json; charset=utf-8")
	h.Set("X-Content-Type-Options", "nosniff")
	h.Set("Content-Length", strconv.Itoa(len(payload)))
	w.WriteHeader(status)
	_, _ = w.Write(payload)
}
