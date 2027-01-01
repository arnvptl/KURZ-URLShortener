package httpx

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestWriteErrorShape(t *testing.T) {
	rec := httptest.NewRecorder()
	WriteError(rec, http.StatusTooManyRequests, "rate_limited", "rate limit exceeded; retry later")

	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("status = %d; want 429", rec.Code)
	}
	if ct := rec.Header().Get("Content-Type"); ct != "application/json; charset=utf-8" {
		t.Fatalf("Content-Type = %q", ct)
	}
	if got := rec.Header().Get("X-Content-Type-Options"); got != "nosniff" {
		t.Fatalf("X-Content-Type-Options = %q", got)
	}
	if got := rec.Header().Get("Content-Length"); got == "" {
		t.Fatal("Content-Length header not set")
	}

	var body ErrorBody
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("response is not valid JSON: %v (%q)", err, rec.Body.String())
	}
	if body.Error.Code != "rate_limited" || body.Error.Message != "rate limit exceeded; retry later" {
		t.Fatalf("body = %+v", body)
	}
	// Exactly one top-level key: nothing internal should ride along.
	var raw map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &raw); err != nil {
		t.Fatal(err)
	}
	if len(raw) != 1 {
		t.Fatalf("top-level keys = %v; want only error", raw)
	}
}

func TestWriteErrorEscapesHTMLAndNewlines(t *testing.T) {
	rec := httptest.NewRecorder()
	WriteError(rec, http.StatusBadRequest, "bad_request", "bad <value> & \"quoted\"\nline")
	if strings.Contains(rec.Body.String(), "<value>") {
		t.Fatalf("message was not JSON-escaped: %s", rec.Body.String())
	}
	var body ErrorBody
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if body.Error.Message != "bad <value> & \"quoted\"\nline" {
		t.Fatalf("round-trip message = %q", body.Error.Message)
	}
}

func TestWriteJSONSuccessShape(t *testing.T) {
	rec := httptest.NewRecorder()
	WriteJSON(rec, http.StatusCreated, map[string]string{"code": "Ab12Cd3"})
	if rec.Code != http.StatusCreated {
		t.Fatalf("status = %d; want 201", rec.Code)
	}
	if !strings.HasPrefix(rec.Header().Get("Content-Type"), "application/json") {
		t.Fatalf("Content-Type = %q", rec.Header().Get("Content-Type"))
	}
	if got := rec.Header().Get("Content-Length"); got != "18" {
		t.Fatalf("Content-Length = %q; want 18", got)
	}
	if rec.Body.String() != `{"code":"Ab12Cd3"}` {
		t.Fatalf("body = %q", rec.Body.String())
	}
}
