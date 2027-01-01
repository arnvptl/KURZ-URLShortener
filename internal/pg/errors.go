// Package pg is a minimal PostgreSQL v3 wire-protocol driver built on the Go
// standard library only. It speaks the simple query protocol, supports
// trust/cleartext/MD5/SCRAM-SHA-256 authentication, performs client-side
// literal interpolation of $1..$n placeholders, and exposes a small
// concurrency-safe connection pool.
//
// Deliberately out of scope: TLS/SSL, COPY, LISTEN/NOTIFY, binary result
// formats, prepared statements, the extended query protocol, and automatic
// retries after a query may have reached the server.
package pg

import (
	"errors"
	"fmt"
)

// ErrNoRows is returned by QueryRow when the query produced zero rows.
var ErrNoRows = errors.New("pg: no rows")

// ErrClosed is returned by operations on a DB that has been closed, and to
// goroutines that were waiting for a connection when Close was called.
var ErrClosed = errors.New("pg: database is closed")

// Error is an error reported by the PostgreSQL server (ErrorResponse).
type Error struct {
	Severity string // e.g. "ERROR", "FATAL"
	Code     string // SQLSTATE, e.g. "23505"
	Message  string
	Detail   string
}

// Error implements error, e.g. `pg: ERROR 23505: duplicate key ...`.
func (e *Error) Error() string {
	sev := e.Severity
	if sev == "" {
		sev = "ERROR"
	}
	if e.Detail != "" {
		return fmt.Sprintf("pg: %s %s: %s (%s)", sev, e.Code, e.Message, e.Detail)
	}
	return fmt.Sprintf("pg: %s %s: %s", sev, e.Code, e.Message)
}

// IsUniqueViolation reports whether err is a PostgreSQL unique_violation
// (SQLSTATE 23505).
func IsUniqueViolation(err error) bool {
	var pgErr *Error
	return errors.As(err, &pgErr) && pgErr.Code == "23505"
}
