package redisclient

import (
	"errors"
	"strings"
)

// Error represents an error reply returned by Redis (a RESP "-..." line).
// It is returned as the error of Do (and helpers) for RESP error replies.
// The connection that produced it remains healthy and is reused.
type Error struct {
	Msg string
}

// Error implements the error interface.
func (e *Error) Error() string { return e.Msg }

// IsNoScript reports whether err is, or wraps, a Redis error reply whose
// message starts with "NOSCRIPT". It is used to detect a missing cached Lua
// script so the caller can fall back to EVAL.
func IsNoScript(err error) bool {
	var respErr *Error
	if !errors.As(err, &respErr) || respErr == nil {
		return false
	}
	return strings.HasPrefix(respErr.Msg, "NOSCRIPT")
}
