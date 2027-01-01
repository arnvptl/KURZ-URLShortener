package limiter

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net/url"
	"strings"
)

// Redis key layout (all keys use a Redis Cluster hash tag so that every key a
// single script touches maps to one slot):
//
//	token bucket:    rl:{<route>:<subject>}:tb
//	sliding window:  rl:{<route>:<subject>}:sw   (base key; sliding_window.lua
//	                                                appends ":<windowIndex>" and
//	                                                ":<windowIndex-1>", which
//	                                                keeps the same tag and slot)
//
// The subject is escaped with url.QueryEscape so it can never contain "{", "}"
// or whitespace, and very long subjects are replaced by a hash so keys stay
// bounded. The route name is validated separately by RouteConfig.Validate and
// may not contain ":" or braces, so route/subject pairs cannot collide.
const (
	keyPrefix            = "rl:"
	maxInlineSubjectLen  = 128
	hashedSubjectPrefix  = "h:"
	unknownSubject       = "unknown"
	tokenBucketKeySuffix = ":tb"
	slidingBaseKeySuffix = ":sw"
)

// normalizeSubject trims the subject and substitutes a placeholder for empty
// input. It never returns an empty string.
func normalizeSubject(subject string) string {
	s := strings.TrimSpace(subject)
	if s == "" {
		return unknownSubject
	}
	return s
}

// escapeSubject makes a subject safe to embed inside a hash tag and keeps the
// resulting key bounded. url.QueryEscape percent-encodes "{", "}", ":" and all
// control characters, so the only "{" and "}" in the final key are the hash
// tag delimiters added by the key builders below.
func escapeSubject(subject string) string {
	s := normalizeSubject(subject)
	if len(s) > maxInlineSubjectLen {
		sum := sha256.Sum256([]byte(s))
		return hashedSubjectPrefix + hex.EncodeToString(sum[:16])
	}
	return url.QueryEscape(s)
}

// hashTag returns the "<route>:<subject>" tag placed inside "{...}".
func hashTag(route, subject string) (string, error) {
	if !routeNameRE.MatchString(route) {
		return "", fmt.Errorf("limiter: invalid route name %q", route)
	}
	return route + ":" + escapeSubject(subject), nil
}

// tokenBucketKey returns the single key used by token_bucket.lua.
func tokenBucketKey(route, subject string) (string, error) {
	tag, err := hashTag(route, subject)
	if err != nil {
		return "", err
	}
	return keyPrefix + "{" + tag + "}" + tokenBucketKeySuffix, nil
}

// slidingWindowBaseKey returns the base key passed as KEYS[1] to
// sliding_window.lua. The script derives "<base>:<index>" and
// "<base>:<index-1>" inside Lua; both inherit the "{route:subject}" tag.
func slidingWindowBaseKey(route, subject string) (string, error) {
	tag, err := hashTag(route, subject)
	if err != nil {
		return "", err
	}
	return keyPrefix + "{" + tag + "}" + slidingBaseKeySuffix, nil
}
