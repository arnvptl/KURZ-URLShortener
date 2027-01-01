package service

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net/url"
	"regexp"
	"strings"
	"unicode"
	"unicode/utf8"
)

// Input limits shared by validation and handlers.
const (
	// MaxURLLength is the maximum accepted long URL length in bytes.
	MaxURLLength = 2048
	// MaxTTLSeconds bounds ttl_seconds (about 10 years).
	MaxTTLSeconds = 10 * 365 * 24 * 3600
	// MaxClickReferrerLen and MaxClickUserAgentLen bound click metadata bytes.
	MaxClickReferrerLen  = 512
	MaxClickUserAgentLen = 256
)

var (
	aliasRE = regexp.MustCompile(`^[A-Za-z0-9_-]{3,32}$`)
	codeRE  = regexp.MustCompile(`^[A-Za-z0-9_-]{1,32}$`)
)

// reservedCodes cannot be used as aliases or generated codes because they
// would be shadowed by static routes (GET /metrics, /healthz, /readyz, /api/...).
// Comparison is case-insensitive so "Metrics" cannot confuse humans either.
var reservedCodes = map[string]struct{}{
	"api":     {},
	"metrics": {},
	"healthz": {},
	"readyz":  {},
}

// ValidationError describes a client input problem. Handlers map it to 400.
type ValidationError struct {
	Field   string
	Message string
}

func (e *ValidationError) Error() string {
	return fmt.Sprintf("invalid %s: %s", e.Field, e.Message)
}

// ValidateLongURL checks that raw is an absolute http or https URL with a host,
// contains no whitespace or control characters, and is at most MaxURLLength
// bytes. It returns the trimmed URL.
func ValidateLongURL(raw string) (string, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return "", &ValidationError{Field: "url", Message: "must not be empty"}
	}
	if len(s) > MaxURLLength {
		return "", &ValidationError{Field: "url", Message: fmt.Sprintf("must be at most %d bytes", MaxURLLength)}
	}
	if !utf8.ValidString(s) {
		return "", &ValidationError{Field: "url", Message: "must be valid UTF-8"}
	}
	for _, r := range s {
		if r <= 0x20 || r == 0x7f || unicode.IsSpace(r) || unicode.IsControl(r) {
			return "", &ValidationError{Field: "url", Message: "must not contain whitespace or control characters (percent-encode them)"}
		}
	}
	u, err := url.ParseRequestURI(s)
	if err != nil {
		return "", &ValidationError{Field: "url", Message: "must be a valid absolute URL"}
	}
	scheme := strings.ToLower(u.Scheme)
	if scheme != "http" && scheme != "https" {
		return "", &ValidationError{Field: "url", Message: "scheme must be http or https"}
	}
	if u.Host == "" || u.Hostname() == "" {
		return "", &ValidationError{Field: "url", Message: "must include a host"}
	}
	return s, nil
}

// ValidateAlias checks an optional custom alias: 3-32 characters from
// [A-Za-z0-9_-] and not a reserved route name.
func ValidateAlias(alias string) error {
	if alias == "" {
		return &ValidationError{Field: "alias", Message: "must not be empty"}
	}
	if !aliasRE.MatchString(alias) {
		return &ValidationError{Field: "alias", Message: "must be 3-32 characters of A-Z, a-z, 0-9, '_' or '-'"}
	}
	if isReservedCode(alias) {
		return &ValidationError{Field: "alias", Message: "alias is reserved"}
	}
	return nil
}

// ValidateTTLSeconds checks an optional TTL. nil means no expiry; otherwise the
// value must be between 1 second and MaxTTLSeconds.
func ValidateTTLSeconds(ttl *int64) error {
	if ttl == nil {
		return nil
	}
	if *ttl < 1 || *ttl > MaxTTLSeconds {
		return &ValidationError{Field: "ttl_seconds", Message: fmt.Sprintf("must be between 1 and %d", MaxTTLSeconds)}
	}
	return nil
}

func isReservedCode(code string) bool {
	_, ok := reservedCodes[strings.ToLower(code)]
	return ok
}

// validCode reports whether code is syntactically usable for a lookup. Codes
// are case-sensitive (Base62). Invalid codes are treated as 404 without
// touching Redis or Postgres.
func validCode(code string) bool {
	return codeRE.MatchString(code)
}

// HashIP returns a salted, truncated SHA-256 digest of the client IP. Raw IP
// addresses are never stored in click_events.
func HashIP(salt, ip string) string {
	if ip == "" {
		return ""
	}
	sum := sha256.Sum256([]byte(salt + "|" + ip))
	return hex.EncodeToString(sum[:16])
}

// SanitizeClickText strips control characters, replaces invalid UTF-8 and
// truncates the result to at most maxBytes without splitting a rune. It is
// applied to attacker-controlled headers (Referer, User-Agent) before they are
// queued for analytics storage.
func SanitizeClickText(s string, maxBytes int) string {
	if maxBytes <= 0 {
		return ""
	}
	s = strings.ToValidUTF8(s, "")
	var b strings.Builder
	for _, r := range s {
		if r == '\n' || r == '\r' || r == '\t' {
			r = ' '
		}
		if unicode.IsControl(r) {
			continue
		}
		n := utf8.RuneLen(r)
		if n < 0 {
			continue
		}
		if b.Len()+n > maxBytes {
			break
		}
		b.WriteRune(r)
	}
	return b.String()
}
