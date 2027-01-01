package pg

import (
	"errors"
	"fmt"
	"net"
	"net/url"
	"strings"
	"time"
)

// Config configures a DB.
type Config struct {
	DSN            string        // postgres://user:password@host:port/dbname?sslmode=disable  (also accept postgresql://). Percent-decoding of user/password must work.
	MaxOpenConns   int           // default 8
	ConnectTimeout time.Duration // default 2s
	OpTimeout      time.Duration // default 5s: upper bound per operation when ctx has no earlier deadline
}

const (
	defaultMaxOpenConns   = 8
	defaultConnectTimeout = 2 * time.Second
	defaultOpTimeout      = 5 * time.Second
	defaultPort           = "5432"
	defaultAppName        = "shortener"
)

// dsnConfig is the validated, normalized form of Config.DSN.
type dsnConfig struct {
	host     string
	port     string
	user     string
	password string
	database string
	appName  string

	addr string // host:port, ready for net.Dial
}

// parseDSN parses and validates a postgres:// or postgresql:// URL. It performs
// no network I/O.
//
// Accepted query parameters:
//   - sslmode: must be absent or "disable" (TLS is not implemented)
//   - application_name: overrides the default "shortener"
//
// Any other query parameter is rejected so that security-relevant options
// (sslrootcert, ssl=true, ...) cannot be silently ignored.
func parseDSN(raw string) (*dsnConfig, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil, errors.New("pg: empty DSN")
	}
	u, err := url.Parse(raw)
	if err != nil {
		// url.Parse reports a malformed port separately from other syntax
		// errors; keep the "bad port" wording stable for callers and logs.
		if strings.Contains(err.Error(), "invalid port") {
			return nil, fmt.Errorf("pg: invalid DSN: bad port: %w", err)
		}
		return nil, fmt.Errorf("pg: invalid DSN: %w", err)
	}
	switch strings.ToLower(u.Scheme) {
	case "postgres", "postgresql":
	default:
		return nil, fmt.Errorf("pg: invalid DSN: unsupported scheme %q (want postgres or postgresql)", u.Scheme)
	}
	if u.Opaque != "" || u.Host == "" {
		return nil, errors.New("pg: invalid DSN: missing host")
	}

	host := u.Hostname()
	if host == "" {
		return nil, errors.New("pg: invalid DSN: missing host")
	}
	port := u.Port()
	if port == "" {
		port = defaultPort
	} else if err := validatePort(port); err != nil {
		return nil, err
	}

	var user, password string
	if u.User != nil {
		user = u.User.Username()
		password, _ = u.User.Password()
	}
	if user == "" {
		return nil, errors.New("pg: invalid DSN: missing user")
	}

	// The database name is the percent-encoded path without its leading slash.
	var database string
	if p := u.EscapedPath(); len(p) > 1 {
		database, err = url.PathUnescape(p[1:])
		if err != nil {
			return nil, fmt.Errorf("pg: invalid DSN: bad database name: %w", err)
		}
	}
	if database == "" || strings.ContainsRune(database, '/') {
		return nil, errors.New("pg: invalid DSN: missing or invalid database name")
	}

	appName := defaultAppName
	q, err := url.ParseQuery(u.RawQuery)
	if err != nil {
		return nil, fmt.Errorf("pg: invalid DSN query: %w", err)
	}
	for key, vals := range q {
		v := ""
		if len(vals) > 0 {
			v = vals[len(vals)-1]
		}
		switch key {
		case "sslmode":
			// Match libpq-style values case-insensitively ("disable", "Disable").
			if strings.ToLower(v) != "disable" {
				return nil, fmt.Errorf("pg: unsupported sslmode %q (only \"disable\" is supported)", v)
			}
		case "application_name":
			if strings.ContainsRune(v, 0) {
				return nil, errors.New("pg: invalid DSN: application_name contains NUL")
			}
			if v != "" {
				appName = v
			}
		default:
			return nil, fmt.Errorf("pg: unsupported DSN parameter %q", key)
		}
	}

	for _, f := range [...]struct{ name, val string }{
		{"user", user}, {"password", password}, {"database", database}, {"application_name", appName},
	} {
		if strings.ContainsRune(f.val, 0) {
			return nil, fmt.Errorf("pg: invalid DSN: %s contains a NUL byte", f.name)
		}
	}

	return &dsnConfig{
		host:     host,
		port:     port,
		user:     user,
		password: password,
		database: database,
		appName:  appName,
		addr:     net.JoinHostPort(host, port),
	}, nil
}

func validatePort(port string) error {
	n := 0
	for i := 0; i < len(port); i++ {
		ch := port[i]
		if ch < '0' || ch > '9' {
			return fmt.Errorf("pg: invalid DSN: bad port %q", port)
		}
		n = n*10 + int(ch-'0')
		if n > 65535 {
			return fmt.Errorf("pg: invalid DSN: port %q out of range", port)
		}
	}
	if n == 0 {
		return fmt.Errorf("pg: invalid DSN: bad port %q", port)
	}
	return nil
}

func normalizeConfig(cfg Config) (dsn *dsnConfig, maxOpen int, connectTimeout, opTimeout time.Duration, err error) {
	dsn, err = parseDSN(cfg.DSN)
	if err != nil {
		return nil, 0, 0, 0, err
	}
	maxOpen = cfg.MaxOpenConns
	if maxOpen <= 0 {
		maxOpen = defaultMaxOpenConns
	}
	connectTimeout = cfg.ConnectTimeout
	if connectTimeout <= 0 {
		connectTimeout = defaultConnectTimeout
	}
	opTimeout = cfg.OpTimeout
	if opTimeout <= 0 {
		opTimeout = defaultOpTimeout
	}
	return dsn, maxOpen, connectTimeout, opTimeout, nil
}
