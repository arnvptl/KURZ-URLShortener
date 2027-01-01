package pg

import (
	"strings"
	"testing"
	"time"
)

func TestParseDSNBasic(t *testing.T) {
	c, err := parseDSN("postgres://shortener:testpass@127.0.0.1:55432/shortener?sslmode=disable")
	if err != nil {
		t.Fatalf("parseDSN: %v", err)
	}
	if c.host != "127.0.0.1" || c.port != "55432" || c.addr != "127.0.0.1:55432" {
		t.Errorf("host/port/addr = %q %q %q", c.host, c.port, c.addr)
	}
	if c.user != "shortener" || c.password != "testpass" || c.database != "shortener" {
		t.Errorf("creds = %q %q %q", c.user, c.password, c.database)
	}
	if c.appName != "shortener" {
		t.Errorf("appName = %q, want default %q", c.appName, "shortener")
	}
}

func TestParseDSNPostgresqlSchemeAndDefaults(t *testing.T) {
	c, err := parseDSN("postgresql://alice@db.internal/shortener")
	if err != nil {
		t.Fatalf("parseDSN: %v", err)
	}
	if c.port != "5432" || c.addr != "db.internal:5432" {
		t.Errorf("port/addr = %q %q, want 5432 / db.internal:5432", c.port, c.addr)
	}
	if c.user != "alice" || c.password != "" || c.database != "shortener" {
		t.Errorf("creds = %q %q %q", c.user, c.password, c.database)
	}
	if c.appName != "shortener" {
		t.Errorf("appName = %q, want shortener", c.appName)
	}
}

func TestParseDSNPercentDecoding(t *testing.T) {
	dsn := "postgres://us%40er:p%40ss%3Aw%2Ford%25%23@localhost:5432/my%20db?sslmode=disable&application_name=my%20app"
	c, err := parseDSN(dsn)
	if err != nil {
		t.Fatalf("parseDSN: %v", err)
	}
	if c.user != "us@er" {
		t.Errorf("user = %q, want %q", c.user, "us@er")
	}
	if c.password != "p@ss:w/ord%#" {
		t.Errorf("password = %q, want %q", c.password, "p@ss:w/ord%#")
	}
	if c.database != "my db" {
		t.Errorf("database = %q, want %q", c.database, "my db")
	}
	if c.appName != "my app" {
		t.Errorf("appName = %q, want %q", c.appName, "my app")
	}
}

func TestParseDSNIPv6(t *testing.T) {
	c, err := parseDSN("postgres://u:p@[::1]:6543/db")
	if err != nil {
		t.Fatalf("parseDSN: %v", err)
	}
	if c.host != "::1" || c.port != "6543" || c.addr != "[::1]:6543" {
		t.Errorf("host/port/addr = %q %q %q", c.host, c.port, c.addr)
	}
}

func TestParseDSNSSLModes(t *testing.T) {
	for _, mode := range []string{"disable", "Disable", ""} {
		dsn := "postgres://u:p@localhost/db"
		if mode != "" {
			dsn += "?sslmode=" + mode
		}
		if _, err := parseDSN(dsn); err != nil {
			t.Errorf("sslmode=%q: unexpected error: %v", mode, err)
		}
	}
	for _, mode := range []string{"require", "prefer", "allow", "verify-ca", "verify-full", "bogus"} {
		_, err := parseDSN("postgres://u:p@localhost/db?sslmode=" + mode)
		if err == nil {
			t.Errorf("sslmode=%s: expected error, got nil", mode)
			continue
		}
		if !strings.Contains(err.Error(), "sslmode") {
			t.Errorf("sslmode=%s: error %q should mention sslmode", mode, err)
		}
	}
}

func TestParseDSNErrors(t *testing.T) {
	cases := []struct {
		name string
		dsn  string
		want string
	}{
		{"empty", "", "empty DSN"},
		{"whitespace", "   ", "empty DSN"},
		{"wrong scheme", "mysql://u:p@localhost/db", "unsupported scheme"},
		{"no scheme", "host=localhost user=u dbname=db", "unsupported scheme"},
		{"missing host", "postgres://u:p@/db", "missing host"},
		{"missing user", "postgres://:p@localhost/db", "missing user"},
		{"missing database", "postgres://u:p@localhost", "database"},
		{"missing database slash", "postgres://u:p@localhost/", "database"},
		{"bad port", "postgres://u:p@localhost:abc/db", "bad port"},
		{"port zero", "postgres://u:p@localhost:0/db", "bad port"},
		{"port too large", "postgres://u:p@localhost:70000/db", "out of range"},
		{"unknown param", "postgres://u:p@localhost/db?connect_timeout=5", "unsupported DSN parameter"},
		{"ssl true param", "postgres://u:p@localhost/db?ssl=true", "unsupported DSN parameter"},
		{"nul user", "postgres://u%00x:p@localhost/db", "NUL"},
		{"nul password", "postgres://u:p%00x@localhost/db", "NUL"},
		{"nul app name", "postgres://u:p@localhost/db?application_name=a%00b", "NUL"},
		{"bad escape", "postgres://u:%zz@localhost/db", "invalid DSN"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := parseDSN(tc.dsn)
			if err == nil {
				t.Fatalf("parseDSN(%q): expected error, got nil", tc.dsn)
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Errorf("parseDSN(%q) error = %q, want substring %q", tc.dsn, err, tc.want)
			}
		})
	}
}

func TestParseDSNEmptySSLMODE(t *testing.T) {
	// "?sslmode=" is an explicitly empty value: only "disable" or absent is allowed.
	if _, err := parseDSN("postgres://u:p@localhost/db?sslmode="); err == nil {
		t.Error("expected error for empty sslmode value")
	}
}

func TestNewConfigDefaultsAndOverrides(t *testing.T) {
	db, err := New(Config{DSN: "postgres://u:p@localhost:5432/db"})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer db.Close()
	if db.maxOpen != 8 || db.connectTimeout != 2*time.Second || db.opTimeout != 5*time.Second {
		t.Errorf("defaults = %d %v %v, want 8 2s 5s", db.maxOpen, db.connectTimeout, db.opTimeout)
	}

	db2, err := New(Config{
		DSN:            "postgres://u:p@localhost:5432/db",
		MaxOpenConns:   3,
		ConnectTimeout: 250 * time.Millisecond,
		OpTimeout:      1500 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer db2.Close()
	if db2.maxOpen != 3 || db2.connectTimeout != 250*time.Millisecond || db2.opTimeout != 1500*time.Millisecond {
		t.Errorf("overrides = %d %v %v, want 3 250ms 1.5s", db2.maxOpen, db2.connectTimeout, db2.opTimeout)
	}
}

func TestNewRejectsBadDSN(t *testing.T) {
	if _, err := New(Config{DSN: "postgres://u:p@localhost/db?sslmode=require"}); err == nil {
		t.Fatal("New with sslmode=require: expected error")
	}
	if _, err := New(Config{}); err == nil {
		t.Fatal("New with empty DSN: expected error")
	}
}

func TestNewDoesNotDial(t *testing.T) {
	// A DSN pointing at a closed port must not fail New (no network I/O).
	db, err := New(Config{DSN: "postgres://u:p@127.0.0.1:1/db", ConnectTimeout: 100 * time.Millisecond})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if idle, open, _ := db.Stats(); idle != 0 || open != 0 {
		t.Errorf("after New: idle=%d open=%d, want 0/0", idle, open)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}
