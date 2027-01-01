package config

import (
	"log/slog"
	"strings"
	"testing"
	"time"
)

func baseEnv() map[string]string {
	return map[string]string{
		"CODE_PERMUTATION_KEY": "0123456789abcdef-secret",
		"POSTGRES_SHARD_0_DSN": "postgres://u:p@shard-0:5432/db?sslmode=disable",
		"POSTGRES_SHARD_1_DSN": "postgres://u:p@shard-1:5432/db?sslmode=disable",
		"POSTGRES_SHARD_2_DSN": "postgres://u:p@shard-2:5432/db?sslmode=disable",
	}
}

func lookupFrom(m map[string]string) LookupFunc {
	return func(k string) (string, bool) {
		v, ok := m[k]
		return v, ok
	}
}

func TestLoadDefaultsFromMinimalEnvironment(t *testing.T) {
	cfg, err := LoadFrom(lookupFrom(baseEnv()))
	if err != nil {
		t.Fatalf("LoadFrom: %v", err)
	}
	if cfg.HTTPAddr != ":8080" || cfg.PublicBaseURL != "http://localhost:8080" {
		t.Errorf("addr/base = %q %q", cfg.HTTPAddr, cfg.PublicBaseURL)
	}
	if cfg.LogLevel != slog.LevelInfo {
		t.Errorf("log level = %v; want info", cfg.LogLevel)
	}
	if cfg.TrustProxyHeaders {
		t.Error("TrustProxyHeaders default = true; want false")
	}
	if string(cfg.PermutationKey) != baseEnv()["CODE_PERMUTATION_KEY"] {
		t.Errorf("permutation key = %q", cfg.PermutationKey)
	}
	if len(cfg.Shards) != 3 {
		t.Fatalf("shards = %d; want 3", len(cfg.Shards))
	}
	for i, id := range []string{"shard-0", "shard-1", "shard-2"} {
		sh, ok := cfg.Shards[id]
		if !ok {
			t.Fatalf("missing shard %s", id)
		}
		if sh.ID != id || sh.DSN == "" || sh.MaxOpenConns != DefaultPostgresMaxOpenConns {
			t.Errorf("shard %s = %+v", id, sh)
		}
		if sh.ConnectTimeout != DefaultPostgresConnectTO || sh.OpTimeout != DefaultPostgresOpTO {
			t.Errorf("shard %s timeouts = %v/%v", id, sh.ConnectTimeout, sh.OpTimeout)
		}
		_ = i
	}
	if cfg.Redis.Addr != "localhost:6379" || cfg.Redis.DB != 0 || cfg.Redis.PoolSize != 32 || cfg.Redis.Password != "" {
		t.Errorf("redis = %+v", cfg.Redis)
	}
	// Redirect: token_bucket + fail_open.
	if cfg.Redirect.Route != "redirect" || cfg.Redirect.Algorithm != "token_bucket" || cfg.Redirect.FailurePolicy != "fail_open" {
		t.Errorf("redirect route = %+v", cfg.Redirect)
	}
	if cfg.Redirect.Burst != 200 || cfg.Redirect.RefillRate != 100 {
		t.Errorf("redirect limits = burst %d refill %v", cfg.Redirect.Burst, cfg.Redirect.RefillRate)
	}
	// Shorten: sliding_window_counter + fail_closed.
	if cfg.Shorten.Route != "shorten" || cfg.Shorten.Algorithm != "sliding_window_counter" || cfg.Shorten.FailurePolicy != "fail_closed" {
		t.Errorf("shorten route = %+v", cfg.Shorten)
	}
	if cfg.Shorten.Limit != 30 || cfg.Shorten.Window != time.Minute {
		t.Errorf("shorten limits = %d/%v", cfg.Shorten.Limit, cfg.Shorten.Window)
	}
	if cfg.Delete.Route != "delete" || cfg.Delete.Algorithm != "sliding_window_counter" || cfg.Delete.FailurePolicy != "fail_closed" {
		t.Errorf("delete route = %+v", cfg.Delete)
	}
	if cfg.Analytics.QueueCapacity != 8192 || cfg.Analytics.BatchSize != 500 || cfg.Analytics.FlushInterval != time.Second || cfg.Analytics.WriteTimeout != 5*time.Second {
		t.Errorf("analytics = %+v", cfg.Analytics)
	}
	if cfg.Server.ShutdownTimeout != 15*time.Second || cfg.Server.ReadHeaderTimeout != 5*time.Second {
		t.Errorf("server = %+v", cfg.Server)
	}
}

func TestLoadOverrides(t *testing.T) {
	env := baseEnv()
	env["HTTP_ADDR"] = "127.0.0.1:9090"
	env["PUBLIC_BASE_URL"] = "https://sho.rt"
	env["LOG_LEVEL"] = "DEBUG"
	env["TRUST_PROXY_HEADERS"] = "true"
	env["IP_HASH_SALT"] = "pepper"
	env["POSTGRES_MAX_OPEN_CONNS"] = "24"
	env["POSTGRES_CONNECT_TIMEOUT"] = "750ms"
	env["POSTGRES_OP_TIMEOUT"] = "3s"
	env["REDIS_ADDR"] = "redis:6379"
	env["REDIS_USERNAME"] = "app"
	env["REDIS_PASSWORD"] = "s3cret"
	env["REDIS_DB"] = "2"
	env["REDIS_POOL_SIZE"] = "64"
	env["REDIRECT_RATE_LIMIT_BURST"] = "200000"
	env["REDIRECT_RATE_LIMIT_REFILL_PER_SEC"] = "150000.5"
	env["SHORTEN_RATE_LIMIT"] = "1000"
	env["SHORTEN_RATE_WINDOW"] = "30s"
	env["DELETE_RATE_LIMIT"] = "5"
	env["DELETE_RATE_WINDOW"] = "2m"
	env["ANALYTICS_QUEUE_CAPACITY"] = "4096"
	env["ANALYTICS_BATCH_SIZE"] = "250"
	env["ANALYTICS_FLUSH_INTERVAL"] = "250ms"
	env["ANALYTICS_WRITE_TIMEOUT"] = "2s"

	cfg, err := LoadFrom(lookupFrom(env))
	if err != nil {
		t.Fatalf("LoadFrom: %v", err)
	}
	if cfg.HTTPAddr != "127.0.0.1:9090" || cfg.PublicBaseURL != "https://sho.rt" || cfg.LogLevel != slog.LevelDebug || !cfg.TrustProxyHeaders || cfg.IPHashSalt != "pepper" {
		t.Errorf("basic overrides not applied: %+v", cfg)
	}
	sh := cfg.Shards["shard-1"]
	if sh.MaxOpenConns != 24 || sh.ConnectTimeout != 750*time.Millisecond || sh.OpTimeout != 3*time.Second || sh.DSN != env["POSTGRES_SHARD_1_DSN"] {
		t.Errorf("shard override = %+v", sh)
	}
	if cfg.Redis != (Redis{Addr: "redis:6379", Username: "app", Password: "s3cret", DB: 2, PoolSize: 64}) {
		t.Errorf("redis = %+v", cfg.Redis)
	}
	if cfg.Redirect.Burst != 200000 || cfg.Redirect.RefillRate != 150000.5 {
		t.Errorf("redirect = %+v", cfg.Redirect)
	}
	if cfg.Shorten.Limit != 1000 || cfg.Shorten.Window != 30*time.Second {
		t.Errorf("shorten = %+v", cfg.Shorten)
	}
	if cfg.Delete.Limit != 5 || cfg.Delete.Window != 2*time.Minute {
		t.Errorf("delete = %+v", cfg.Delete)
	}
	if cfg.Analytics.QueueCapacity != 4096 || cfg.Analytics.BatchSize != 250 || cfg.Analytics.FlushInterval != 250*time.Millisecond || cfg.Analytics.WriteTimeout != 2*time.Second {
		t.Errorf("analytics = %+v", cfg.Analytics)
	}
}

func TestLoadRejectsTrailingSlashBaseURL(t *testing.T) {
	env := baseEnv()
	env["PUBLIC_BASE_URL"] = "https://sho.rt/"
	if _, err := LoadFrom(lookupFrom(env)); err == nil || !strings.Contains(err.Error(), "PUBLIC_BASE_URL") {
		t.Fatalf("error = %v; want PUBLIC_BASE_URL error", err)
	}
}

func TestLoadReportsAllMissingRequiredVariables(t *testing.T) {
	_, err := LoadFrom(lookupFrom(map[string]string{}))
	if err == nil {
		t.Fatal("LoadFrom(empty env) succeeded; want error")
	}
	msg := err.Error()
	for _, want := range []string{
		"CODE_PERMUTATION_KEY",
		"POSTGRES_SHARD_0_DSN",
		"POSTGRES_SHARD_1_DSN",
		"POSTGRES_SHARD_2_DSN",
	} {
		if !strings.Contains(msg, want) {
			t.Errorf("error does not mention %s:\n%s", want, msg)
		}
	}
}

func TestLoadValidationErrors(t *testing.T) {
	cases := []struct {
		name string
		set  map[string]string
		want string
	}{
		{"short permutation key", map[string]string{"CODE_PERMUTATION_KEY": "too-short"}, "CODE_PERMUTATION_KEY"},
		{"non-integer limit", map[string]string{"SHORTEN_RATE_LIMIT": "lots"}, "SHORTEN_RATE_LIMIT"},
		{"zero burst", map[string]string{"REDIRECT_RATE_LIMIT_BURST": "0"}, "REDIRECT_RATE_LIMIT_BURST"},
		{"burst too large", map[string]string{"REDIRECT_RATE_LIMIT_BURST": "10000001"}, "REDIRECT_RATE_LIMIT_BURST"},
		{"nan refill", map[string]string{"REDIRECT_RATE_LIMIT_REFILL_PER_SEC": "NaN"}, "REDIRECT_RATE_LIMIT_REFILL_PER_SEC"},
		{"zero refill", map[string]string{"REDIRECT_RATE_LIMIT_REFILL_PER_SEC": "0"}, "REDIRECT_RATE_LIMIT_REFILL_PER_SEC"},
		{"bad duration", map[string]string{"SHORTEN_RATE_WINDOW": "1minute"}, "SHORTEN_RATE_WINDOW"},
		{"window too long", map[string]string{"SHORTEN_RATE_WINDOW": "2h"}, "SHORTEN_RATE_WINDOW"},
		{"bad bool", map[string]string{"TRUST_PROXY_HEADERS": "yes"}, "TRUST_PROXY_HEADERS"},
		{"bad log level", map[string]string{"LOG_LEVEL": "verbose"}, "LOG_LEVEL"},
		{"bad base url", map[string]string{"PUBLIC_BASE_URL": "sho.rt"}, "PUBLIC_BASE_URL"},
		{"bad redis db", map[string]string{"REDIS_DB": "16"}, "REDIS_DB"},
		{"analytics batch exceeds capacity", map[string]string{"ANALYTICS_QUEUE_CAPACITY": "10", "ANALYTICS_BATCH_SIZE": "11"}, "ANALYTICS_BATCH_SIZE"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			env := baseEnv()
			for k, v := range tc.set {
				env[k] = v
			}
			_, err := LoadFrom(lookupFrom(env))
			if err == nil {
				t.Fatalf("LoadFrom succeeded; want error mentioning %s", tc.want)
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Errorf("error = %q; want substring %q", err.Error(), tc.want)
			}
		})
	}
}
