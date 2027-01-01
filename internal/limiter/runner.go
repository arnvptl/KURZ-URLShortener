package limiter

import (
	"context"

	"shortener/internal/redisclient"
)

// ScriptRunner is the minimal Redis surface the limiter needs. Production code
// uses RedisRunner (backed by internal/redisclient); tests use a fake.
//
// EvalSha must return an error whose message starts with "NOSCRIPT" when the
// script is not cached on the server; the limiter then falls back to Eval.
type ScriptRunner interface {
	EvalSha(ctx context.Context, sha string, keys []string, args ...any) (any, error)
	Eval(ctx context.Context, script string, keys []string, args ...any) (any, error)
	ScriptLoad(ctx context.Context, script string) (string, error)
}

// redisScriptRunner adapts *redisclient.Client to ScriptRunner.
type redisScriptRunner struct {
	client *redisclient.Client
}

// NewRedisRunner returns a ScriptRunner backed by the given Redis client.
func NewRedisRunner(client *redisclient.Client) ScriptRunner {
	return &redisScriptRunner{client: client}
}

func (r *redisScriptRunner) EvalSha(ctx context.Context, sha string, keys []string, args ...any) (any, error) {
	return r.client.EvalSha(ctx, sha, keys, args...)
}

func (r *redisScriptRunner) Eval(ctx context.Context, script string, keys []string, args ...any) (any, error) {
	return r.client.Eval(ctx, script, keys, args...)
}

func (r *redisScriptRunner) ScriptLoad(ctx context.Context, script string) (string, error) {
	return r.client.ScriptLoad(ctx, script)
}
