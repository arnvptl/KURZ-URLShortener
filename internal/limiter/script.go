package limiter

import (
	"context"
	"crypto/sha1" //nolint:gosec // Redis script identities are SHA-1 digests by protocol definition, not a security control.
	_ "embed"
	"encoding/hex"
	"fmt"
	"strings"
)

// The Lua sources are embedded at build time so the binary has no runtime file
// dependencies and cannot drift from the scripts that were reviewed and tested.
//
//go:embed scripts/token_bucket.lua
var tokenBucketLua string

//go:embed scripts/sliding_window.lua
var slidingWindowLua string

// script is one immutable Lua script and its Redis SHA-1 digest.
type script struct {
	name   string
	source string
	sha    string
}

// scriptSet holds the two scripts used by the limiter.
type scriptSet struct {
	tokenBucket   *script
	slidingWindow *script
}

func newScriptSet() *scriptSet {
	return &scriptSet{
		tokenBucket:   newScript("token_bucket", tokenBucketLua),
		slidingWindow: newScript("sliding_window", slidingWindowLua),
	}
}

func newScript(name, source string) *script {
	sum := sha1.Sum([]byte(source)) //nolint:gosec // see import comment.
	return &script{name: name, source: source, sha: hex.EncodeToString(sum[:])}
}

func (s *scriptSet) all() []*script {
	return []*script{s.tokenBucket, s.slidingWindow}
}

// preload registers every script in the Redis script cache with SCRIPT LOAD.
// After a successful preload, Run uses EVALSHA only. Preloading is an
// optimisation, not a correctness requirement: Run falls back to EVAL on
// NOSCRIPT, which also (re)loads the script on the server.
func (s *scriptSet) preload(ctx context.Context, runner ScriptRunner) error {
	for _, sc := range s.all() {
		sha, err := runner.ScriptLoad(ctx, sc.source)
		if err != nil {
			return fmt.Errorf("limiter: preload script %s: %w", sc.name, err)
		}
		if sha != sc.sha {
			return fmt.Errorf("limiter: preload script %s: server sha %q does not match local sha %q", sc.name, sha, sc.sha)
		}
	}
	return nil
}

// isNoScript reports whether err is Redis's "script not cached" error. It
// matches on the message prefix so it works for redisclient.Error as well as
// any wrapped or fake error.
func isNoScript(err error) bool {
	return err != nil && strings.HasPrefix(err.Error(), "NOSCRIPT")
}

// run executes sc via EVALSHA, falling back to EVAL exactly once when Redis
// replies NOSCRIPT (for example after SCRIPT FLUSH or a Redis restart). Other
// errors are returned without a fallback attempt.
func (s *scriptSet) run(ctx context.Context, runner ScriptRunner, sc *script, keys []string, args ...any) (any, error) {
	reply, err := runner.EvalSha(ctx, sc.sha, keys, args...)
	if err == nil {
		return reply, nil
	}
	if !isNoScript(err) {
		return nil, err
	}
	// EVAL sends the full source and makes Redis cache it again, so every
	// following call goes back to the fast EVALSHA path.
	reply, evalErr := runner.Eval(ctx, sc.source, keys, args...)
	if evalErr != nil {
		return nil, fmt.Errorf("limiter: EVAL fallback for script %s failed: %w", sc.name, evalErr)
	}
	return reply, nil
}
