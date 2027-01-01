package limiter

import (
	"context"
	"crypto/sha1"
	"encoding/hex"
	"errors"
	"sync"
)

// recordedCall is one command observed by fakeRunner.
type recordedCall struct {
	name   string // "scriptload", "evalsha" or "eval"
	sha    string
	script string
	keys   []string
	args   []any
}

// fakeRunner implements ScriptRunner in memory. By default it emulates the
// server-side script cache: ScriptLoad and Eval cache the script, EvalSha
// returns a NOSCRIPT error until the script is cached. Hooks can override any
// command to inject errors, latency or crafted replies.
type fakeRunner struct {
	mu     sync.Mutex
	log    []recordedCall
	loaded map[string]bool

	loadHook    func(ctx context.Context, script string) (string, error)
	evalShaHook func(ctx context.Context, sha string, keys []string, args []any) (any, error)
	evalHook    func(ctx context.Context, script string, keys []string, args []any) (any, error)
	// replyFn builds the reply after the script cache check succeeds. name is
	// "evalsha" or "eval".
	replyFn func(name string, keys []string, args []any) (any, error)
}

func newFakeRunner() *fakeRunner {
	return &fakeRunner{loaded: make(map[string]bool)}
}

func fakeSHA(script string) string {
	sum := sha1.Sum([]byte(script))
	return hex.EncodeToString(sum[:])
}

func (f *fakeRunner) record(c recordedCall) {
	f.mu.Lock()
	defer f.mu.Unlock()
	c.keys = append([]string(nil), c.keys...)
	c.args = append([]any(nil), c.args...)
	f.log = append(f.log, c)
}

func (f *fakeRunner) calls() []recordedCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]recordedCall, len(f.log))
	copy(out, f.log)
	return out
}

func (f *fakeRunner) callNames() []string {
	calls := f.calls()
	names := make([]string, len(calls))
	for i, c := range calls {
		names[i] = c.name
	}
	return names
}

func (f *fakeRunner) setLoaded(sha string, loaded bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if loaded {
		f.loaded[sha] = true
	} else {
		delete(f.loaded, sha)
	}
}

func (f *fakeRunner) flushScripts() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.loaded = make(map[string]bool)
}

func (f *fakeRunner) ScriptLoad(ctx context.Context, script string) (string, error) {
	f.record(recordedCall{name: "scriptload", script: script})
	if f.loadHook != nil {
		return f.loadHook(ctx, script)
	}
	sha := fakeSHA(script)
	f.setLoaded(sha, true)
	return sha, nil
}

func (f *fakeRunner) EvalSha(ctx context.Context, sha string, keys []string, args ...any) (any, error) {
	f.record(recordedCall{name: "evalsha", sha: sha, keys: keys, args: args})
	if f.evalShaHook != nil {
		return f.evalShaHook(ctx, sha, keys, args)
	}
	f.mu.Lock()
	ok := f.loaded[sha]
	replyFn := f.replyFn
	f.mu.Unlock()
	if !ok {
		return nil, errors.New("NOSCRIPT No matching script. Please use EVAL.")
	}
	if replyFn != nil {
		return replyFn("evalsha", keys, args)
	}
	return []any{int64(1), int64(0), int64(1767225600), int64(0)}, nil
}

func (f *fakeRunner) Eval(ctx context.Context, script string, keys []string, args ...any) (any, error) {
	f.record(recordedCall{name: "eval", script: script, keys: keys, args: args})
	if f.evalHook != nil {
		return f.evalHook(ctx, script, keys, args)
	}
	sha := fakeSHA(script)
	f.mu.Lock()
	f.loaded[sha] = true
	replyFn := f.replyFn
	f.mu.Unlock()
	if replyFn != nil {
		return replyFn("eval", keys, args)
	}
	return []any{int64(1), int64(0), int64(1767225600), int64(0)}, nil
}
