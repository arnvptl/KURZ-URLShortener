package limiter

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
)

func TestNewScriptSetComputesRedisSHAs(t *testing.T) {
	scripts := newScriptSet()
	if scripts.tokenBucket.name != "token_bucket" || scripts.slidingWindow.name != "sliding_window" {
		t.Fatalf("unexpected script names: %q, %q", scripts.tokenBucket.name, scripts.slidingWindow.name)
	}
	for _, sc := range scripts.all() {
		if sc.sha != fakeSHA(sc.source) || len(sc.sha) != 40 {
			t.Fatalf("script %s sha = %q; want 40-char sha1 %q", sc.name, sc.sha, fakeSHA(sc.source))
		}
	}
	if !strings.Contains(scripts.tokenBucket.source, "redis.call('TIME')") {
		t.Fatal("token_bucket source does not use Redis TIME")
	}
	if !strings.Contains(scripts.slidingWindow.source, "KEYS[1]") {
		t.Fatal("sliding_window source missing KEYS[1]")
	}
	if scripts.tokenBucket.sha == scripts.slidingWindow.sha {
		t.Fatal("the two scripts must have distinct SHAs")
	}
}

func TestPreloadUsesScriptLoadForBothScripts(t *testing.T) {
	scripts := newScriptSet()
	runner := newFakeRunner()
	if err := scripts.preload(context.Background(), runner); err != nil {
		t.Fatalf("preload: %v", err)
	}
	calls := runner.calls()
	if len(calls) != 2 {
		t.Fatalf("calls = %v; want two scriptload calls", runner.callNames())
	}
	if calls[0].name != "scriptload" || calls[0].script != scripts.tokenBucket.source {
		t.Fatalf("first preload call = %+v; want token_bucket source", calls[0])
	}
	if calls[1].name != "scriptload" || calls[1].script != scripts.slidingWindow.source {
		t.Fatalf("second preload call = %+v; want sliding_window source", calls[1])
	}
}

func TestPreloadReportsErrors(t *testing.T) {
	t.Run("script load error", func(t *testing.T) {
		runner := newFakeRunner()
		runner.loadHook = func(_ context.Context, script string) (string, error) {
			if script == slidingWindowLua {
				return "", errors.New("ERR loading scripts is not allowed")
			}
			return fakeSHA(script), nil
		}
		err := newScriptSet().preload(context.Background(), runner)
		if err == nil || !strings.Contains(err.Error(), "sliding_window") {
			t.Fatalf("preload error = %v; want error naming sliding_window", err)
		}
	})
	t.Run("sha mismatch", func(t *testing.T) {
		runner := newFakeRunner()
		runner.loadHook = func(_ context.Context, script string) (string, error) {
			return strings.Repeat("0", 40), nil
		}
		err := newScriptSet().preload(context.Background(), runner)
		if err == nil || !strings.Contains(err.Error(), "does not match") {
			t.Fatalf("preload error = %v; want sha mismatch error", err)
		}
	})
}

func TestRunUsesEvalShaFirstAndForwardsArguments(t *testing.T) {
	scripts := newScriptSet()
	runner := newFakeRunner()
	wantReply := []any{int64(1), int64(199), int64(1767225601), int64(0)}
	runner.replyFn = func(name string, keys []string, args []any) (any, error) {
		if name != "evalsha" {
			t.Fatalf("replyFn called for %q; want evalsha", name)
		}
		return wantReply, nil
	}
	if err := scripts.preload(context.Background(), runner); err != nil {
		t.Fatal(err)
	}
	keys := []string{"rl:{redirect:1.2.3.4}:tb"}
	reply, err := scripts.run(context.Background(), runner, scripts.tokenBucket, keys, 200, 100.0, 1)
	if err != nil {
		t.Fatalf("run: %v", err)
	}
	if len(reply.([]any)) != 4 {
		t.Fatalf("reply = %#v", reply)
	}
	names := runner.callNames()
	if len(names) != 3 || names[0] != "scriptload" || names[1] != "scriptload" || names[2] != "evalsha" {
		t.Fatalf("calls = %v; want [scriptload scriptload evalsha]", names)
	}
	last := runner.calls()[2]
	if last.sha != scripts.tokenBucket.sha {
		t.Fatalf("evalsha sha = %q; want %q", last.sha, scripts.tokenBucket.sha)
	}
	if len(last.keys) != 1 || last.keys[0] != keys[0] {
		t.Fatalf("evalsha keys = %v; want %v", last.keys, keys)
	}
	if len(last.args) != 3 || last.args[0] != 200 || last.args[1] != 100.0 || last.args[2] != 1 {
		t.Fatalf("evalsha args = %#v; want [200 100 1]", last.args)
	}
}

func TestRunFallsBackToEvalOnceOnNoScript(t *testing.T) {
	scripts := newScriptSet()
	runner := newFakeRunner() // nothing preloaded: EvalSha must return NOSCRIPT

	// First call: EVALSHA -> NOSCRIPT -> EVAL.
	reply, err := scripts.run(context.Background(), runner, scripts.slidingWindow, []string{"k"}, 1000, 10, 1)
	if err != nil {
		t.Fatalf("first run: %v", err)
	}
	if reply == nil {
		t.Fatal("first run returned nil reply")
	}
	if names := runner.callNames(); len(names) != 2 || names[0] != "evalsha" || names[1] != "eval" {
		t.Fatalf("calls after first run = %v; want [evalsha eval]", names)
	}
	calls := runner.calls()
	if calls[0].sha != scripts.slidingWindow.sha {
		t.Fatalf("evalsha sha = %q; want %q", calls[0].sha, scripts.slidingWindow.sha)
	}
	if calls[1].script != scripts.slidingWindow.source {
		t.Fatal("fallback did not send the full script source")
	}
	if len(calls[1].keys) != 1 || calls[1].keys[0] != "k" || len(calls[1].args) != 3 {
		t.Fatalf("fallback keys/args not forwarded: %+v", calls[1])
	}

	// Second call: EVAL re-cached the script, so EVALSHA succeeds and EVAL is
	// not used again.
	if _, err := scripts.run(context.Background(), runner, scripts.slidingWindow, []string{"k"}, 1000, 10, 1); err != nil {
		t.Fatalf("second run: %v", err)
	}
	names := runner.callNames()
	if len(names) != 3 || names[2] != "evalsha" {
		t.Fatalf("calls after second run = %v; want [evalsha eval evalsha]", names)
	}
}

func TestRunDoesNotFallBackOnOtherErrors(t *testing.T) {
	scripts := newScriptSet()
	runner := newFakeRunner()
	scripts.markLoaded(runner)
	wantErr := errors.New("ERR wrong number of arguments for 'evalsha' command")
	runner.evalShaHook = func(context.Context, string, []string, []any) (any, error) {
		return nil, wantErr
	}
	_, err := scripts.run(context.Background(), runner, scripts.tokenBucket, []string{"k"}, 1, 1, 1)
	if !errors.Is(err, wantErr) {
		t.Fatalf("run error = %v; want %v", err, wantErr)
	}
	for _, c := range runner.calls() {
		if c.name == "eval" {
			t.Fatal("EVAL was called for a non-NOSCRIPT error")
		}
	}
}

func TestRunReportsEvalFallbackFailure(t *testing.T) {
	scripts := newScriptSet()
	runner := newFakeRunner()
	evalErr := errors.New("ERR Error compiling script: user_script:1")
	runner.evalHook = func(context.Context, string, []string, []any) (any, error) {
		return nil, evalErr
	}
	_, err := scripts.run(context.Background(), runner, scripts.tokenBucket, []string{"k"}, 1, 1, 1)
	if !errors.Is(err, evalErr) {
		t.Fatalf("run error = %v; want wrapped %v", err, evalErr)
	}
	if !strings.Contains(err.Error(), "token_bucket") {
		t.Fatalf("fallback error does not name the script: %v", err)
	}
}

func TestRunConcurrentNoScriptFallback(t *testing.T) {
	scripts := newScriptSet()
	runner := newFakeRunner() // cold script cache

	const goroutines = 50
	var wg sync.WaitGroup
	errs := make(chan error, goroutines)
	for i := 0; i < goroutines; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := scripts.run(context.Background(), runner, scripts.tokenBucket, []string{"k"}, 200, 100, 1); err != nil {
				errs <- err
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent run failed: %v", err)
	}
	var evalsha, eval int
	for _, name := range runner.callNames() {
		switch name {
		case "evalsha":
			evalsha++
		case "eval":
			eval++
		}
	}
	if evalsha != goroutines {
		t.Fatalf("evalsha calls = %d; want %d", evalsha, goroutines)
	}
	if eval == 0 || eval > goroutines {
		t.Fatalf("eval fallback calls = %d; want between 1 and %d", eval, goroutines)
	}
}

func TestIsNoScript(t *testing.T) {
	if isNoScript(nil) {
		t.Fatal("isNoScript(nil) = true")
	}
	if !isNoScript(errors.New("NOSCRIPT No matching script. Please use EVAL.")) {
		t.Fatal("NOSCRIPT prefix not detected")
	}
	if isNoScript(errors.New("ERR NOSCRIPT in the middle")) {
		t.Fatal("non-prefix NOSCRIPT detected as script miss")
	}
}

// markLoaded makes the fake believe every lib script is cached server-side.
func (s *scriptSet) markLoaded(runner *fakeRunner) {
	for _, sc := range s.all() {
		runner.setLoaded(sc.sha, true)
	}
}
