package redisclient

import (
	"context"
	"errors"
	"fmt"
	"net"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestNewValidationAndDefaults(t *testing.T) {
	bad := []Config{
		{},
		{Addr: "   "},
		{Addr: "127.0.0.1:6379", DB: -1},
		{Addr: "127.0.0.1:6379", PoolSize: -1},
		{Addr: "127.0.0.1:6379", DialTimeout: -time.Second},
		{Addr: "127.0.0.1:6379", OpTimeout: -time.Second},
	}
	for i, cfg := range bad {
		c, err := New(cfg)
		if err == nil {
			_ = c.Close()
			t.Errorf("case %d: New(%+v) succeeded, want validation error", i, cfg)
		}
	}

	c, err := New(Config{Addr: "127.0.0.1:6379"})
	if err != nil {
		t.Fatalf("New with defaults: %v", err)
	}
	defer c.Close()
	if c.cfg.PoolSize != 16 {
		t.Errorf("default PoolSize = %d, want 16", c.cfg.PoolSize)
	}
	if c.cfg.DialTimeout != 2*time.Second {
		t.Errorf("default DialTimeout = %s, want 2s", c.cfg.DialTimeout)
	}
	if c.cfg.OpTimeout != 3*time.Second {
		t.Errorf("default OpTimeout = %s, want 3s", c.cfg.OpTimeout)
	}
	if c.cfg.Addr != "127.0.0.1:6379" {
		t.Errorf("Addr = %q, want 127.0.0.1:6379", c.cfg.Addr)
	}
}

func TestNewDoesNotDial(t *testing.T) {
	srv := startFakeServer(t, func(_ int, args []string) []byte { return respSimple("PONG") })
	c, err := New(Config{Addr: srv.Addr(), PoolSize: 2})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer c.Close()
	time.Sleep(20 * time.Millisecond)
	if got := srv.Accepts(); got != 0 {
		t.Fatalf("New dialed %d connections, want 0", got)
	}
	if idle, active, numOpen, waiters := poolSnapshot(c); idle != 0 || active != 0 || numOpen != 0 || waiters != 0 {
		t.Fatalf("fresh client pool state: idle=%d active=%d numOpen=%d waiters=%d", idle, active, numOpen, waiters)
	}
}

// TestDoDecodesEveryReplyType covers requirement 1: every RESP2 reply type,
// including nested arrays and nil bulk/nil array.
func TestDoDecodesEveryReplyType(t *testing.T) {
	long := strings.Repeat("x", bulkAllocThreshold+123)
	tests := []struct {
		name  string
		reply string
		want  any
	}{
		{"simple string", "+OK\r\n", "OK"},
		{"integer positive", ":42\r\n", int64(42)},
		{"integer negative", ":-9\r\n", int64(-9)},
		{"integer zero", ":0\r\n", int64(0)},
		{"bulk string", "$5\r\nhello\r\n", "hello"},
		{"empty bulk string", "$0\r\n\r\n", ""},
		{"large bulk string", "$" + itoa(len(long)) + "\r\n" + long + "\r\n", long},
		{"nil bulk", "$-1\r\n", nil},
		{"nil array", "*-1\r\n", nil},
		{"empty array", "*0\r\n", []any{}},
		{"flat array", "*3\r\n$1\r\na\r\n:2\r\n$1\r\nc\r\n", []any{"a", int64(2), "c"}},
		{"nested array with nils", "*3\r\n$1\r\na\r\n*2\r\n$1\r\nb\r\n$-1\r\n*-1\r\n", []any{"a", []any{"b", nil}, nil}},
		{"nested empty arrays", "*2\r\n*0\r\n*1\r\n*0\r\n", []any{[]any{}, []any{[]any{}}}},
		{"nested array with error", "*2\r\n-ERR nested\r\n:1\r\n", []any{&Error{Msg: "ERR nested"}, int64(1)}},
	}
	replies := make(map[string]string, len(tests))
	for _, tc := range tests {
		replies[tc.name] = tc.reply
	}
	srv := startFakeServer(t, func(_ int, args []string) []byte {
		if reply, ok := replies[args[0]]; ok {
			return []byte(reply)
		}
		return respErr("ERR unexpected command")
	})
	c := newTestClient(t, srv, nil)

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := c.Do(context.Background(), tc.name)
			if err != nil {
				t.Fatalf("Do(%q): %v", tc.name, err)
			}
			if !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("Do(%q) = %#v (%T), want %#v (%T)", tc.name, got, got, tc.want, tc.want)
			}
		})
	}
	if got := srv.Accepts(); got != 1 {
		t.Fatalf("accepts = %d, want 1 (all commands must reuse one connection)", got)
	}
	if idle, active, numOpen, waiters := poolSnapshot(c); idle != 1 || active != 0 || numOpen != 1 || waiters != 0 {
		t.Fatalf("pool state: idle=%d active=%d numOpen=%d waiters=%d, want 1/0/1/0", idle, active, numOpen, waiters)
	}
}

// TestDialSetupCommands covers requirement 2: AUTH and SELECT are sent on dial
// only when configured, and only once per connection.
func TestDialSetupCommands(t *testing.T) {
	handler := func(_ int, args []string) []byte {
		switch args[0] {
		case "AUTH", "SELECT":
			return respSimple("OK")
		case "PING":
			return respSimple("PONG")
		}
		return respErr("ERR unexpected command " + args[0])
	}

	tests := []struct {
		name   string
		mutate func(*Config)
		want   [][]string
	}{
		{
			name: "no credentials no db",
			want: [][]string{{"PING"}},
		},
		{
			name:   "password only",
			mutate: func(cfg *Config) { cfg.Password = "s3cret" },
			want:   [][]string{{"AUTH", "s3cret"}, {"PING"}},
		},
		{
			name:   "username and password",
			mutate: func(cfg *Config) { cfg.Username = "alice"; cfg.Password = "s3cret" },
			want:   [][]string{{"AUTH", "alice", "s3cret"}, {"PING"}},
		},
		{
			name:   "db only",
			mutate: func(cfg *Config) { cfg.DB = 3 },
			want:   [][]string{{"SELECT", "3"}, {"PING"}},
		},
		{
			name:   "username password and db",
			mutate: func(cfg *Config) { cfg.Username = "alice"; cfg.Password = "s3cret"; cfg.DB = 2 },
			want:   [][]string{{"AUTH", "alice", "s3cret"}, {"SELECT", "2"}, {"PING"}},
		},
		{
			name:   "db 0 is not selected",
			mutate: func(cfg *Config) { cfg.DB = 0; cfg.Username = "alice"; cfg.Password = "pw" },
			want:   [][]string{{"AUTH", "alice", "pw"}, {"PING"}},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			srv := startFakeServer(t, handler)
			c := newTestClient(t, srv, tc.mutate)
			if err := c.Ping(context.Background()); err != nil {
				t.Fatalf("Ping: %v", err)
			}
			assertCommands(t, srv, tc.want)
			if got := srv.Accepts(); got != 1 {
				t.Fatalf("accepts = %d, want 1", got)
			}
		})
	}

	t.Run("setup is sent once per connection, not per command", func(t *testing.T) {
		srv := startFakeServer(t, handler)
		c := newTestClient(t, srv, func(cfg *Config) { cfg.Password = "pw"; cfg.DB = 1 })
		for i := 0; i < 3; i++ {
			if err := c.Ping(context.Background()); err != nil {
				t.Fatalf("Ping %d: %v", i, err)
			}
		}
		assertCommands(t, srv, [][]string{
			{"AUTH", "pw"},
			{"SELECT", "1"},
			{"PING"},
			{"PING"},
			{"PING"},
		})
		if got := srv.Accepts(); got != 1 {
			t.Fatalf("accepts = %d, want 1", got)
		}
	})
}

func TestDialSetupFailureClosesConnAndReturnsError(t *testing.T) {
	t.Run("auth rejected", func(t *testing.T) {
		var reject atomic.Bool
		reject.Store(true)
		srv := startFakeServer(t, func(_ int, args []string) []byte {
			switch args[0] {
			case "AUTH":
				if reject.Load() {
					return respErr("WRONGPASS invalid username-password pair or user is disabled.")
				}
				return respSimple("OK")
			case "PING":
				return respSimple("PONG")
			}
			return respErr("ERR unexpected command")
		})
		c := newTestClient(t, srv, func(cfg *Config) { cfg.Username = "alice"; cfg.Password = "bad" })

		_, err := c.Do(context.Background(), "PING")
		if err == nil {
			t.Fatal("Do succeeded despite rejected AUTH")
		}
		var respErr *Error
		if !errors.As(err, &respErr) {
			t.Fatalf("err = %v (%T), want *Error", err, err)
		}
		if !strings.HasPrefix(respErr.Msg, "WRONGPASS") {
			t.Fatalf("Msg = %q, want WRONGPASS prefix", respErr.Msg)
		}
		// PING must never have been sent; the failed connection was closed.
		assertCommands(t, srv, [][]string{{"AUTH", "alice", "bad"}})
		if idle, active, numOpen, waiters := poolSnapshot(c); idle != 0 || active != 0 || numOpen != 0 || waiters != 0 {
			t.Fatalf("pool state after failed dial: idle=%d active=%d numOpen=%d waiters=%d", idle, active, numOpen, waiters)
		}
		waitFor(t, "server to observe the closed connection", func() bool { return srv.OpenConns() == 0 })

		// The reserved pool slot must have been released for a later attempt.
		reject.Store(false)
		if err := c.Ping(context.Background()); err != nil {
			t.Fatalf("Ping after auth starts succeeding: %v", err)
		}
		if got := srv.Accepts(); got != 2 {
			t.Fatalf("accepts = %d, want 2", got)
		}
	})

	t.Run("select rejected", func(t *testing.T) {
		srv := startFakeServer(t, func(_ int, args []string) []byte {
			switch args[0] {
			case "AUTH":
				return respSimple("OK")
			case "SELECT":
				return respErr("ERR DB index is out of range")
			case "PING":
				return respSimple("PONG")
			}
			return respSimple("OK")
		})
		c := newTestClient(t, srv, func(cfg *Config) { cfg.Password = "pw"; cfg.DB = 99 })
		_, err := c.Do(context.Background(), "PING")
		var respErr *Error
		if !errors.As(err, &respErr) || respErr.Msg != "ERR DB index is out of range" {
			t.Fatalf("err = %v, want *Error{Msg: ERR DB index is out of range}", err)
		}
		assertCommands(t, srv, [][]string{{"AUTH", "pw"}, {"SELECT", "99"}})
		waitFor(t, "server to observe the closed connection", func() bool { return srv.OpenConns() == 0 })
		if idle, active, numOpen, _ := poolSnapshot(c); idle != 0 || active != 0 || numOpen != 0 {
			t.Fatalf("pool state after failed SELECT: idle=%d active=%d numOpen=%d", idle, active, numOpen)
		}
	})

	t.Run("unexpected setup reply", func(t *testing.T) {
		srv := startFakeServer(t, func(_ int, args []string) []byte {
			if args[0] == "AUTH" {
				return respSimple("NOPE")
			}
			return respSimple("PONG")
		})
		c := newTestClient(t, srv, func(cfg *Config) { cfg.Password = "pw" })
		if err := c.Ping(context.Background()); err == nil {
			t.Fatal("Ping succeeded although AUTH was not acknowledged with OK")
		}
		assertCommands(t, srv, [][]string{{"AUTH", "pw"}})
	})
}

// TestConnectionReuseSequential covers the first half of requirement 3.
func TestConnectionReuseSequential(t *testing.T) {
	srv := startFakeServer(t, func(_ int, args []string) []byte {
		switch args[0] {
		case "PING":
			return respSimple("PONG")
		case "GET":
			return respBulk("v")
		}
		return respSimple("OK")
	})
	c := newTestClient(t, srv, nil)
	ctx := context.Background()

	if err := c.Ping(ctx); err != nil {
		t.Fatalf("first Ping: %v", err)
	}
	if err := c.Ping(ctx); err != nil {
		t.Fatalf("second Ping: %v", err)
	}
	if _, _, err := c.Get(ctx, "k"); err != nil {
		t.Fatalf("Get: %v", err)
	}
	if got := srv.Accepts(); got != 1 {
		t.Fatalf("accepts = %d, want 1 (sequential commands must reuse one TCP connection)", got)
	}
	if got := len(srv.Commands()); got != 3 {
		t.Fatalf("commands = %d, want 3", got)
	}
	if idle, active, numOpen, waiters := poolSnapshot(c); idle != 1 || active != 0 || numOpen != 1 || waiters != 0 {
		t.Fatalf("pool state: idle=%d active=%d numOpen=%d waiters=%d, want 1/0/1/0", idle, active, numOpen, waiters)
	}
}

// TestPoolConcurrentUse covers the second half of requirement 3: 50 concurrent
// goroutines on a PoolSize=4 client, run under -race.
func TestPoolConcurrentUse(t *testing.T) {
	const (
		poolSize  = 4
		workers   = 50
		perWorker = 20
	)
	srv := startFakeServer(t, func(_ int, args []string) []byte {
		switch args[0] {
		case "SET":
			return respSimple("OK")
		case "GET":
			time.Sleep(time.Millisecond) // widen the window where connections are checked out
			return respBulk("value:" + args[1])
		case "PING":
			time.Sleep(time.Millisecond)
			return respSimple("PONG")
		}
		return respErr("ERR unexpected command " + args[0])
	})
	c := newTestClient(t, srv, func(cfg *Config) { cfg.PoolSize = poolSize })

	var wg sync.WaitGroup
	errCh := make(chan error, workers*perWorker)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < perWorker; i++ {
				key := fmt.Sprintf("k:%d:%d", w, i)
				if err := c.SetEX(context.Background(), key, "v", time.Minute); err != nil {
					errCh <- fmt.Errorf("worker %d SetEX: %w", w, err)
					return
				}
				val, found, err := c.Get(context.Background(), key)
				if err != nil {
					errCh <- fmt.Errorf("worker %d Get: %w", w, err)
					return
				}
				if !found || val != "value:"+key {
					errCh <- fmt.Errorf("worker %d Get(%q) = (%q, %v), want (value:%s, true)", w, key, val, found, key)
					return
				}
			}
		}(w)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Error(err)
	}
	if t.Failed() {
		return
	}

	if got := srv.Accepts(); got < 1 || got > poolSize {
		t.Errorf("accepts = %d, want between 1 and %d", got, poolSize)
	}
	if got, want := len(srv.Commands()), workers*perWorker*2; got != want {
		t.Errorf("commands = %d, want %d", got, want)
	}
	idle, active, numOpen, waiters := poolSnapshot(c)
	if active != 0 || waiters != 0 || idle != numOpen || idle < 1 || idle > poolSize {
		t.Errorf("pool state after load: idle=%d active=%d numOpen=%d waiters=%d", idle, active, numOpen, waiters)
	}

	// A second concurrent burst must reuse the warm connections and dial nothing new.
	acceptsBefore := srv.Accepts()
	var wg2 sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg2.Add(1)
		go func() {
			defer wg2.Done()
			if err := c.Ping(context.Background()); err != nil {
				t.Errorf("Ping in warm pool: %v", err)
			}
		}()
	}
	wg2.Wait()
	if got := srv.Accepts(); got != acceptsBefore {
		t.Errorf("accepts grew from %d to %d during a warm-pool burst; connections were not reused", acceptsBefore, got)
	}
}

// TestPoolBlocksAtCapacity verifies that a checkout waits for a connection to
// be returned and then reuses it.
func TestPoolBlocksAtCapacity(t *testing.T) {
	holdStarted := make(chan struct{}, 1)
	releaseHold := make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseHold) }) }
	t.Cleanup(release)

	srv := startFakeServer(t, func(_ int, args []string) []byte {
		switch args[0] {
		case "HOLD":
			holdStarted <- struct{}{}
			<-releaseHold
			return respSimple("OK")
		case "PING":
			return respSimple("PONG")
		}
		return respErr("ERR unexpected command")
	})
	c := newTestClient(t, srv, func(cfg *Config) { cfg.PoolSize = 1; cfg.OpTimeout = 5 * time.Second })

	holdErr := make(chan error, 1)
	go func() {
		_, err := c.Do(context.Background(), "HOLD")
		holdErr <- err
	}()
	select {
	case <-holdStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("HOLD command never reached the server")
	}

	pingErr := make(chan error, 1)
	go func() { pingErr <- c.Ping(context.Background()) }()

	waitFor(t, "second caller to block waiting for a connection", func() bool {
		_, _, _, waiters := poolSnapshot(c)
		return waiters == 1
	})
	select {
	case err := <-pingErr:
		t.Fatalf("Ping returned (%v) while the only connection was checked out", err)
	default:
	}
	if got := srv.Accepts(); got != 1 {
		t.Fatalf("accepts = %d while blocked, want 1", got)
	}

	release()
	if err := <-holdErr; err != nil {
		t.Fatalf("HOLD: %v", err)
	}
	select {
	case err := <-pingErr:
		if err != nil {
			t.Fatalf("Ping after handoff: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Ping did not unblock when the connection was returned")
	}
	if got := srv.Accepts(); got != 1 {
		t.Fatalf("accepts = %d, want 1 (handoff must reuse the connection)", got)
	}
}

// TestPoolWaitRespectsContextDeadline verifies that a caller blocked on a full
// pool gives up when its context expires and leaves the pool consistent.
func TestPoolWaitRespectsContextDeadline(t *testing.T) {
	holdStarted := make(chan struct{}, 1)
	releaseHold := make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseHold) }) }
	t.Cleanup(release)

	srv := startFakeServer(t, func(_ int, args []string) []byte {
		if args[0] == "HOLD" {
			holdStarted <- struct{}{}
			<-releaseHold
			return respSimple("OK")
		}
		return respSimple("PONG")
	})
	c := newTestClient(t, srv, func(cfg *Config) { cfg.PoolSize = 1; cfg.OpTimeout = 5 * time.Second })

	type result struct {
		reply any
		err   error
	}
	holdRes := make(chan result, 1)
	go func() {
		reply, err := c.Do(context.Background(), "HOLD")
		holdRes <- result{reply, err}
	}()
	select {
	case <-holdStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("HOLD command never reached the server")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Millisecond)
	defer cancel()
	start := time.Now()
	err := c.Ping(ctx)
	elapsed := time.Since(start)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Ping while pool busy: err = %v, want context.DeadlineExceeded", err)
	}
	if elapsed > time.Second {
		t.Fatalf("Ping waited %v for a connection, want ~60ms ctx deadline", elapsed)
	}
	if elapsed < 40*time.Millisecond {
		t.Fatalf("Ping gave up after only %v, before its 60ms deadline", elapsed)
	}
	if _, _, _, waiters := poolSnapshot(c); waiters != 0 {
		t.Fatalf("waiters = %d after canceled checkout, want 0", waiters)
	}

	// The in-flight command is unaffected and its connection is reusable.
	release()
	select {
	case res := <-holdRes:
		if res.err != nil || res.reply != "OK" {
			t.Fatalf("HOLD = (%#v, %v), want (OK, nil)", res.reply, res.err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("HOLD did not complete")
	}
	if err := c.Ping(context.Background()); err != nil {
		t.Fatalf("Ping after canceled checkout: %v", err)
	}
	if got := srv.Accepts(); got != 1 {
		t.Fatalf("accepts = %d, want 1", got)
	}
}

// TestBrokenConnectionIsDiscarded covers requirement 4.
func TestBrokenConnectionIsDiscarded(t *testing.T) {
	t.Run("server closes without replying", func(t *testing.T) {
		srv := startFakeServer(t, func(connID int, args []string) []byte {
			if connID == 0 {
				if args[0] == "PING" {
					return respSimple("PONG")
				}
				return nil // close the connection without replying
			}
			if args[0] == "GET" {
				return respNilBulk()
			}
			return respSimple("PONG")
		})
		c := newTestClient(t, srv, nil)
		ctx := context.Background()

		if err := c.Ping(ctx); err != nil {
			t.Fatalf("Ping: %v", err)
		}
		if _, _, err := c.Get(ctx, "k"); err == nil {
			t.Fatal("Get on a connection closed by the server succeeded, want error")
		}
		if idle, active, numOpen, waiters := poolSnapshot(c); idle != 0 || active != 0 || numOpen != 0 || waiters != 0 {
			t.Fatalf("pool state after broken connection: idle=%d active=%d numOpen=%d waiters=%d", idle, active, numOpen, waiters)
		}
		if _, found, err := c.Get(ctx, "k"); err != nil || found {
			t.Fatalf("Get after reconnect = (found=%v, err=%v), want (false, nil)", found, err)
		}
		if got := srv.Accepts(); got != 2 {
			t.Fatalf("accepts = %d, want 2", got)
		}
	})

	t.Run("malformed reply", func(t *testing.T) {
		srv := startFakeServer(t, func(connID int, args []string) []byte {
			if connID == 0 {
				if args[0] == "PING" {
					return respSimple("PONG")
				}
				return []byte("THIS IS NOT RESP\r\n")
			}
			return respSimple("PONG")
		})
		c := newTestClient(t, srv, nil)
		ctx := context.Background()

		if err := c.Ping(ctx); err != nil {
			t.Fatalf("Ping: %v", err)
		}
		if _, err := c.Do(ctx, "BAD"); err == nil {
			t.Fatal("Do with malformed reply succeeded, want error")
		}
		if idle, active, numOpen, _ := poolSnapshot(c); idle != 0 || active != 0 || numOpen != 0 {
			t.Fatalf("pool state after malformed reply: idle=%d active=%d numOpen=%d", idle, active, numOpen)
		}
		if err := c.Ping(ctx); err != nil {
			t.Fatalf("Ping after reconnect: %v", err)
		}
		if got := srv.Accepts(); got != 2 {
			t.Fatalf("accepts = %d, want 2", got)
		}
	})

	t.Run("stale idle connection is not retried", func(t *testing.T) {
		// Every connection replies and is then closed by the server, so it
		// becomes stale while it sits idle in the pool.
		srv := startFakeServer(t, func(_ int, args []string) []byte {
			return respSimple("PONG")
		})
		srv.closeAfterReply.Store(true)
		c := newTestClient(t, srv, func(cfg *Config) { cfg.OpTimeout = 2 * time.Second })
		ctx := context.Background()

		if err := c.Ping(ctx); err != nil {
			t.Fatalf("first Ping: %v", err)
		}
		// Give the server-side FIN time to arrive so the pooled conn is stale.
		waitFor(t, "server to close its side", func() bool { return srv.OpenConns() == 0 })
		time.Sleep(20 * time.Millisecond)

		// The next command may fail because the pooled conn is stale; it must
		// not be retried automatically, and the stale conn must be discarded.
		if err := c.Ping(ctx); err != nil {
			// Expected: the failure is reported to the caller.
			if idle, active, numOpen, _ := poolSnapshot(c); idle != 0 || active != 0 || numOpen != 0 {
				t.Fatalf("pool state after stale conn failure: idle=%d active=%d numOpen=%d", idle, active, numOpen)
			}
		} else {
			t.Fatal("Ping on a closed stale connection succeeded, want an error (no automatic retry)")
		}
		if err := c.Ping(ctx); err != nil {
			t.Fatalf("Ping after discarding stale connection: %v", err)
		}
		if got := srv.Accepts(); got != 2 {
			t.Fatalf("accepts = %d, want 2", got)
		}
	})
}

// TestErrorReplyKeepsConnection covers requirement 5.
func TestErrorReplyKeepsConnection(t *testing.T) {
	srv := startFakeServer(t, func(_ int, args []string) []byte {
		switch args[0] {
		case "EVALSHA":
			return respErr("NOSCRIPT No matching script. Please use EVAL.")
		case "PLAINERR":
			return respErr("ERR something went wrong")
		case "PING":
			return respSimple("PONG")
		}
		return respSimple("OK")
	})
	c := newTestClient(t, srv, nil)
	ctx := context.Background()

	_, err := c.EvalSha(ctx, "0000000000000000000000000000000000000000", []string{"k"}, 1)
	if err == nil {
		t.Fatal("EvalSha with NOSCRIPT reply returned nil error")
	}
	respErr, ok := err.(*Error)
	if !ok {
		t.Fatalf("err = %v (%T), want *Error directly", err, err)
	}
	if respErr.Msg != "NOSCRIPT No matching script. Please use EVAL." {
		t.Fatalf("Msg = %q", respErr.Msg)
	}
	if !IsNoScript(err) {
		t.Fatal("IsNoScript(NOSCRIPT reply) = false, want true")
	}
	if !IsNoScript(fmt.Errorf("wrapped: %w", err)) {
		t.Fatal("IsNoScript(wrapped NOSCRIPT reply) = false, want true")
	}
	if IsNoScript(nil) {
		t.Fatal("IsNoScript(nil) = true, want false")
	}
	if IsNoScript(errors.New("NOSCRIPT not a Redis error")) {
		t.Fatal("IsNoScript(plain error) = true, want false")
	}
	if IsNoScript(&Error{Msg: "ERR NOSCRIPT is not a prefix"}) {
		t.Fatal("IsNoScript(ERR ...) = true, want false")
	}

	// The connection that produced the RESP error must have been returned to the pool.
	if idle, active, numOpen, _ := poolSnapshot(c); idle != 1 || active != 0 || numOpen != 1 {
		t.Fatalf("pool state after error reply: idle=%d active=%d numOpen=%d, want 1/0/1", idle, active, numOpen)
	}
	if err := c.Ping(ctx); err != nil {
		t.Fatalf("Ping after NOSCRIPT reply: %v", err)
	}
	if got := srv.Accepts(); got != 1 {
		t.Fatalf("accepts = %d, want 1 (connection must be reused after an error reply)", got)
	}

	// A plain error reply behaves the same way.
	reply, err := c.Do(ctx, "PLAINERR")
	if reply != nil {
		t.Fatalf("Do(PLAINERR) value = %#v, want nil", reply)
	}
	respErr, ok = err.(*Error)
	if !ok || respErr.Msg != "ERR something went wrong" {
		t.Fatalf("Do(PLAINERR) err = %v, want *Error{ERR something went wrong}", err)
	}
	if IsNoScript(err) {
		t.Fatal("IsNoScript(ERR reply) = true, want false")
	}
	if err := c.Ping(ctx); err != nil {
		t.Fatalf("Ping after plain error reply: %v", err)
	}
	if got := srv.Accepts(); got != 1 {
		t.Fatalf("accepts = %d, want 1 (connection must be reused after an error reply)", got)
	}
}

// TestTimeout covers requirement 6.
func TestTimeout(t *testing.T) {
	// stallFirstConn stalls the first command on connection 0 without replying
	// and answers PONG on every later connection.
	stallFirstConn := func() *fakeServer {
		return startFakeServer(t, func(connID int, args []string) []byte {
			if connID == 0 {
				return []byte{} // send nothing and keep the connection open
			}
			return respSimple("PONG")
		})
	}

	t.Run("ctx deadline", func(t *testing.T) {
		srv := stallFirstConn()
		c := newTestClient(t, srv, func(cfg *Config) { cfg.OpTimeout = 5 * time.Second })

		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()
		start := time.Now()
		err := c.Ping(ctx)
		elapsed := time.Since(start)
		if err == nil {
			t.Fatal("Ping succeeded against a stalled server, want timeout error")
		}
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("err = %v, want errors.Is(err, context.DeadlineExceeded)", err)
		}
		if elapsed > time.Second {
			t.Fatalf("Ping took %v, want prompt timeout near 50ms", elapsed)
		}
		if elapsed < 30*time.Millisecond {
			t.Fatalf("Ping returned after only %v, before the 50ms deadline", elapsed)
		}
		if idle, active, numOpen, _ := poolSnapshot(c); idle != 0 || active != 0 || numOpen != 0 {
			t.Fatalf("pool state after timeout: idle=%d active=%d numOpen=%d", idle, active, numOpen)
		}

		// Timed-out connection was discarded; next command dials a new one.
		if err := c.Ping(context.Background()); err != nil {
			t.Fatalf("Ping after timeout: %v", err)
		}
		if got := srv.Accepts(); got != 2 {
			t.Fatalf("accepts = %d, want 2 (timed-out connection must be discarded)", got)
		}
	})

	t.Run("OpTimeout without ctx deadline", func(t *testing.T) {
		srv := stallFirstConn()
		c := newTestClient(t, srv, func(cfg *Config) { cfg.OpTimeout = 60 * time.Millisecond })

		start := time.Now()
		err := c.Ping(context.Background())
		elapsed := time.Since(start)
		if err == nil {
			t.Fatal("Ping succeeded against a stalled server, want timeout error")
		}
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("err = %v, want errors.Is(err, context.DeadlineExceeded)", err)
		}
		if elapsed > time.Second {
			t.Fatalf("Ping took %v, want prompt OpTimeout timeout near 60ms", elapsed)
		}
		if elapsed < 40*time.Millisecond {
			t.Fatalf("Ping returned after only %v, before OpTimeout", elapsed)
		}
		if err := c.Ping(context.Background()); err != nil {
			t.Fatalf("Ping after timeout: %v", err)
		}
		if got := srv.Accepts(); got != 2 {
			t.Fatalf("accepts = %d, want 2", got)
		}
	})

	t.Run("OpTimeout wins over a longer ctx deadline", func(t *testing.T) {
		srv := stallFirstConn()
		c := newTestClient(t, srv, func(cfg *Config) { cfg.OpTimeout = 60 * time.Millisecond })

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		start := time.Now()
		err := c.Ping(ctx)
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("err = %v, want deadline exceeded", err)
		}
		if elapsed := time.Since(start); elapsed > time.Second {
			t.Fatalf("Ping took %v, want OpTimeout (60ms) to win over the 5s ctx deadline", elapsed)
		}
	})

	t.Run("ctx canceled mid-command", func(t *testing.T) {
		received := make(chan struct{}, 1)
		srv := startFakeServer(t, func(connID int, args []string) []byte {
			if connID == 0 {
				received <- struct{}{}
				return []byte{} // stall until the client cancels
			}
			return respSimple("PONG")
		})
		c := newTestClient(t, srv, func(cfg *Config) { cfg.OpTimeout = 5 * time.Second })

		ctx, cancel := context.WithCancel(context.Background())
		errCh := make(chan error, 1)
		go func() { errCh <- c.Ping(ctx) }()
		select {
		case <-received:
		case <-time.After(2 * time.Second):
			t.Fatal("Ping never reached the server")
		}
		cancelStart := time.Now()
		cancel()
		err := <-errCh
		if err == nil {
			t.Fatal("Ping succeeded after cancellation, want error")
		}
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("err = %v, want errors.Is(err, context.Canceled)", err)
		}
		if elapsed := time.Since(cancelStart); elapsed > time.Second {
			t.Fatalf("Ping took %v to return after cancel, want prompt cancellation", elapsed)
		}
		if idle, active, numOpen, _ := poolSnapshot(c); idle != 0 || active != 0 || numOpen != 0 {
			t.Fatalf("pool state after cancel: idle=%d active=%d numOpen=%d", idle, active, numOpen)
		}

		if err := c.Ping(context.Background()); err != nil {
			t.Fatalf("Ping after cancel: %v", err)
		}
		if got := srv.Accepts(); got != 2 {
			t.Fatalf("accepts = %d, want 2 (canceled connection must be discarded)", got)
		}
	})

	t.Run("done context does not dial", func(t *testing.T) {
		srv := startFakeServer(t, func(_ int, args []string) []byte { return respSimple("PONG") })
		c := newTestClient(t, srv, nil)

		canceled, cancel := context.WithCancel(context.Background())
		cancel()
		if _, err := c.Do(canceled, "PING"); !errors.Is(err, context.Canceled) {
			t.Fatalf("Do with canceled ctx: err = %v, want context.Canceled", err)
		}
		expired, cancelExpired := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
		defer cancelExpired()
		if _, err := c.Do(expired, "PING"); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Do with expired ctx: err = %v, want context.DeadlineExceeded", err)
		}
		if got := srv.Accepts(); got != 0 {
			t.Fatalf("accepts = %d, want 0 (no dial for unusable contexts)", got)
		}
	})
}

// TestCloseIdempotentAndRejectsCommands covers the first half of requirement 7.
func TestCloseIdempotentAndRejectsCommands(t *testing.T) {
	srv := startFakeServer(t, func(_ int, args []string) []byte { return respSimple("PONG") })
	c := newTestClient(t, srv, nil)

	if err := c.Ping(context.Background()); err != nil {
		t.Fatalf("Ping: %v", err)
	}
	waitFor(t, "server connection", func() bool { return srv.OpenConns() == 1 })
	if idle, _, numOpen, _ := poolSnapshot(c); idle != 1 || numOpen != 1 {
		t.Fatalf("pool state: idle=%d numOpen=%d, want 1/1", idle, numOpen)
	}

	if err := c.Close(); err != nil {
		t.Fatalf("first Close: %v", err)
	}
	if err := c.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	waitFor(t, "idle connection to be closed by Close", func() bool { return srv.OpenConns() == 0 })
	if idle, active, _, waiters := poolSnapshot(c); idle != 0 || active != 0 || waiters != 0 {
		t.Fatalf("pool state after Close: idle=%d active=%d waiters=%d", idle, active, waiters)
	}

	if _, err := c.Do(context.Background(), "PING"); !errors.Is(err, ErrClosed) {
		t.Fatalf("Do after Close: err = %v, want ErrClosed", err)
	}
	if err := c.Ping(context.Background()); !errors.Is(err, ErrClosed) {
		t.Fatalf("Ping after Close: err = %v, want ErrClosed", err)
	}
	if _, _, err := c.Get(context.Background(), "k"); !errors.Is(err, ErrClosed) {
		t.Fatalf("Get after Close: err = %v, want ErrClosed", err)
	}
	if got := srv.Accepts(); got != 1 {
		t.Fatalf("accepts = %d after Close, want 1 (no new dials)", got)
	}

	// Close on a client that never dialed is also idempotent and never dials.
	srv2 := startFakeServer(t, func(_ int, args []string) []byte { return respSimple("PONG") })
	c2, err := New(Config{Addr: srv2.Addr()})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := c2.Close(); err != nil {
		t.Fatalf("Close on unused client: %v", err)
	}
	if err := c2.Close(); err != nil {
		t.Fatalf("second Close on unused client: %v", err)
	}
	if err := c2.Ping(context.Background()); !errors.Is(err, ErrClosed) {
		t.Fatalf("Ping on unused closed client: err = %v, want ErrClosed", err)
	}
	if got := srv2.Accepts(); got != 0 {
		t.Fatalf("unused closed client dialed %d times, want 0", got)
	}
}

// TestCloseUnblocksWaiterAndInFlight covers the second half of requirement 7:
// Close interrupts an in-flight request and unblocks a blocked checkout.
func TestCloseUnblocksWaiterAndInFlight(t *testing.T) {
	started := make(chan struct{}, 1)
	releaseInFlight := make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseInFlight) }) }
	t.Cleanup(release)

	srv := startFakeServer(t, func(_ int, args []string) []byte {
		if args[0] == "SLOW" {
			started <- struct{}{}
			<-releaseInFlight
			return respSimple("OK")
		}
		return respSimple("PONG")
	})
	c := newTestClient(t, srv, func(cfg *Config) { cfg.PoolSize = 1; cfg.OpTimeout = 10 * time.Second })

	inFlightErr := make(chan error, 1)
	go func() {
		_, err := c.Do(context.Background(), "SLOW")
		inFlightErr <- err
	}()
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("SLOW command never reached the server")
	}

	waiterErr := make(chan error, 1)
	go func() { waiterErr <- c.Ping(context.Background()) }()
	waitFor(t, "second caller to block in checkout", func() bool {
		_, _, _, waiters := poolSnapshot(c)
		return waiters == 1
	})

	closeDone := make(chan error, 1)
	go func() { closeDone <- c.Close() }()
	select {
	case err := <-closeDone:
		if err != nil {
			t.Fatalf("Close: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Close did not return promptly")
	}

	for _, tc := range []struct {
		name string
		ch   chan error
	}{
		{"in-flight caller", inFlightErr},
		{"blocked checkout", waiterErr},
	} {
		select {
		case err := <-tc.ch:
			if err == nil {
				t.Errorf("%s: got nil error after Close, want an error", tc.name)
			} else if !errors.Is(err, ErrClosed) {
				t.Errorf("%s: err = %v, want ErrClosed", tc.name, err)
			}
		case <-time.After(2 * time.Second):
			t.Errorf("%s did not unblock after Close", tc.name)
		}
	}

	release()
	waitFor(t, "all server connections closed", func() bool { return srv.OpenConns() == 0 })
	if idle, active, numOpen, waiters := poolSnapshot(c); idle != 0 || active != 0 || numOpen != 0 || waiters != 0 {
		t.Fatalf("pool state after Close: idle=%d active=%d numOpen=%d waiters=%d", idle, active, numOpen, waiters)
	}
}

func TestCloseDuringConcurrentCommands(t *testing.T) {
	srv := startFakeServer(t, func(_ int, args []string) []byte {
		time.Sleep(2 * time.Millisecond)
		return respSimple("PONG")
	})
	c := newTestClient(t, srv, func(cfg *Config) { cfg.PoolSize = 8; cfg.OpTimeout = 5 * time.Second })

	var wg sync.WaitGroup
	stop := make(chan struct{})
	for w := 0; w < 16; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				err := c.Ping(context.Background())
				if err != nil && !errors.Is(err, ErrClosed) {
					t.Errorf("unexpected error from Ping during Close: %v", err)
					return
				}
			}
		}()
	}
	time.Sleep(20 * time.Millisecond)

	var closeWG sync.WaitGroup
	for i := 0; i < 4; i++ {
		closeWG.Add(1)
		go func() {
			defer closeWG.Done()
			_ = c.Close()
		}()
	}
	closeWG.Wait()
	close(stop)
	wg.Wait()

	if idle, active, numOpen, waiters := poolSnapshot(c); idle != 0 || active != 0 || numOpen != 0 || waiters != 0 {
		t.Fatalf("pool state after concurrent Close: idle=%d active=%d numOpen=%d waiters=%d", idle, active, numOpen, waiters)
	}
	waitFor(t, "all server connections closed", func() bool { return srv.OpenConns() == 0 })
}

// TestGetSetEXDel covers requirement 8.
func TestGetSetEXDel(t *testing.T) {
	srv := startFakeServer(t, func(_ int, args []string) []byte {
		switch args[0] {
		case "GET":
			if args[1] == "missing" {
				return respNilBulk()
			}
			return respBulk("value:" + args[1])
		case "SET":
			return respSimple("OK")
		case "DEL":
			return respInt(2)
		}
		return respErr("ERR unexpected command " + args[0])
	})
	c := newTestClient(t, srv, nil)
	ctx := context.Background()

	val, found, err := c.Get(ctx, "missing")
	if err != nil || found || val != "" {
		t.Fatalf(`Get(missing) = (%q, %v, %v), want ("", false, nil)`, val, found, err)
	}
	val, found, err = c.Get(ctx, "present")
	if err != nil || !found || val != "value:present" {
		t.Fatalf(`Get(present) = (%q, %v, %v), want ("value:present", true, nil)`, val, found, err)
	}

	if err := c.SetEX(ctx, "k", "v", 90*time.Second); err != nil {
		t.Fatalf("SetEX 90s: %v", err)
	}
	if err := c.SetEX(ctx, "k2", "v2", 1500*time.Millisecond); err != nil {
		t.Fatalf("SetEX 1500ms: %v", err)
	}
	if err := c.SetEX(ctx, "k3", "v3", time.Second); err != nil {
		t.Fatalf("SetEX 1s: %v", err)
	}
	if err := c.SetEX(ctx, "k", "v", 0); err == nil {
		t.Fatal("SetEX with zero ttl succeeded, want error")
	}
	if err := c.SetEX(ctx, "k", "v", -time.Second); err == nil {
		t.Fatal("SetEX with negative ttl succeeded, want error")
	}

	n, err := c.Del(ctx, "a", "b", "c")
	if n != 2 || err != nil {
		t.Fatalf("Del(a, b, c) = (%d, %v), want (2, nil)", n, err)
	}
	n, err = c.Del(ctx, "solo")
	if n != 2 || err != nil {
		t.Fatalf("Del(solo) = (%d, %v), want (2, nil)", n, err)
	}

	assertCommands(t, srv, [][]string{
		{"GET", "missing"},
		{"GET", "present"},
		{"SET", "k", "v", "EX", "90"},
		{"SET", "k2", "v2", "EX", "2"},
		{"SET", "k3", "v3", "EX", "1"},
		{"DEL", "a", "b", "c"},
		{"DEL", "solo"},
	})
	if got := srv.Accepts(); got != 1 {
		t.Fatalf("accepts = %d, want 1", got)
	}

	// Del with zero keys is a no-op that never touches the network.
	srv2 := startFakeServer(t, func(_ int, args []string) []byte {
		t.Errorf("unexpected command on server: %v", args)
		return respErr("ERR unexpected")
	})
	c2 := newTestClient(t, srv2, nil)
	n, err = c2.Del(ctx)
	if n != 0 || err != nil {
		t.Fatalf("Del() = (%d, %v), want (0, nil)", n, err)
	}
	if got := srv2.Accepts(); got != 0 {
		t.Fatalf("Del() dialed %d connections, want 0", got)
	}
}

// TestScriptCommands covers requirement 9.
func TestScriptCommands(t *testing.T) {
	const sha = "e0e1f9fabfc9d4800c877a703b823ac0578ff831"
	srv := startFakeServer(t, func(_ int, args []string) []byte {
		switch args[0] {
		case "SCRIPT":
			if len(args) == 3 && args[1] == "LOAD" {
				return respBulk(sha)
			}
		case "EVALSHA", "EVAL":
			return respInt(1)
		}
		return respErr("ERR unexpected command " + strings.Join(args, " "))
	})
	c := newTestClient(t, srv, nil)
	ctx := context.Background()

	got, err := c.ScriptLoad(ctx, "return 1")
	if err != nil || got != sha {
		t.Fatalf("ScriptLoad = (%q, %v), want (%q, nil)", got, err, sha)
	}

	reply, err := c.EvalSha(ctx, sha, []string{"k1", "k2"}, 5, "arg")
	if err != nil || reply != int64(1) {
		t.Fatalf("EvalSha = (%#v, %v), want (int64(1), nil)", reply, err)
	}

	reply, err = c.Eval(ctx, "return 1", nil)
	if err != nil || reply != int64(1) {
		t.Fatalf("Eval = (%#v, %v), want (int64(1), nil)", reply, err)
	}

	reply, err = c.EvalSha(ctx, sha, nil, true, 2.5, 7, []byte("raw"))
	if err != nil || reply != int64(1) {
		t.Fatalf("EvalSha mixed args = (%#v, %v), want (int64(1), nil)", reply, err)
	}

	assertCommands(t, srv, [][]string{
		{"SCRIPT", "LOAD", "return 1"},
		{"EVALSHA", sha, "2", "k1", "k2", "5", "arg"},
		{"EVAL", "return 1", "0"},
		{"EVALSHA", sha, "0", "1", "2.5", "7", "raw"},
	})
	if got := srv.Accepts(); got != 1 {
		t.Fatalf("accepts = %d, want 1", got)
	}

	// Error replies propagate as *Error and leave the connection usable.
	srvErr := startFakeServer(t, func(_ int, args []string) []byte {
		if args[0] == "SCRIPT" {
			return respErr("ERR wrong number of arguments for 'script|load' command")
		}
		return respErr("NOSCRIPT No matching script. Please use EVAL.")
	})
	cErr := newTestClient(t, srvErr, nil)
	if _, err := cErr.ScriptLoad(ctx, ""); err == nil {
		t.Fatal("ScriptLoad with error reply returned nil error")
	} else {
		var respErr *Error
		if !errors.As(err, &respErr) {
			t.Fatalf("ScriptLoad err = %v (%T), want *Error", err, err)
		}
	}
	if _, err := cErr.EvalSha(ctx, sha, nil); !IsNoScript(err) {
		t.Fatalf("EvalSha err = %v, want IsNoScript(err) == true", err)
	}
	if got := srvErr.Accepts(); got != 1 {
		t.Fatalf("accepts after error replies = %d, want 1 (connection reused)", got)
	}
}

// TestMalformedServerData covers requirement 10.
func TestMalformedServerData(t *testing.T) {
	cases := []struct {
		name       string
		reply      string
		closeAfter bool
	}{
		{"bad bulk length", "$abc\r\n", false},
		{"negative bulk length", "$-2\r\n", false},
		{"oversized bulk length", "$100000000\r\n", false},
		{"bulk length overflow", "$99999999999999999999\r\n", false},
		{"negative array length", "*-2\r\n", false},
		{"oversized array length", "*2000000\r\n", false},
		{"array length overflow", "*99999999999999999999\r\n", false},
		{"bad integer", ":12x\r\n", false},
		{"integer overflow", ":99999999999999999999\r\n", false},
		{"unknown type", "?oops\r\n", false},
		{"empty line", "\r\n", false},
		{"bad line terminator", "+OK\n", false},
		{"bad bulk terminator", "$3\r\nabcXX", false},
		{"truncated bulk body then close", "$5\r\nab", true},
		{"truncated bulk header then close", "$5\r\n", true},
		{"unterminated line then close", "+OK", true},
		{"connection closed without reply", "", true},
		{"deep nesting", strings.Repeat("*1\r\n", 200) + ":1\r\n", false},
		{"overlong line", "+" + strings.Repeat("a", maxLineSize+10) + "\r\n", false},
		{"truncated nested array", "*2\r\n$1\r\na\r\n$10\r\nshort", true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := startFakeServer(t, func(connID int, args []string) []byte {
				if connID == 0 {
					return []byte(tc.reply)
				}
				return respSimple("PONG")
			})
			if tc.closeAfter {
				srv.closeAfterReply.Store(true)
			}
			c := newTestClient(t, srv, nil)

			val, err := c.Do(context.Background(), "BAD")
			if err == nil {
				t.Fatalf("Do = %#v, want error for malformed reply %q", val, tc.reply)
			}
			var respErr *Error
			if errors.As(err, &respErr) {
				t.Fatalf("malformed reply reported as RESP *Error: %v", err)
			}

			// The broken connection must have been discarded before the next call.
			if idle, active, numOpen, _ := poolSnapshot(c); idle != 0 || active != 0 || numOpen != 0 {
				t.Fatalf("pool state after malformed reply: idle=%d active=%d numOpen=%d", idle, active, numOpen)
			}
			if err := c.Ping(context.Background()); err != nil {
				t.Fatalf("Ping after malformed reply: %v", err)
			}
			if got := srv.Accepts(); got != 2 {
				t.Fatalf("accepts = %d, want 2 (fresh connection for Ping)", got)
			}
		})
	}
}

func TestDoRejectsBadArgumentsWithoutDialing(t *testing.T) {
	srv := startFakeServer(t, func(_ int, args []string) []byte { return respSimple("PONG") })
	c := newTestClient(t, srv, nil)
	ctx := context.Background()

	if _, err := c.Do(ctx); err == nil {
		t.Fatal("Do() with no args succeeded, want error")
	}
	if _, err := c.Do(ctx, "SET", "k", nil); err == nil {
		t.Fatal("Do with nil arg succeeded, want error")
	}
	if _, err := c.Do(ctx, "SET", "k", make(chan int)); err == nil {
		t.Fatal("Do with unsupported arg succeeded, want error")
	}
	if _, err := c.Do(ctx, "SET", struct{ A int }{1}); err == nil {
		t.Fatal("Do with struct arg succeeded, want error")
	}
	if got := srv.Accepts(); got != 0 {
		t.Fatalf("invalid commands dialed %d connections, want 0", got)
	}
}

func TestPingRequiresPong(t *testing.T) {
	srv := startFakeServer(t, func(_ int, args []string) []byte { return respSimple("OK") })
	c := newTestClient(t, srv, nil)
	if err := c.Ping(context.Background()); err == nil {
		t.Fatal("Ping accepted a non-PONG reply, want error")
	}
	// The reply was a valid simple string, so the connection was returned healthy.
	if idle, active, numOpen, _ := poolSnapshot(c); idle != 1 || active != 0 || numOpen != 1 {
		t.Fatalf("pool state after non-PONG reply: idle=%d active=%d numOpen=%d, want 1/0/1", idle, active, numOpen)
	}
}

func TestTypedHelpersRejectWrongReplyTypes(t *testing.T) {
	srv := startFakeServer(t, func(_ int, args []string) []byte {
		switch args[0] {
		case "GET":
			return respInt(1)
		case "SET":
			return respInt(1)
		case "DEL":
			return respSimple("OK")
		case "SCRIPT":
			return respInt(1)
		}
		return respErr("ERR unexpected")
	})
	c := newTestClient(t, srv, nil)
	ctx := context.Background()

	if _, _, err := c.Get(ctx, "k"); err == nil {
		t.Error("Get with integer reply succeeded, want error")
	}
	if err := c.SetEX(ctx, "k", "v", time.Second); err == nil {
		t.Error("SetEX with integer reply succeeded, want error")
	}
	if _, err := c.Del(ctx, "k"); err == nil {
		t.Error("Del with simple-string reply succeeded, want error")
	}
	if _, err := c.ScriptLoad(ctx, "return 1"); err == nil {
		t.Error("ScriptLoad with integer reply succeeded, want error")
	}
	// None of these were transport failures: one connection served all four.
	if got := srv.Accepts(); got != 1 {
		t.Errorf("accepts = %d, want 1 (wrong-type replies must not break the connection)", got)
	}
}

func TestDialFailureReturnsError(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	addr := ln.Addr().String()
	if err := ln.Close(); err != nil {
		t.Fatalf("close listener: %v", err)
	}

	c, err := New(Config{Addr: addr, DialTimeout: time.Second})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer c.Close()

	start := time.Now()
	if err := c.Ping(context.Background()); err == nil {
		t.Fatal("Ping succeeded against a closed port, want dial error")
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("dial failure took %v, want prompt failure", elapsed)
	}
	if idle, active, numOpen, waiters := poolSnapshot(c); idle != 0 || active != 0 || numOpen != 0 || waiters != 0 {
		t.Fatalf("pool state after dial failure: idle=%d active=%d numOpen=%d waiters=%d", idle, active, numOpen, waiters)
	}
	// The reserved slot was released, so a second call fails again instead of hanging.
	if err := c.Ping(context.Background()); err == nil {
		t.Fatal("second Ping succeeded, want dial error")
	}
}
