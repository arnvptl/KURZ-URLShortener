package cache

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"shortener/internal/redisclient"
)

// --- minimal RESP server ----------------------------------------------------

type entry struct {
	value  string
	ttlSec int64
}

// fakeRedis is a tiny RESP2 server that implements only the commands the cache
// uses (PING, GET, SET ... EX, DEL). It stores values in memory and records
// every command and the TTL each SET requested.
type fakeRedis struct {
	ln   net.Listener
	mu   sync.Mutex
	data map[string]entry
	cmds [][]string
	fail bool
	// delay, when positive, delays every reply to exercise client timeouts.
	delay time.Duration
	wg    sync.WaitGroup
}

func startFakeRedis(t *testing.T) *fakeRedis {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	f := &fakeRedis{ln: ln, data: make(map[string]entry)}
	f.wg.Add(1)
	go func() {
		defer f.wg.Done()
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			f.wg.Add(1)
			go func() {
				defer f.wg.Done()
				f.handle(c)
			}()
		}
	}()
	t.Cleanup(func() {
		_ = ln.Close()
		f.wg.Wait()
	})
	return f
}

func (f *fakeRedis) handle(c net.Conn) {
	defer c.Close()
	r := bufio.NewReader(c)
	for {
		args, err := readRESPCommand(r)
		if err != nil {
			return
		}
		f.mu.Lock()
		delay := f.delay
		resp := f.execLocked(args)
		f.mu.Unlock()
		if delay > 0 {
			time.Sleep(delay)
		}
		if _, err := c.Write(resp); err != nil {
			return
		}
	}
}

func (f *fakeRedis) execLocked(args []string) []byte {
	f.cmds = append(f.cmds, append([]string(nil), args...))
	if len(args) == 0 {
		return []byte("-ERR empty command\r\n")
	}
	cmd := strings.ToUpper(args[0])
	if f.fail && cmd != "PING" {
		return []byte("-ERR simulated outage\r\n")
	}
	switch cmd {
	case "PING":
		return []byte("+PONG\r\n")
	case "GET":
		if len(args) != 2 {
			return []byte("-ERR wrong number of arguments\r\n")
		}
		e, ok := f.data[args[1]]
		if !ok {
			return []byte("$-1\r\n")
		}
		return []byte(fmt.Sprintf("$%d\r\n%s\r\n", len(e.value), e.value))
	case "SET":
		if len(args) != 5 || strings.ToUpper(args[3]) != "EX" {
			return []byte("-ERR unsupported SET form\r\n")
		}
		secs, err := strconv.ParseInt(args[4], 10, 64)
		if err != nil || secs <= 0 {
			return []byte("-ERR invalid expire time\r\n")
		}
		f.data[args[1]] = entry{value: args[2], ttlSec: secs}
		return []byte("+OK\r\n")
	case "DEL":
		n := 0
		for _, k := range args[1:] {
			if _, ok := f.data[k]; ok {
				delete(f.data, k)
				n++
			}
		}
		return []byte(fmt.Sprintf(":%d\r\n", n))
	default:
		return []byte("-ERR unknown command\r\n")
	}
}

func (f *fakeRedis) snapshot() (map[string]entry, [][]string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	data := make(map[string]entry, len(f.data))
	for k, v := range f.data {
		data[k] = v
	}
	cmds := make([][]string, len(f.cmds))
	for i, c := range f.cmds {
		cmds[i] = append([]string(nil), c...)
	}
	return data, cmds
}

func (f *fakeRedis) setFail(v bool) {
	f.mu.Lock()
	f.fail = v
	f.mu.Unlock()
}

func readRESPCommand(r *bufio.Reader) ([]string, error) {
	line, err := r.ReadString('\n')
	if err != nil {
		return nil, err
	}
	line = strings.TrimRight(line, "\r\n")
	if !strings.HasPrefix(line, "*") {
		return nil, fmt.Errorf("expected array, got %q", line)
	}
	n, err := strconv.Atoi(line[1:])
	if err != nil || n < 0 {
		return nil, fmt.Errorf("bad array length %q", line)
	}
	args := make([]string, 0, n)
	for i := 0; i < n; i++ {
		l, err := r.ReadString('\n')
		if err != nil {
			return nil, err
		}
		l = strings.TrimRight(l, "\r\n")
		if !strings.HasPrefix(l, "$") {
			return nil, fmt.Errorf("expected bulk string, got %q", l)
		}
		ln, err := strconv.Atoi(l[1:])
		if err != nil || ln < 0 {
			return nil, fmt.Errorf("bad bulk length %q", l)
		}
		buf := make([]byte, ln+2)
		if _, err := io.ReadFull(r, buf); err != nil {
			return nil, err
		}
		args = append(args, string(buf[:ln]))
	}
	return args, nil
}

// --- harness ---------------------------------------------------------------

func newTestCache(t *testing.T, fake *fakeRedis, opts ...Option) *Cache {
	t.Helper()
	client, err := redisclient.New(redisclient.Config{
		Addr:        fake.ln.Addr().String(),
		PoolSize:    4,
		DialTimeout: time.Second,
		OpTimeout:   2 * time.Second,
	})
	if err != nil {
		t.Fatalf("redisclient.New: %v", err)
	}
	t.Cleanup(func() { _ = client.Close() })
	c, err := New(client, opts...)
	if err != nil {
		t.Fatalf("cache.New: %v", err)
	}
	return c
}

func TestNewValidation(t *testing.T) {
	if _, err := New(nil); err == nil {
		t.Error("New(nil) succeeded")
	}
	fake := startFakeRedis(t)
	client, err := redisclient.New(redisclient.Config{Addr: fake.ln.Addr().String(), DialTimeout: time.Second, OpTimeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	for name, opt := range map[string]Option{
		"zero timeout":     WithTimeout(0),
		"negative timeout": WithTimeout(-time.Millisecond),
		"zero max ttl":     WithMaxTTL(0),
		"zero neg ttl":     WithNegativeTTL(-time.Second),
	} {
		if _, err := New(client, opt); err == nil {
			t.Errorf("New(%s) succeeded; want error", name)
		}
	}
	if _, err := New(client, nil, WithTimeout(time.Second)); err != nil {
		t.Errorf("New with nil option: %v", err)
	}
}

func TestKeysAndPositiveTTL(t *testing.T) {
	if PositiveKey("abc1234") != "url:abc1234" {
		t.Errorf("PositiveKey = %q", PositiveKey("abc1234"))
	}
	if NegativeKey("abc1234") != "neg:abc1234" {
		t.Errorf("NegativeKey = %q", NegativeKey("abc1234"))
	}
	now := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
	at := func(d time.Duration) *time.Time { v := now.Add(d); return &v }
	cases := []struct {
		name      string
		expiresAt *time.Time
		maxTTL    time.Duration
		want      time.Duration
	}{
		{"no expiry uses max", nil, DefaultMaxTTL, DefaultMaxTTL},
		{"long expiry capped at max", at(30 * 24 * time.Hour), DefaultMaxTTL, DefaultMaxTTL},
		{"short expiry wins", at(2 * time.Hour), DefaultMaxTTL, 2 * time.Hour},
		{"truncated to whole seconds", at(90*time.Second + 700*time.Millisecond), DefaultMaxTTL, 90 * time.Second},
		{"expires exactly now", at(0), DefaultMaxTTL, 0},
		{"already expired", at(-time.Hour), DefaultMaxTTL, 0},
		{"under one second", at(900 * time.Millisecond), DefaultMaxTTL, 0},
		{"exactly one second", at(time.Second), DefaultMaxTTL, time.Second},
		{"custom max", nil, 500 * time.Millisecond, 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := PositiveTTL(now, tc.expiresAt, tc.maxTTL); got != tc.want {
				t.Errorf("PositiveTTL = %v; want %v", got, tc.want)
			}
		})
	}
}

func TestPositiveSetGetRoundTrip(t *testing.T) {
	fake := startFakeRedis(t)
	c := newTestCache(t, fake)
	ctx := context.Background()

	// Miss on an empty cache.
	val, found, err := c.GetURL(ctx, "abc1234")
	if err != nil || found || val != "" {
		t.Fatalf("GetURL(miss) = %q, %v, %v; want empty, false, nil", val, found, err)
	}

	longURL := "https://example.com/a?b=c&d=e#frag"
	if err := c.SetURL(ctx, "abc1234", longURL, 3*time.Hour+400*time.Millisecond); err != nil {
		t.Fatalf("SetURL: %v", err)
	}
	val, found, err = c.GetURL(ctx, "abc1234")
	if err != nil || !found || val != longURL {
		t.Fatalf("GetURL(hit) = %q, %v, %v; want %q, true, nil", val, found, err, longURL)
	}

	data, cmds := fake.snapshot()
	e, ok := data["url:abc1234"]
	if !ok {
		t.Fatalf("expected key url:abc1234, have %v", data)
	}
	// 3h + 400ms is rounded down to whole seconds: Redis TTL never outlives the
	// URL expiry.
	if e.ttlSec != 3*3600 {
		t.Errorf("stored TTL = %d seconds; want %d", e.ttlSec, 3*3600)
	}
	if len(cmds) != 3 ||
		strings.Join(cmds[0], " ") != "GET url:abc1234" ||
		strings.Join(cmds[1], " ") != "SET url:abc1234 "+longURL+" EX 10800" ||
		strings.Join(cmds[2], " ") != "GET url:abc1234" {
		t.Errorf("commands = %v", cmds)
	}
}

func TestSetURLIgnoresSubSecondTTL(t *testing.T) {
	fake := startFakeRedis(t)
	c := newTestCache(t, fake)
	for _, ttl := range []time.Duration{0, -time.Second, 500 * time.Millisecond, 999999999} {
		if err := c.SetURL(context.Background(), "abc1234", "https://example.com", ttl); err != nil {
			t.Errorf("SetURL(ttl=%v): %v", ttl, err)
		}
	}
	if _, cmds := fake.snapshot(); len(cmds) != 0 {
		t.Errorf("sub-second TTLs reached Redis: %v", cmds)
	}
}

func TestNegativeCacheLifecycle(t *testing.T) {
	fake := startFakeRedis(t)
	c := newTestCache(t, fake)
	ctx := context.Background()

	neg, err := c.GetNegative(ctx, "missing")
	if err != nil || neg {
		t.Fatalf("GetNegative(empty) = %v, %v; want false, nil", neg, err)
	}
	if err := c.SetNegative(ctx, "missing"); err != nil {
		t.Fatalf("SetNegative: %v", err)
	}
	neg, err = c.GetNegative(ctx, "missing")
	if err != nil || !neg {
		t.Fatalf("GetNegative = %v, %v; want true, nil", neg, err)
	}
	// A negative entry must never be reported as a positive URL.
	if val, found, err := c.GetURL(ctx, "missing"); err != nil || found || val != "" {
		t.Fatalf("GetURL after SetNegative = %q, %v, %v", val, found, err)
	}
	data, _ := fake.snapshot()
	if e := data["neg:missing"]; e.value != "1" || e.ttlSec != 60 {
		t.Fatalf("negative entry = %+v; want value 1 with 60s TTL", e)
	}

	// DeleteNegative removes it (used after creating a URL with this code).
	if err := c.DeleteNegative(ctx, "missing"); err != nil {
		t.Fatalf("DeleteNegative: %v", err)
	}
	if neg, err := c.GetNegative(ctx, "missing"); err != nil || neg {
		t.Fatalf("GetNegative after delete = %v, %v; want false, nil", neg, err)
	}
	// Deleting a missing negative key is not an error.
	if err := c.DeleteNegative(ctx, "missing"); err != nil {
		t.Errorf("DeleteNegative on missing key: %v", err)
	}
}

func TestSetNegativeRoundsTTLUp(t *testing.T) {
	fake := startFakeRedis(t)
	c := newTestCache(t, fake, WithNegativeTTL(1500*time.Millisecond))
	if err := c.SetNegative(context.Background(), "abc"); err != nil {
		t.Fatal(err)
	}
	data, _ := fake.snapshot()
	if e := data["neg:abc"]; e.ttlSec != 2 {
		t.Errorf("negative TTL = %d seconds; want 2 (rounded up from 1.5s)", e.ttlSec)
	}
	if c.negTTL != 1500*time.Millisecond {
		t.Errorf("negTTL = %v", c.negTTL)
	}
}

func TestPurgeDeletesBothKeys(t *testing.T) {
	fake := startFakeRedis(t)
	c := newTestCache(t, fake)
	ctx := context.Background()

	if err := c.SetURL(ctx, "abc1234", "https://example.com/x", time.Hour); err != nil {
		t.Fatal(err)
	}
	if err := c.SetNegative(ctx, "abc1234"); err != nil {
		t.Fatal(err)
	}
	// Another code's entries must be untouched.
	if err := c.SetURL(ctx, "other12", "https://example.com/other", time.Hour); err != nil {
		t.Fatal(err)
	}

	if err := c.Purge(ctx, "abc1234"); err != nil {
		t.Fatalf("Purge: %v", err)
	}
	data, cmds := fake.snapshot()
	if _, ok := data["url:abc1234"]; ok {
		t.Error("positive key still present after Purge")
	}
	if _, ok := data["neg:abc1234"]; ok {
		t.Error("negative key still present after Purge")
	}
	if _, ok := data["url:other12"]; !ok {
		t.Error("Purge removed another code's cache entry")
	}
	last := cmds[len(cmds)-1]
	if strings.Join(last, " ") != "DEL url:abc1234 neg:abc1234" {
		t.Errorf("last command = %v; want single DEL of both keys", last)
	}
	// Purging an absent code succeeds (idempotent).
	if err := c.Purge(ctx, "absent01"); err != nil {
		t.Errorf("Purge(absent): %v", err)
	}
}

func TestRedisErrorsSurfaceOnEveryOperation(t *testing.T) {
	fake := startFakeRedis(t)
	c := newTestCache(t, fake, WithTimeout(time.Second))
	ctx := context.Background()
	if err := c.SetURL(ctx, "abc1234", "https://example.com/x", time.Hour); err != nil {
		t.Fatal(err)
	}
	fake.setFail(true)

	if _, _, err := c.GetURL(ctx, "abc1234"); err == nil {
		t.Error("GetURL succeeded while Redis returns errors")
	}
	if err := c.SetURL(ctx, "abc1234", "https://example.com/x", time.Hour); err == nil {
		t.Error("SetURL succeeded while Redis returns errors")
	}
	if _, err := c.GetNegative(ctx, "abc1234"); err == nil {
		t.Error("GetNegative succeeded while Redis returns errors")
	}
	if err := c.SetNegative(ctx, "abc1234"); err == nil {
		t.Error("SetNegative succeeded while Redis returns errors")
	}
	if err := c.DeleteNegative(ctx, "abc1234"); err == nil {
		t.Error("DeleteNegative succeeded while Redis returns errors")
	}
	// Purge must surface the error so DELETE can answer 503 and be retried.
	if err := c.Purge(ctx, "abc1234"); err == nil {
		t.Error("Purge succeeded while Redis returns errors")
	}

	fake.setFail(false)
	if err := c.Purge(ctx, "abc1234"); err != nil {
		t.Errorf("Purge after recovery: %v", err)
	}
}

func TestOperationsRespectPerOperationTimeout(t *testing.T) {
	fake := startFakeRedis(t)
	c := newTestCache(t, fake, WithTimeout(40*time.Millisecond))
	fake.mu.Lock()
	fake.delay = 300 * time.Millisecond
	fake.mu.Unlock()
	defer func() {
		fake.mu.Lock()
		fake.delay = 0
		fake.mu.Unlock()
	}()

	start := time.Now()
	_, _, err := c.GetURL(context.Background(), "abc1234")
	elapsed := time.Since(start)
	if err == nil {
		t.Fatal("GetURL succeeded despite a slow Redis")
	}
	if elapsed > 250*time.Millisecond {
		t.Errorf("GetURL took %v; want it bounded near the 40ms cache timeout", elapsed)
	}
}

func TestOperationsRespectCallerCancellation(t *testing.T) {
	fake := startFakeRedis(t)
	c := newTestCache(t, fake, WithTimeout(time.Second))
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	start := time.Now()
	if _, _, err := c.GetURL(ctx, "abc1234"); !errors.Is(err, context.Canceled) {
		t.Errorf("GetURL with canceled ctx = %v; want context.Canceled", err)
	}
	if time.Since(start) > 200*time.Millisecond {
		t.Error("canceled GetURL did not return promptly")
	}
}
