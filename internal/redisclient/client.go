// Package redisclient implements a small, concurrency-safe RESP2 client over
// TCP using only the Go standard library. It supports exactly the operations
// needed by the rate limiter and URL shortener: plain commands, GET/SET with a
// TTL, DEL, and Lua script execution via EVAL/EVALSHA/SCRIPT LOAD.
package redisclient

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"math"
	"net"
	"strings"
	"sync"
	"time"
)

const (
	defaultPoolSize    = 16
	defaultDialTimeout = 2 * time.Second
	defaultOpTimeout   = 3 * time.Second

	readBufferSize  = 16 << 10
	writeBufferSize = 4 << 10

	keepAlivePeriod = 30 * time.Second
)

// ErrClosed is returned by operations attempted on a closed Client and by
// requests interrupted by Close.
var ErrClosed = errors.New("redisclient: client is closed")

// Config configures a Client. Addr is required; the zero value of the other
// fields selects the documented default.
type Config struct {
	Addr     string // host:port, required
	Username string // optional ACL username; when set, AUTH username password is sent
	Password string // optional; when Username is empty, AUTH password is sent
	DB       int    // SELECT is sent on dial when non-zero
	PoolSize int    // maximum connections; default 16
	// DialTimeout bounds establishing a TCP connection; default 2s.
	DialTimeout time.Duration
	// OpTimeout is the upper bound for a command when ctx has no deadline;
	// the effective deadline is always min(ctx deadline, now+OpTimeout).
	OpTimeout time.Duration
}

// Client is a concurrency-safe pool of RESP2 connections to one Redis server.
// It must be created with New and may be shared by multiple goroutines.
// Connections are dialed lazily and reused; no command is ever retried.
type Client struct {
	cfg    Config
	dialer net.Dialer

	mu      sync.Mutex
	closed  bool
	idle    []*conn            // idle connections available for reuse (LIFO)
	active  map[*conn]struct{} // connections currently checked out
	numOpen int                // idle + active + dials in progress; never exceeds PoolSize
	waiters []chan struct{}    // closed and cleared whenever pool state changes
}

type conn struct {
	nc net.Conn
	br *bufio.Reader
	bw *bufio.Writer
}

func newConn(nc net.Conn) *conn {
	return &conn{
		nc: nc,
		br: bufio.NewReaderSize(nc, readBufferSize),
		bw: bufio.NewWriterSize(nc, writeBufferSize),
	}
}

func (cn *conn) close() error { return cn.nc.Close() }

// New validates cfg, applies defaults, and returns a Client. It does not dial
// or perform any network I/O.
func New(cfg Config) (*Client, error) {
	if strings.TrimSpace(cfg.Addr) == "" {
		return nil, errors.New("redisclient: Addr is required")
	}
	if cfg.DB < 0 {
		return nil, fmt.Errorf("redisclient: DB must be non-negative, got %d", cfg.DB)
	}
	if cfg.PoolSize < 0 {
		return nil, fmt.Errorf("redisclient: PoolSize must be non-negative, got %d", cfg.PoolSize)
	}
	if cfg.DialTimeout < 0 {
		return nil, fmt.Errorf("redisclient: DialTimeout must be non-negative, got %s", cfg.DialTimeout)
	}
	if cfg.OpTimeout < 0 {
		return nil, fmt.Errorf("redisclient: OpTimeout must be non-negative, got %s", cfg.OpTimeout)
	}
	if cfg.PoolSize == 0 {
		cfg.PoolSize = defaultPoolSize
	}
	if cfg.DialTimeout == 0 {
		cfg.DialTimeout = defaultDialTimeout
	}
	if cfg.OpTimeout == 0 {
		cfg.OpTimeout = defaultOpTimeout
	}
	return &Client{
		cfg:    cfg,
		dialer: net.Dialer{Timeout: cfg.DialTimeout, KeepAlive: keepAlivePeriod},
		active: make(map[*conn]struct{}),
	}, nil
}

// Close closes the Client, its idle connections and any in-flight connections.
// In-flight callers and callers waiting for a connection fail with ErrClosed
// (or a context error), never a panic. Close is idempotent and safe for
// concurrent use; it returns the first error encountered while closing idle
// connections.
func (c *Client) Close() error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil
	}
	c.closed = true
	idle := c.idle
	c.idle = nil
	active := make([]*conn, 0, len(c.active))
	for cn := range c.active {
		active = append(active, cn)
	}
	c.wakeLocked()
	c.mu.Unlock()

	var firstErr error
	for _, cn := range idle {
		if err := cn.close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	for _, cn := range active {
		_ = cn.close()
	}
	return firstErr
}

// Do runs one Redis command and returns its decoded reply.
//
// Simple and bulk strings decode to string, integers to int64, nil bulk
// strings and nil arrays to nil, and arrays to []any decoded recursively.
// A Redis error reply is returned as *Error (the connection stays usable).
// Any transport or protocol failure discards the connection and is returned
// as an error; the command is never retried automatically.
//
// The call is bounded by the earlier of ctx's deadline and now+OpTimeout.
func (c *Client) Do(ctx context.Context, args ...any) (any, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	payload, err := encodeCommand(args)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("redisclient: %w", err)
	}

	deadline := time.Now().Add(c.cfg.OpTimeout)
	if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
		deadline = d
	}
	callCtx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()

	cn, err := c.acquire(callCtx, deadline)
	if err != nil {
		return nil, err
	}
	return c.exec(callCtx, cn, payload, deadline)
}

// Ping checks connectivity and returns an error unless Redis replies "PONG".
func (c *Client) Ping(ctx context.Context) error {
	reply, err := c.Do(ctx, "PING")
	if err != nil {
		return err
	}
	if s, ok := reply.(string); !ok || s != "PONG" {
		return fmt.Errorf("redisclient: unexpected PING reply %v", reply)
	}
	return nil
}

// Get returns the value stored at key. A nil bulk reply is reported as
// found == false with a nil error.
func (c *Client) Get(ctx context.Context, key string) (value string, found bool, err error) {
	reply, err := c.Do(ctx, "GET", key)
	if err != nil {
		return "", false, err
	}
	if reply == nil {
		return "", false, nil
	}
	s, ok := reply.(string)
	if !ok {
		return "", false, fmt.Errorf("redisclient: unexpected GET reply type %T", reply)
	}
	return s, true, nil
}

// SetEX runs SET key value EX <seconds>. ttl must be positive; it is rounded
// up to a whole number of seconds because Redis EX only accepts integers.
func (c *Client) SetEX(ctx context.Context, key, value string, ttl time.Duration) error {
	if ttl <= 0 {
		return fmt.Errorf("redisclient: SetEX requires a positive ttl, got %s", ttl)
	}
	seconds := int64(math.Ceil(ttl.Seconds()))
	reply, err := c.Do(ctx, "SET", key, value, "EX", seconds)
	if err != nil {
		return err
	}
	if s, ok := reply.(string); !ok || s != "OK" {
		return fmt.Errorf("redisclient: unexpected SET reply %v", reply)
	}
	return nil
}

// Del deletes the given keys and returns how many existed. With no keys it
// returns 0 without touching the network.
func (c *Client) Del(ctx context.Context, keys ...string) (int64, error) {
	if len(keys) == 0 {
		return 0, nil
	}
	args := make([]any, 0, len(keys)+1)
	args = append(args, "DEL")
	for _, k := range keys {
		args = append(args, k)
	}
	reply, err := c.Do(ctx, args...)
	if err != nil {
		return 0, err
	}
	n, ok := reply.(int64)
	if !ok {
		return 0, fmt.Errorf("redisclient: unexpected DEL reply type %T", reply)
	}
	return n, nil
}

// EvalSha runs EVALSHA sha <numkeys> keys... args... and returns the decoded
// reply. A missing script is returned as *Error for which IsNoScript is true.
func (c *Client) EvalSha(ctx context.Context, sha string, keys []string, args ...any) (any, error) {
	return c.eval(ctx, "EVALSHA", sha, keys, args)
}

// Eval runs EVAL script <numkeys> keys... args... and returns the decoded reply.
func (c *Client) Eval(ctx context.Context, script string, keys []string, args ...any) (any, error) {
	return c.eval(ctx, "EVAL", script, keys, args)
}

func (c *Client) eval(ctx context.Context, command, body string, keys []string, args []any) (any, error) {
	argv := make([]any, 0, 3+len(keys)+len(args))
	argv = append(argv, command, body, len(keys))
	for _, k := range keys {
		argv = append(argv, k)
	}
	argv = append(argv, args...)
	return c.Do(ctx, argv...)
}

// ScriptLoad runs SCRIPT LOAD script and returns the script's SHA1 digest.
func (c *Client) ScriptLoad(ctx context.Context, script string) (string, error) {
	reply, err := c.Do(ctx, "SCRIPT", "LOAD", script)
	if err != nil {
		return "", err
	}
	sha, ok := reply.(string)
	if !ok {
		return "", fmt.Errorf("redisclient: unexpected SCRIPT LOAD reply type %T", reply)
	}
	return sha, nil
}

// acquire checks out an idle connection or dials a new one, waiting for one to
// become available when the pool is at capacity. No lock is held during dialing.
func (c *Client) acquire(ctx context.Context, deadline time.Time) (*conn, error) {
	for {
		if err := ctx.Err(); err != nil {
			return nil, fmt.Errorf("redisclient: acquire connection: %w", err)
		}

		c.mu.Lock()
		if c.closed {
			c.mu.Unlock()
			return nil, ErrClosed
		}
		if n := len(c.idle); n > 0 {
			cn := c.idle[n-1]
			c.idle[n-1] = nil
			c.idle = c.idle[:n-1]
			c.active[cn] = struct{}{}
			c.mu.Unlock()
			return cn, nil
		}
		if c.numOpen < c.cfg.PoolSize {
			c.numOpen++ // reserve the slot while dialing outside the lock
			c.mu.Unlock()

			cn, err := c.dial(ctx, deadline)
			if err != nil {
				c.mu.Lock()
				c.numOpen--
				c.wakeLocked()
				c.mu.Unlock()
				return nil, err
			}

			c.mu.Lock()
			if c.closed {
				c.numOpen--
				c.wakeLocked()
				c.mu.Unlock()
				_ = cn.close()
				return nil, ErrClosed
			}
			c.active[cn] = struct{}{}
			c.mu.Unlock()
			return cn, nil
		}

		// Pool is at capacity: wait until a connection is returned or released,
		// the client is closed, or the call's context expires.
		wait := make(chan struct{})
		c.waiters = append(c.waiters, wait)
		c.mu.Unlock()

		select {
		case <-wait:
		case <-ctx.Done():
			c.mu.Lock()
			removed := c.removeWaiterLocked(wait)
			c.mu.Unlock()
			if removed {
				return nil, fmt.Errorf("redisclient: acquire connection: %w", ctx.Err())
			}
			// The waiter was already signalled; loop to re-check pool state.
		}
	}
}

// release returns cn to the pool, or discards it when it is broken or the
// client is closed.
func (c *Client) release(cn *conn, broken bool) {
	c.mu.Lock()
	delete(c.active, cn)
	if broken || c.closed {
		c.numOpen--
		c.wakeLocked()
		c.mu.Unlock()
		_ = cn.close()
		return
	}
	c.idle = append(c.idle, cn)
	c.wakeLocked()
	c.mu.Unlock()
}

func (c *Client) removeWaiterLocked(target chan struct{}) bool {
	for i, ch := range c.waiters {
		if ch == target {
			copy(c.waiters[i:], c.waiters[i+1:])
			c.waiters[len(c.waiters)-1] = nil
			c.waiters = c.waiters[:len(c.waiters)-1]
			return true
		}
	}
	return false
}

// wakeLocked wakes every waiter so it can re-check the pool state.
// c.mu must be held.
func (c *Client) wakeLocked() {
	for _, ch := range c.waiters {
		close(ch)
	}
	c.waiters = nil
}

func (c *Client) isClosed() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.closed
}

// exec sends payload on cn and decodes the reply, then returns cn to the pool
// or discards it. It never retries.
func (c *Client) exec(ctx context.Context, cn *conn, payload []byte, deadline time.Time) (any, error) {
	reply, err := c.roundTrip(ctx, cn, payload, deadline)
	if err == nil {
		c.release(cn, false)
		return reply, nil
	}
	if respErr, ok := err.(*Error); ok {
		// A RESP error reply leaves the connection in a healthy state.
		c.release(cn, false)
		return nil, respErr
	}
	c.release(cn, true)
	return nil, c.mapErr(ctx, err)
}

// roundTrip writes payload and reads one reply. The connection deadline is
// deadline, and ctx cancellation interrupts in-flight I/O by setting the
// deadline to the past. Any returned error other than *Error means the
// connection must be discarded.
func (c *Client) roundTrip(ctx context.Context, cn *conn, payload []byte, deadline time.Time) (any, error) {
	if err := cn.nc.SetDeadline(deadline); err != nil {
		return nil, err
	}

	// Interrupt pending I/O promptly if ctx is canceled before the deadline.
	done := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		_ = cn.nc.SetDeadline(time.Now())
		close(done)
	})
	// stopWatcher guarantees the callback has finished before the connection
	// is reused or closed, so a late SetDeadline cannot affect the next caller.
	stopWatcher := func() {
		if !stop() {
			<-done
		}
	}

	_, err := cn.bw.Write(payload)
	if err == nil {
		err = cn.bw.Flush()
	}
	if err != nil {
		stopWatcher()
		return nil, err
	}
	reply, err := readReply(cn.br, 0)
	stopWatcher()
	if err != nil {
		return nil, err
	}
	return reply, nil
}

// mapErr converts transport and protocol failures into caller-facing errors.
// Context cancellation and deadlines are preserved for errors.Is, and a bare
// network timeout is reported as context.DeadlineExceeded.
func (c *Client) mapErr(ctx context.Context, err error) error {
	if err == nil {
		return nil
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return fmt.Errorf("redisclient: %w: %w", ctxErr, err)
	}
	if c.isClosed() {
		return ErrClosed
	}
	var ne net.Error
	if errors.As(err, &ne) && ne.Timeout() {
		return fmt.Errorf("redisclient: %w: %w", context.DeadlineExceeded, err)
	}
	return fmt.Errorf("redisclient: %w", err)
}

// dial opens a new connection and performs AUTH/SELECT setup. The TCP dial is
// bounded by min(DialTimeout, the call deadline); setup replies must be "OK".
func (c *Client) dial(ctx context.Context, deadline time.Time) (*conn, error) {
	dialDeadline := time.Now().Add(c.cfg.DialTimeout)
	if deadline.Before(dialDeadline) {
		dialDeadline = deadline
	}
	dialCtx, cancel := context.WithDeadline(ctx, dialDeadline)
	defer cancel()

	nc, err := c.dialer.DialContext(dialCtx, "tcp", c.cfg.Addr)
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, fmt.Errorf("redisclient: dial %s: %w: %w", c.cfg.Addr, ctxErr, err)
		}
		if errors.Is(err, context.DeadlineExceeded) {
			return nil, fmt.Errorf("redisclient: dial %s: %w: %w", c.cfg.Addr, context.DeadlineExceeded, err)
		}
		var ne net.Error
		if errors.As(err, &ne) && ne.Timeout() {
			return nil, fmt.Errorf("redisclient: dial %s: %w: %w", c.cfg.Addr, context.DeadlineExceeded, err)
		}
		return nil, fmt.Errorf("redisclient: dial %s: %w", c.cfg.Addr, err)
	}

	cn := newConn(nc)
	if err := c.setup(ctx, cn, deadline); err != nil {
		_ = cn.close()
		return nil, err
	}
	return cn, nil
}

// setup authenticates and selects the database as configured.
func (c *Client) setup(ctx context.Context, cn *conn, deadline time.Time) error {
	switch {
	case c.cfg.Username != "":
		// AUTH username password (password may be empty for nopass ACL users).
		if err := c.handshake(ctx, cn, deadline, "AUTH", []any{"AUTH", c.cfg.Username, c.cfg.Password}); err != nil {
			return err
		}
	case c.cfg.Password != "":
		if err := c.handshake(ctx, cn, deadline, "AUTH", []any{"AUTH", c.cfg.Password}); err != nil {
			return err
		}
	}
	if c.cfg.DB != 0 {
		if err := c.handshake(ctx, cn, deadline, "SELECT", []any{"SELECT", c.cfg.DB}); err != nil {
			return err
		}
	}
	return nil
}

// handshake runs one AUTH or SELECT command and requires the reply to be "OK".
func (c *Client) handshake(ctx context.Context, cn *conn, deadline time.Time, name string, args []any) error {
	payload, err := encodeCommand(args)
	if err != nil {
		return err
	}
	reply, err := c.roundTrip(ctx, cn, payload, deadline)
	if err != nil {
		if respErr, ok := err.(*Error); ok {
			return respErr
		}
		return c.mapErr(ctx, err)
	}
	if s, ok := reply.(string); !ok || s != "OK" {
		return fmt.Errorf("redisclient: unexpected reply to %s: %v", name, reply)
	}
	return nil
}
