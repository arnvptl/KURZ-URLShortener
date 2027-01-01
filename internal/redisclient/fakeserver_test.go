package redisclient

import (
	"bufio"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// fakeServer is an in-process RESP2 server used by the unit tests instead of
// a real Redis instance. It accepts TCP connections on 127.0.0.1:0, parses
// RESP arrays of bulk strings, records every command, and writes back raw
// reply bytes produced by handler.
type fakeServer struct {
	t  *testing.T
	ln net.Listener

	// handler returns the raw bytes to send for a command received on
	// connection connID (0-based accept order). Returning nil closes the
	// connection without replying. Returning an empty, non-nil slice sends
	// nothing and keeps reading (a stalled reply). handler may be called
	// concurrently from several connection goroutines.
	handler func(connID int, args []string) []byte
	// closeAfterReply makes the server close the connection right after
	// writing handler's reply, which is useful for truncated replies.
	closeAfterReply atomic.Bool

	mu      sync.Mutex
	accepts int
	conns   map[net.Conn]struct{}
	cmds    []recordedCmd

	done      chan struct{}
	closeOnce sync.Once
}

type recordedCmd struct {
	Conn int
	Args []string
}

func startFakeServer(t *testing.T, handler func(connID int, args []string) []byte) *fakeServer {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("fake server listen: %v", err)
	}
	s := &fakeServer{
		t:       t,
		ln:      ln,
		handler: handler,
		conns:   make(map[net.Conn]struct{}),
		done:    make(chan struct{}),
	}
	go s.acceptLoop()
	t.Cleanup(s.Close)
	return s
}

func (s *fakeServer) Addr() string { return s.ln.Addr().String() }

// Close stops accepting, closes the listener and all server-side connections.
// It is idempotent.
func (s *fakeServer) Close() {
	s.closeOnce.Do(func() {
		close(s.done)
		_ = s.ln.Close()
		s.mu.Lock()
		for nc := range s.conns {
			_ = nc.Close()
		}
		s.mu.Unlock()
	})
}

// Accepts reports how many TCP connections the server has accepted.
func (s *fakeServer) Accepts() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.accepts
}

// OpenConns reports how many server-side connections are still open.
func (s *fakeServer) OpenConns() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.conns)
}

// Commands returns a copy of every command received since start.
func (s *fakeServer) Commands() []recordedCmd {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]recordedCmd, len(s.cmds))
	for i, c := range s.cmds {
		out[i] = recordedCmd{Conn: c.Conn, Args: append([]string(nil), c.Args...)}
	}
	return out
}

// CommandArgs returns the argument vectors of every command received.
func (s *fakeServer) CommandArgs() [][]string {
	cmds := s.Commands()
	out := make([][]string, len(cmds))
	for i, c := range cmds {
		out[i] = c.Args
	}
	return out
}

func (s *fakeServer) acceptLoop() {
	for {
		nc, err := s.ln.Accept()
		if err != nil {
			return
		}
		s.mu.Lock()
		id := s.accepts
		s.accepts++
		s.conns[nc] = struct{}{}
		s.mu.Unlock()
		go s.serve(id, nc)
	}
}

func (s *fakeServer) serve(id int, nc net.Conn) {
	defer func() {
		_ = nc.Close()
		s.mu.Lock()
		delete(s.conns, nc)
		s.mu.Unlock()
	}()

	br := bufio.NewReader(nc)
	for {
		args, err := readTestCommand(br)
		if err != nil {
			return
		}
		s.mu.Lock()
		s.cmds = append(s.cmds, recordedCmd{Conn: id, Args: args})
		s.mu.Unlock()

		reply := s.handler(id, args)
		if reply == nil {
			return
		}
		if len(reply) > 0 {
			if _, err := nc.Write(reply); err != nil {
				return
			}
		}
		if s.closeAfterReply.Load() {
			return
		}
	}
}

// readTestCommand parses one RESP2 command (an array of bulk strings).
func readTestCommand(br *bufio.Reader) ([]string, error) {
	line, err := readTestLine(br)
	if err != nil {
		return nil, err
	}
	if len(line) == 0 || line[0] != '*' {
		return nil, fmt.Errorf("fake server: expected array header, got %q", line)
	}
	n, err := strconv.Atoi(line[1:])
	if err != nil || n < 0 {
		return nil, fmt.Errorf("fake server: bad array header %q", line)
	}
	args := make([]string, 0, n)
	for i := 0; i < n; i++ {
		line, err := readTestLine(br)
		if err != nil {
			return nil, err
		}
		if len(line) == 0 || line[0] != '$' {
			return nil, fmt.Errorf("fake server: expected bulk header, got %q", line)
		}
		length, err := strconv.Atoi(line[1:])
		if err != nil || length < 0 {
			return nil, fmt.Errorf("fake server: bad bulk header %q", line)
		}
		buf := make([]byte, length+2)
		if _, err := io.ReadFull(br, buf); err != nil {
			return nil, err
		}
		if string(buf[length:]) != "\r\n" {
			return nil, fmt.Errorf("fake server: bulk string missing CRLF")
		}
		args = append(args, string(buf[:length]))
	}
	return args, nil
}

func readTestLine(br *bufio.Reader) (string, error) {
	line, err := br.ReadString('\n')
	if err != nil {
		return "", err
	}
	if !strings.HasSuffix(line, "\r\n") {
		return "", fmt.Errorf("fake server: line not CRLF terminated: %q", line)
	}
	return strings.TrimSuffix(line, "\r\n"), nil
}

func respBulk(s string) []byte {
	return []byte("$" + strconv.Itoa(len(s)) + "\r\n" + s + "\r\n")
}

func respSimple(s string) []byte { return []byte("+" + s + "\r\n") }
func respErr(s string) []byte    { return []byte("-" + s + "\r\n") }
func respInt(n int64) []byte     { return []byte(":" + strconv.FormatInt(n, 10) + "\r\n") }
func respNilBulk() []byte        { return []byte("$-1\r\n") }
func respNilArray() []byte       { return []byte("*-1\r\n") }
func respArrayRaw(items ...[]byte) []byte {
	out := []byte("*" + strconv.Itoa(len(items)) + "\r\n")
	for _, it := range items {
		out = append(out, it...)
	}
	return out
}

// newTestClient creates a Client pointed at srv, applies mutate when non-nil,
// and registers Close with t.Cleanup.
func newTestClient(t *testing.T, srv *fakeServer, mutate func(*Config)) *Client {
	t.Helper()
	cfg := Config{Addr: srv.Addr()}
	if mutate != nil {
		mutate(&cfg)
	}
	c, err := New(cfg)
	if err != nil {
		t.Fatalf("New(%+v): %v", cfg, err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

// waitFor polls cond until it is true or a 2s deadline expires.
func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

// poolSnapshot returns internal pool counters for white-box assertions.
func poolSnapshot(c *Client) (idle, active, numOpen, waiters int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.idle), len(c.active), c.numOpen, len(c.waiters)
}

// assertCommands compares recorded commands (ignoring connection IDs) with want.
func assertCommands(t testing.TB, srv *fakeServer, want [][]string) {
	t.Helper()
	got := srv.CommandArgs()
	if len(got) != len(want) {
		t.Fatalf("commands = %v, want %v", got, want)
	}
	for i := range want {
		if len(got[i]) != len(want[i]) {
			t.Fatalf("command %d = %v, want %v", i, got[i], want[i])
		}
		for j := range want[i] {
			if got[i][j] != want[i][j] {
				t.Fatalf("command %d = %v, want %v", i, got[i], want[i])
			}
		}
	}
}
