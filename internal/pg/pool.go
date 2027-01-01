package pg

import (
	"bufio"
	"context"
	"fmt"
	"net"
	"sync"
	"time"
)

// DB is a concurrency-safe pool of PostgreSQL connections.
//
// Pooling rules:
//   - At most MaxOpenConns connections exist at once (idle + checked out).
//   - A connection on which the server reported an error (ErrorResponse) is
//     returned to the pool after the response has been drained through
//     ReadyForQuery.
//   - Any network, protocol, timeout or cancellation failure closes the
//     connection instead of returning it to the pool.
//   - There is no global lock held during network I/O.
//
// Retry policy: queries are never re-executed automatically once they may have
// reached the server. The single exception is a pooled connection whose Query
// message could only be partially written (the server cannot execute an
// incomplete message); in that case the connection is discarded and the
// operation is retried once on a fresh connection.
type DB struct {
	dsn            *dsnConfig
	maxOpen        int
	connectTimeout time.Duration
	opTimeout      time.Duration

	mu      sync.Mutex
	idle    []*conn // LIFO stack of idle connections
	numOpen int     // idle + checked out + being dialed
	closed  bool
	wake    chan struct{} // closed and replaced on every state change
}

// New validates cfg.DSN and returns a DB. It performs no network I/O; the
// first connection is established on the first operation.
func New(cfg Config) (*DB, error) {
	dsn, maxOpen, connectTimeout, opTimeout, err := normalizeConfig(cfg)
	if err != nil {
		return nil, err
	}
	return &DB{
		dsn:            dsn,
		maxOpen:        maxOpen,
		connectTimeout: connectTimeout,
		opTimeout:      opTimeout,
		wake:           make(chan struct{}),
	}, nil
}

// notifyLocked wakes every goroutine waiting for pool state to change.
// db.mu must be held.
func (db *DB) notifyLocked() {
	close(db.wake)
	db.wake = make(chan struct{})
}

// Close closes all idle connections and unblocks pending waiters. In-flight
// connections are closed when their operations finish. Close is idempotent.
func (db *DB) Close() error {
	db.mu.Lock()
	if db.closed {
		db.mu.Unlock()
		return nil
	}
	db.closed = true
	idle := db.idle
	db.idle = nil
	db.numOpen -= len(idle)
	db.notifyLocked()
	db.mu.Unlock()

	for _, c := range idle {
		_ = c.nc.Close()
	}
	return nil
}

// opContext derives the context that bounds one operation: the caller's
// deadline if it is earlier than now+OpTimeout, otherwise now+OpTimeout.
func (db *DB) opContext(ctx context.Context) (context.Context, context.CancelFunc) {
	if ctx == nil {
		ctx = context.Background()
	}
	if deadline, ok := ctx.Deadline(); ok && time.Until(deadline) <= db.opTimeout {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, db.opTimeout)
}

// acquire checks out a connection, waiting for one to become free or dialing
// a new one if the pool is below MaxOpenConns. When skipIdle is true, idle
// connections are ignored and either a new connection is dialed or, if the
// pool is at capacity, the caller waits for one to be returned.
func (db *DB) acquire(ctx context.Context, skipIdle bool) (*conn, error) {
	for {
		if err := ctx.Err(); err != nil {
			return nil, fmt.Errorf("pg: acquire connection: %w", err)
		}
		db.mu.Lock()
		if db.closed {
			db.mu.Unlock()
			return nil, ErrClosed
		}
		if !skipIdle && len(db.idle) > 0 {
			last := len(db.idle) - 1
			c := db.idle[last]
			db.idle[last] = nil
			db.idle = db.idle[:last]
			db.mu.Unlock()
			c.reused = true
			return c, nil
		}
		// When skipIdle is set, idle connections are bypassed so that a new
		// connection is dialed; if the pool is full, the wait below ends with
		// skipIdle cleared so any returned connection may be reused.
		if db.numOpen < db.maxOpen {
			db.numOpen++
			db.mu.Unlock()
			c, err := db.dial(ctx)
			if err != nil {
				db.mu.Lock()
				db.numOpen--
				db.notifyLocked()
				db.mu.Unlock()
				// A waiter may now be able to take the freed slot.
				return nil, err
			}
			return c, nil
		}
		wake := db.wake
		db.mu.Unlock()
		select {
		case <-wake:
			skipIdle = false
		case <-ctx.Done():
			return nil, fmt.Errorf("pg: acquire connection: %w", ctx.Err())
		}
	}
}

// dial opens and authenticates a new connection. The slot in numOpen must
// already be reserved by the caller.
func (db *DB) dial(ctx context.Context) (*conn, error) {
	dctx, cancel := context.WithTimeout(ctx, db.connectTimeout)
	defer cancel()

	d := net.Dialer{KeepAlive: 30 * time.Second}
	nc, err := d.DialContext(dctx, "tcp", db.dsn.addr)
	if err != nil {
		return nil, wrapConnErr(dctx, "connect to "+db.dsn.addr, err)
	}
	c := &conn{nc: nc, br: bufio.NewReaderSize(nc, 8192)}
	if err := c.startup(dctx, db.dsn); err != nil {
		_ = nc.Close()
		return nil, err
	}
	return c, nil
}

// release returns a connection to the pool, or closes it when it is unhealthy
// or the pool has been closed.
func (db *DB) release(c *conn, healthy bool) {
	var toClose *conn
	db.mu.Lock()
	if db.closed || !healthy {
		db.numOpen--
		toClose = c
	} else {
		db.idle = append(db.idle, c)
	}
	db.notifyLocked()
	db.mu.Unlock()

	if toClose != nil {
		_ = toClose.nc.Close()
	}
}

// Query executes one SQL statement and returns the column names and rows.
// Placeholders $1..$n are interpolated client-side from args (see package
// docs). Values are returned in text format as string, or nil for SQL NULL.
// When the statement returns no rows, columns and rows may be empty.
func (db *DB) Query(ctx context.Context, sql string, args ...any) (columns []string, rows [][]any, err error) {
	query, err := interpolate(sql, args...)
	if err != nil {
		return nil, nil, err
	}
	opCtx, cancel := db.opContext(ctx)
	defer cancel()

	c, err := db.acquire(opCtx, false)
	if err != nil {
		return nil, nil, err
	}
	for attempt := 0; ; attempt++ {
		res, healthy, retryable, qerr := c.simpleQuery(opCtx, query, true)
		db.release(c, healthy)
		if qerr == nil {
			return res.columns, res.rows, nil
		}
		if retryable && attempt == 0 {
			c, err = db.acquire(opCtx, true)
			if err != nil {
				return nil, nil, err
			}
			continue
		}
		return nil, nil, qerr
	}
}

// Exec executes one SQL statement and returns the number of affected rows
// parsed from the CommandComplete tag ("INSERT 0 1" -> 1, "UPDATE 3" -> 3);
// tags without a count yield 0.
func (db *DB) Exec(ctx context.Context, sql string, args ...any) (rowsAffected int64, err error) {
	query, err := interpolate(sql, args...)
	if err != nil {
		return 0, err
	}
	opCtx, cancel := db.opContext(ctx)
	defer cancel()

	c, err := db.acquire(opCtx, false)
	if err != nil {
		return 0, err
	}
	for attempt := 0; ; attempt++ {
		res, healthy, retryable, qerr := c.simpleQuery(opCtx, query, false)
		db.release(c, healthy)
		if qerr == nil {
			return res.rowsAffected, nil
		}
		if retryable && attempt == 0 {
			c, err = db.acquire(opCtx, true)
			if err != nil {
				return 0, err
			}
			continue
		}
		return 0, qerr
	}
}

// QueryRow executes a query and returns the first row, or ErrNoRows if the
// query returned no rows. Additional rows are read and discarded.
func (db *DB) QueryRow(ctx context.Context, sql string, args ...any) ([]any, error) {
	_, rows, err := db.Query(ctx, sql, args...)
	if err != nil {
		return nil, err
	}
	if len(rows) == 0 {
		return nil, ErrNoRows
	}
	return rows[0], nil
}

// Ping checks that a connection can be obtained and answers a trivial query.
func (db *DB) Ping(ctx context.Context) error {
	_, err := db.Exec(ctx, "SELECT 1")
	return err
}

// IsClosed reports whether Close has been called.
func (db *DB) IsClosed() bool {
	db.mu.Lock()
	defer db.mu.Unlock()
	return db.closed
}

// Stats returns a snapshot of pool counters.
func (db *DB) Stats() (idle, open, maxOpen int) {
	db.mu.Lock()
	defer db.mu.Unlock()
	return len(db.idle), db.numOpen, db.maxOpen
}
