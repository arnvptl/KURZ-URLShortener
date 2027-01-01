// Package analytics implements the redirect click pipeline: a bounded,
// non-blocking in-memory queue and a batch writer that flushes to Postgres every
// FlushInterval or as soon as BatchSize events are pending.
//
// Enqueue never blocks and never returns an error: when the queue is full the
// event is dropped and counted. Click analytics is deliberately best-effort so
// that a slow database or a traffic spike can never add latency to a redirect.
package analytics

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"
)

// Defaults for the click queue.
const (
	DefaultCapacity      = 8192
	DefaultBatchSize     = 500
	DefaultFlushInterval = time.Second
	DefaultWriteTimeout  = 5 * time.Second
)

// Event is one click on a short link, captured at redirect time.
type Event struct {
	// Code is the short code that was requested.
	Code string
	// ClickedAt is the time the redirect was served (UTC).
	ClickedAt time.Time
	// Referrer is the sanitized Referer header, truncated by the caller.
	Referrer string
	// UserAgent is the sanitized User-Agent header, truncated by the caller.
	UserAgent string
	// IPHash is a salted hash of the client IP; raw IPs are not stored.
	IPHash string
}

// Writer persists a batch of click events. WriteClicks should return an error
// if any part of the batch could not be stored. It must not retain the slice.
type Writer interface {
	WriteClicks(ctx context.Context, events []Event) error
}

// Metrics receives queue metrics. Any method may be called concurrently.
// *metrics.Metrics satisfies this interface; tests use a fake.
type Metrics interface {
	SetAnalyticsQueueDepth(n int64)
	AddAnalyticsWritten(n int64)
	IncAnalyticsDropped()
}

// Config configures a Queue. Zero values select the defaults above.
type Config struct {
	Capacity      int
	BatchSize     int
	FlushInterval time.Duration
	WriteTimeout  time.Duration
	// Logger receives one warning per failed batch. Defaults to a discard logger.
	Logger *slog.Logger
	// Metrics is optional.
	Metrics Metrics
	// Now returns the current time (tests). Defaults to time.Now.
	Now func() time.Time
}

// Stats is a point-in-time view of queue activity, used by tests and callers
// that want structured counters.
type Stats struct {
	Capacity int
	Depth    int
	Dropped  int64
	Written  int64
	Flushed  int64 // successfully committed batches
	Failed   int64 // failed batches (events in them are lost by design)
}

// Queue is a bounded buffered channel plus a batching worker. It is safe for
// concurrent Enqueue calls and must be started with Start before events are
// expected to be flushed.
type Queue struct {
	cfg    Config
	writer Writer
	ch     chan Event
	now    func() time.Time

	// pending counts accepted events that have not yet been handed to the
	// writer: events waiting in the channel plus events held in the worker's
	// current batch. It is what the queue depth gauge reports.
	pending    atomic.Int64
	dropped    atomic.Int64
	written    atomic.Int64
	flushed    atomic.Int64
	failed     atomic.Int64
	closedFlag atomic.Bool // lock-free fast path for Enqueue
	stopCh     chan struct{}
	doneCh     chan struct{}

	// mu guards lifecycle transitions (Start/Close) so a worker is started at
	// most once and doneCh is closed at most once.
	mu      sync.Mutex
	started bool
	closed  bool
}

// NewQueue validates cfg, applies defaults and returns a queue. No goroutine is
// started until Start is called.
func NewQueue(writer Writer, cfg Config) (*Queue, error) {
	if writer == nil {
		return nil, errors.New("analytics: nil writer")
	}
	if cfg.Capacity < 0 || cfg.BatchSize < 0 || cfg.FlushInterval < 0 || cfg.WriteTimeout < 0 {
		return nil, errors.New("analytics: negative Capacity, BatchSize, FlushInterval or WriteTimeout")
	}
	if cfg.Capacity == 0 {
		cfg.Capacity = DefaultCapacity
	}
	if cfg.BatchSize == 0 {
		cfg.BatchSize = DefaultBatchSize
	}
	if cfg.FlushInterval == 0 {
		cfg.FlushInterval = DefaultFlushInterval
	}
	if cfg.WriteTimeout == 0 {
		cfg.WriteTimeout = DefaultWriteTimeout
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.New(slog.DiscardHandler)
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	return &Queue{
		cfg:    cfg,
		writer: writer,
		ch:     make(chan Event, cfg.Capacity),
		now:    cfg.Now,
		stopCh: make(chan struct{}),
		doneCh: make(chan struct{}),
	}, nil
}

// Start launches the batching worker. It is idempotent; the worker runs until
// Close is called.
func (q *Queue) Start() {
	q.mu.Lock()
	if q.started || q.closed {
		q.mu.Unlock()
		return
	}
	q.started = true
	q.mu.Unlock()
	go q.run()
}

// Enqueue offers ev to the queue without blocking. It returns true if the event
// was accepted and false if the queue is full or the queue has been closed. A
// full queue drops the event and increments the dropped counter; it is never
// an error on the redirect path.
func (q *Queue) Enqueue(ev Event) bool {
	if q.closedFlag.Load() {
		return false
	}
	if ev.ClickedAt.IsZero() {
		ev.ClickedAt = q.now().UTC()
	}
	select {
	case q.ch <- ev:
		q.reportDepth(q.pending.Add(1))
		return true
	default:
		q.dropped.Add(1)
		if q.cfg.Metrics != nil {
			q.cfg.Metrics.IncAnalyticsDropped()
		}
		return false
	}
}

// Close stops accepting events, lets the worker drain whatever is buffered and
// flush it, and waits for the worker to finish or for ctx to expire. Close is
// idempotent. If ctx expires first, Close returns ctx.Err(); the worker keeps
// draining in the background and closes doneCh when finished.
func (q *Queue) Close(ctx context.Context) error {
	q.mu.Lock()
	if !q.closed {
		q.closed = true
		q.closedFlag.Store(true)
		if !q.started {
			// No worker was ever started, so there is nothing to drain. Closing
			// doneCh here means later Close calls return immediately.
			close(q.doneCh)
		}
		close(q.stopCh)
	}
	q.mu.Unlock()

	select {
	case <-q.doneCh:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Stats returns a snapshot of queue counters.
func (q *Queue) Stats() Stats {
	return Stats{
		Capacity: q.cfg.Capacity,
		Depth:    int(q.pending.Load()),
		Dropped:  q.dropped.Load(),
		Written:  q.written.Load(),
		Flushed:  q.flushed.Load(),
		Failed:   q.failed.Load(),
	}
}

func (q *Queue) reportDepth(pending int64) {
	if q.cfg.Metrics != nil {
		q.cfg.Metrics.SetAnalyticsQueueDepth(pending)
	}
}

// run is the single worker goroutine. It owns the current batch slice.
func (q *Queue) run() {
	defer close(q.doneCh)
	ticker := time.NewTicker(q.cfg.FlushInterval)
	defer ticker.Stop()

	batch := make([]Event, 0, q.cfg.BatchSize)

	flush := func() {
		if len(batch) == 0 {
			return
		}
		// The write is detached from any request context: it must not be
		// cancelled just because the request that produced the click finished.
		writeCtx, cancel := context.WithTimeout(context.Background(), q.cfg.WriteTimeout)
		err := q.writer.WriteClicks(writeCtx, batch)
		cancel()
		n := len(batch)
		// Events leave the pending set once the write attempt completes,
		// whether it succeeded or failed (failed batches are dropped by design).
		q.reportDepth(q.pending.Add(-int64(n)))
		if err != nil {
			// Structured, bounded logging: no stack traces, no event payloads.
			// Log before publishing the failed counter so an observer that sees
			// Stats().Failed == 1 is guaranteed the log line is already written.
			q.cfg.Logger.Warn("analytics batch write failed; events dropped",
				slog.Int("events", n),
				slog.String("error", err.Error()),
			)
			q.failed.Add(1)
		} else {
			q.flushed.Add(1)
			q.written.Add(int64(n))
			if q.cfg.Metrics != nil {
				q.cfg.Metrics.AddAnalyticsWritten(int64(n))
			}
		}
		// Clear references so flushed events can be garbage collected and the
		// backing array is reused for the next batch.
		clear(batch)
		batch = batch[:0]
	}

	drain := func() {
		for {
			select {
			case ev := <-q.ch:
				batch = append(batch, ev)
				if len(batch) >= q.cfg.BatchSize {
					flush()
				}
			default:
				flush()
				return
			}
		}
	}

	for {
		select {
		case ev := <-q.ch:
			batch = append(batch, ev)
			if len(batch) >= q.cfg.BatchSize {
				flush()
			}
		case <-ticker.C:
			flush()
		case <-q.stopCh:
			drain()
			return
		}
	}
}
