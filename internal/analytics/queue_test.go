package analytics

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type fakeWriter struct {
	mu      sync.Mutex
	batches [][]Event
	events  int
	failErr error
	// block, when non-nil, makes every write wait for the channel to be closed
	// (or receive, which is not used) before continuing.
	block chan struct{}
	// entered is signalled every time a write starts.
	entered chan struct{}
}

func (w *fakeWriter) WriteClicks(ctx context.Context, events []Event) error {
	if w.entered != nil {
		select {
		case w.entered <- struct{}{}:
		default:
		}
	}
	if w.block != nil {
		select {
		case <-w.block:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.failErr != nil {
		err := w.failErr
		w.failErr = nil // fail once, then succeed
		return err
	}
	cp := append([]Event(nil), events...)
	w.batches = append(w.batches, cp)
	w.events += len(cp)
	return nil
}

func (w *fakeWriter) snapshot() (batches int, events int) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return len(w.batches), w.events
}

type fakeMetrics struct {
	mu      sync.Mutex
	depth   int64
	written int64
	dropped int64
}

func (m *fakeMetrics) SetAnalyticsQueueDepth(n int64) {
	m.mu.Lock()
	m.depth = n
	m.mu.Unlock()
}

func (m *fakeMetrics) AddAnalyticsWritten(n int64) {
	m.mu.Lock()
	m.written += n
	m.mu.Unlock()
}

func (m *fakeMetrics) IncAnalyticsDropped() {
	m.mu.Lock()
	m.dropped++
	m.mu.Unlock()
}

func (m *fakeMetrics) snapshot() (depth, written, dropped int64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.depth, m.written, m.dropped
}

func waitFor(t *testing.T, timeout time.Duration, cond func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("timed out after %v waiting for %s", timeout, msg)
}

func ev(i int) Event {
	return Event{Code: "code", ClickedAt: time.Unix(1767225600+int64(i), 0).UTC(), Referrer: "r", UserAgent: "ua", IPHash: "h"}
}

func TestNewQueueValidationAndDefaults(t *testing.T) {
	if _, err := NewQueue(nil, Config{}); err == nil {
		t.Fatal("NewQueue(nil writer) succeeded; want error")
	}
	for _, cfg := range []Config{
		{Capacity: -1}, {BatchSize: -1}, {FlushInterval: -time.Second}, {WriteTimeout: -time.Second},
	} {
		if _, err := NewQueue(&fakeWriter{}, cfg); err == nil {
			t.Errorf("NewQueue(%+v) succeeded; want error", cfg)
		}
	}
	q, err := NewQueue(&fakeWriter{}, Config{})
	if err != nil {
		t.Fatal(err)
	}
	st := q.Stats()
	if st.Capacity != DefaultCapacity {
		t.Fatalf("default capacity = %d; want %d", st.Capacity, DefaultCapacity)
	}
	if q.cfg.BatchSize != DefaultBatchSize || q.cfg.FlushInterval != DefaultFlushInterval || q.cfg.WriteTimeout != DefaultWriteTimeout {
		t.Fatalf("defaults not applied: %+v", q.cfg)
	}
}

func TestBatchSizeTriggersFlushAndCloseDrainsRemainder(t *testing.T) {
	w := &fakeWriter{}
	m := &fakeMetrics{}
	q, err := NewQueue(w, Config{Capacity: 100, BatchSize: 5, FlushInterval: time.Hour, WriteTimeout: time.Second, Metrics: m})
	if err != nil {
		t.Fatal(err)
	}
	q.Start()
	ctx := context.Background()
	for i := 0; i < 12; i++ {
		if !q.Enqueue(ev(i)) {
			t.Fatalf("enqueue %d rejected", i)
		}
	}
	// 10 events reach two full batches without waiting for the hour ticker.
	waitFor(t, time.Second, func() bool { _, events := w.snapshot(); return events == 10 }, "two full batches")
	if b, _ := w.snapshot(); b != 2 {
		t.Fatalf("batches after 12 enqueues = %d; want 2", b)
	}
	if st := q.Stats(); st.Depth != 2 {
		t.Fatalf("depth = %d; want 2 pending", st.Depth)
	}
	closeCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if err := q.Close(closeCtx); err != nil {
		t.Fatalf("Close: %v", err)
	}
	batches, events := w.snapshot()
	if batches != 3 || events != 12 {
		t.Fatalf("after Close: batches=%d events=%d; want 3/12", batches, events)
	}
	st := q.Stats()
	if st.Written != 12 || st.Dropped != 0 || st.Flushed != 3 || st.Failed != 0 || st.Depth != 0 {
		t.Fatalf("stats after Close = %+v", st)
	}
	_, written, dropped := m.snapshot()
	if written != 12 || dropped != 0 {
		t.Fatalf("metrics written=%d dropped=%d; want 12/0", written, dropped)
	}
	if q.Enqueue(ev(99)) {
		t.Fatal("Enqueue succeeded after Close")
	}
	if st.Dropped != 0 {
		t.Fatalf("Dropped = %d after post-Close Enqueue; want 0 (shutdown is not a drop)", st.Dropped)
	}
	if err := q.Close(context.Background()); err != nil {
		t.Fatalf("second Close: %v", err)
	}
}

func TestFlushIntervalFlushesPartialBatch(t *testing.T) {
	w := &fakeWriter{}
	q, err := NewQueue(w, Config{Capacity: 10, BatchSize: 500, FlushInterval: 15 * time.Millisecond, WriteTimeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	q.Start()
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = q.Close(ctx)
	}()
	for i := 0; i < 3; i++ {
		q.Enqueue(ev(i))
	}
	// Wait for the queue's own written counter (updated after the writer
	// returns) rather than the fake's, which is updated mid-WriteClicks.
	waitFor(t, time.Second, func() bool { return q.Stats().Written == 3 }, "interval flush of 3 events")
	b, _ := w.snapshot()
	if b != 1 {
		t.Fatalf("batches = %d; want 1", b)
	}
	if got := q.Stats().Written; got != 3 {
		t.Fatalf("Written = %d; want 3", got)
	}
}

func TestFullQueueDropsWithoutBlocking(t *testing.T) {
	w := &fakeWriter{block: make(chan struct{}), entered: make(chan struct{}, 1)}
	m := &fakeMetrics{}
	q, err := NewQueue(w, Config{Capacity: 3, BatchSize: 1, FlushInterval: 5 * time.Millisecond, WriteTimeout: 5 * time.Second, Metrics: m})
	if err != nil {
		t.Fatal(err)
	}
	q.Start()

	// First event fills a batch and blocks the worker inside the writer.
	q.Enqueue(ev(0))
	<-w.entered

	accepted, dropped := 0, 0
	for i := 0; i < 10; i++ {
		start := time.Now()
		if q.Enqueue(ev(i + 1)) {
			accepted++
		} else {
			dropped++
		}
		if d := time.Since(start); d > 50*time.Millisecond {
			t.Fatalf("Enqueue blocked for %v", d)
		}
	}
	if accepted != 3 || dropped != 7 {
		t.Fatalf("accepted=%d dropped=%d; want 3/7", accepted, dropped)
	}
	st := q.Stats()
	if st.Dropped != 7 {
		t.Fatalf("stats dropped = %d; want 7", st.Dropped)
	}
	if _, _, md := m.snapshot(); md != 7 {
		t.Fatalf("metrics dropped = %d; want 7", md)
	}
	close(w.block)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := q.Close(ctx); err != nil {
		t.Fatalf("Close: %v", err)
	}
	// 1 event in the blocked batch + 3 accepted while blocked = 4 written.
	if _, events := w.snapshot(); events != 4 {
		t.Fatalf("written events = %d; want 4", events)
	}
}

func TestWriterFailureIsCountedAndNextBatchStillFlushes(t *testing.T) {
	var logBuf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logBuf, nil))
	w := &fakeWriter{failErr: errors.New("shard-1: connection refused")}
	q, err := NewQueue(w, Config{Capacity: 10, BatchSize: 2, FlushInterval: 10 * time.Millisecond, WriteTimeout: time.Second, Logger: logger})
	if err != nil {
		t.Fatal(err)
	}
	q.Start()
	q.Enqueue(Event{Code: "SECRETCODE", IPHash: "secret-ip-hash"})
	q.Enqueue(Event{Code: "SECRETCODE"})
	waitFor(t, time.Second, func() bool { return q.Stats().Failed == 1 }, "first failed batch")
	if st := q.Stats(); st.Written != 0 || st.Failed != 1 {
		t.Fatalf("stats after failure = %+v; want written 0 failed 1", st)
	}
	// Logger must carry a structured warning without event payloads or stacks.
	logs := logBuf.String()
	if !strings.Contains(logs, "analytics batch write failed") || !strings.Contains(logs, "events=2") {
		t.Fatalf("expected structured batch failure log, got %q", logs)
	}
	if strings.Contains(logs, "SECRETCODE") || strings.Contains(logs, "secret-ip-hash") || strings.Contains(logs, "goroutine") {
		t.Fatalf("log leaked event payload or stack: %q", logs)
	}
	q.Enqueue(ev(3))
	q.Enqueue(ev(4))
	waitFor(t, time.Second, func() bool { return q.Stats().Written == 2 }, "second batch written")
	if st := q.Stats(); st.Written != 2 || st.Flushed != 1 || st.Failed != 1 {
		t.Fatalf("stats after recovery = %+v", st)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := q.Close(ctx); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

func TestCloseDrainsBufferedEvents(t *testing.T) {
	w := &fakeWriter{}
	q, err := NewQueue(w, Config{Capacity: 50, BatchSize: 100, FlushInterval: time.Hour, WriteTimeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	q.Start()
	for i := 0; i < 7; i++ {
		q.Enqueue(ev(i))
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := q.Close(ctx); err != nil {
		t.Fatalf("Close: %v", err)
	}
	batches, events := w.snapshot()
	if batches != 1 || events != 7 {
		t.Fatalf("batches=%d events=%d; want 1/7", batches, events)
	}
	if q.Stats().Depth != 0 || q.Stats().Written != 7 {
		t.Fatalf("stats = %+v", q.Stats())
	}
}

func TestCloseWithoutStartAndStartAfterClose(t *testing.T) {
	q, err := NewQueue(&fakeWriter{}, Config{})
	if err != nil {
		t.Fatal(err)
	}
	if err := q.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}
	q.Start() // must be a no-op, not a second close of doneCh
	if err := q.Close(context.Background()); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	if q.Enqueue(ev(1)) {
		t.Fatal("Enqueue after Close succeeded")
	}
}

func TestCloseRespectsContextWhileWriterIsStuck(t *testing.T) {
	w := &fakeWriter{block: make(chan struct{}), entered: make(chan struct{}, 1)}
	q, err := NewQueue(w, Config{Capacity: 10, BatchSize: 1, FlushInterval: time.Millisecond, WriteTimeout: 10 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	q.Start()
	q.Enqueue(ev(1))
	<-w.entered

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := q.Close(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Close error = %v; want context.DeadlineExceeded", err)
	}
	close(w.block) // let the worker finish
	waitFor(t, time.Second, func() bool { return q.Stats().Written == 1 }, "worker to finish after unblock")
	if err := q.Close(context.Background()); err != nil {
		t.Fatalf("second Close: %v", err)
	}
}

func TestEnqueueDefaultsTimestamp(t *testing.T) {
	now := time.Date(2027, 1, 1, 12, 0, 0, 0, time.UTC)
	w := &fakeWriter{}
	q, err := NewQueue(w, Config{Capacity: 10, BatchSize: 1, FlushInterval: time.Hour, WriteTimeout: time.Second, Now: func() time.Time { return now }})
	if err != nil {
		t.Fatal(err)
	}
	q.Start()
	q.Enqueue(Event{Code: "abc"})
	waitFor(t, time.Second, func() bool { _, n := w.snapshot(); return n == 1 }, "batch flush")
	w.mu.Lock()
	got := w.batches[0][0]
	w.mu.Unlock()
	if !got.ClickedAt.Equal(now) {
		t.Fatalf("ClickedAt = %v; want %v", got.ClickedAt, now)
	}
	explicit := now.Add(-time.Hour)
	waitFor(t, time.Second, func() bool { return q.Stats().Written == 1 }, "first written")
	q.Enqueue(Event{Code: "abc", ClickedAt: explicit})
	waitFor(t, time.Second, func() bool { _, n := w.snapshot(); return n == 2 }, "second batch flush")
	w.mu.Lock()
	got = w.batches[1][0]
	w.mu.Unlock()
	if !got.ClickedAt.Equal(explicit) {
		t.Fatalf("explicit ClickedAt overwritten: %v; want %v", got.ClickedAt, explicit)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_ = q.Close(ctx)
}

func TestConcurrentEnqueueNeverLosesAcceptedEvents(t *testing.T) {
	w := &fakeWriter{}
	m := &fakeMetrics{}
	q, err := NewQueue(w, Config{Capacity: 10000, BatchSize: 50, FlushInterval: 5 * time.Millisecond, WriteTimeout: 5 * time.Second, Metrics: m})
	if err != nil {
		t.Fatal(err)
	}
	q.Start()
	const goroutines, perGoroutine = 50, 200
	var accepted atomic.Int64
	var wg sync.WaitGroup
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < perGoroutine; i++ {
				if q.Enqueue(Event{Code: "c", Referrer: strings.Repeat("x", g%7), IPHash: "h"}) {
					accepted.Add(1)
				}
			}
		}(g)
	}
	wg.Wait()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := q.Close(ctx); err != nil {
		t.Fatalf("Close: %v", err)
	}
	st := q.Stats()
	if int64(st.Written)+st.Dropped != goroutines*perGoroutine {
		t.Fatalf("written(%d)+dropped(%d) != %d", st.Written, st.Dropped, goroutines*perGoroutine)
	}
	if int64(st.Written) != accepted.Load() {
		t.Fatalf("written = %d; accepted by Enqueue = %d", st.Written, accepted.Load())
	}
	if _, events := w.snapshot(); int64(events) != st.Written {
		t.Fatalf("writer saw %d events; stats say %d", events, st.Written)
	}
	_, mWritten, mDropped := m.snapshot()
	if mWritten != st.Written || mDropped != st.Dropped {
		t.Fatalf("metrics written=%d dropped=%d; stats written=%d dropped=%d", mWritten, mDropped, st.Written, st.Dropped)
	}
	if st.Depth != 0 {
		t.Fatalf("depth = %d after Close; want 0", st.Depth)
	}
}

func TestMetricsDepthTracksQueue(t *testing.T) {
	m := &fakeMetrics{}
	q, err := NewQueue(&fakeWriter{}, Config{Capacity: 4, FlushInterval: time.Hour, Metrics: m})
	if err != nil {
		t.Fatal(err)
	}
	q.Enqueue(ev(1))
	q.Enqueue(ev(2))
	if depth, _, _ := m.snapshot(); depth != 2 {
		t.Fatalf("metrics depth = %d; want 2", depth)
	}
	if err := q.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
}
