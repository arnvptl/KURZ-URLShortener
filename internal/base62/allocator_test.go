package base62

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sort"
	"sync"
	"testing"
	"time"
)

// funcSource adapts a function to RangeSource.
type funcSource func(ctx context.Context, size int64) (int64, error)

func (f funcSource) NextRange(ctx context.Context, size int64) (int64, error) {
	return f(ctx, size)
}

// fakeSource is a concurrency-recording RangeSource that hands out contiguous
// ranges starting at nextStart on every successful call.
type fakeSource struct {
	mu sync.Mutex

	nextStart int64
	failLeft  int
	failErr   error
	failCalls map[int]error
	delay     time.Duration

	calls     int
	active    int
	maxActive int
	lastCtx   context.Context
	sizes     []int64
	starts    []int64
}

func newFakeSource(start int64) *fakeSource {
	return &fakeSource{nextStart: start, failErr: errors.New("fake source failure")}
}

func (f *fakeSource) NextRange(ctx context.Context, size int64) (int64, error) {
	f.mu.Lock()
	f.active++
	if f.active > f.maxActive {
		f.maxActive = f.active
	}
	f.calls++
	call := f.calls
	f.lastCtx = ctx
	delay := f.delay
	f.mu.Unlock()

	if delay > 0 {
		time.Sleep(delay)
	}

	f.mu.Lock()
	defer func() {
		f.active--
		f.mu.Unlock()
	}()

	if f.failLeft > 0 {
		f.failLeft--
		return 0, f.failErr
	}
	if err, ok := f.failCalls[call]; ok {
		return 0, err
	}
	if size < 1 {
		return 0, fmt.Errorf("fake source: invalid size %d", size)
	}
	start := f.nextStart
	f.nextStart += size
	f.sizes = append(f.sizes, size)
	f.starts = append(f.starts, start)
	return start, nil
}

func (f *fakeSource) callCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

func (f *fakeSource) maxConcurrent() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.maxActive
}

func (f *fakeSource) recordedSizes() []int64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]int64(nil), f.sizes...)
}

func (f *fakeSource) recordedStarts() []int64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]int64(nil), f.starts...)
}

func mustAllocator(t *testing.T, source RangeSource, rangeSize int64) *Allocator {
	t.Helper()
	a, err := NewAllocator(source, rangeSize)
	if err != nil {
		t.Fatalf("NewAllocator(%T, %d) error: %v", source, rangeSize, err)
	}
	return a
}

func TestNewAllocatorValidation(t *testing.T) {
	if a, err := NewAllocator(nil, 10); !errors.Is(err, ErrNilSource) {
		t.Errorf("NewAllocator(nil, 10) error = %v, want ErrNilSource", err)
	} else if a != nil {
		t.Errorf("NewAllocator(nil, 10) returned non-nil allocator")
	}

	fs := newFakeSource(0)
	for _, size := range []int64{0, -1, -100, math.MinInt64} {
		a, err := NewAllocator(fs, size)
		if !errors.Is(err, ErrInvalidRangeSize) {
			t.Errorf("NewAllocator(fs, %d) error = %v, want ErrInvalidRangeSize", size, err)
		}
		if a != nil {
			t.Errorf("NewAllocator(fs, %d) returned non-nil allocator", size)
		}
	}

	a := mustAllocator(t, fs, 1)
	if fs.callCount() != 0 {
		t.Errorf("constructor called source %d times, want 0 (lazy reservation)", fs.callCount())
	}
	// The first Next always reserves a range, even for rangeSize 1.
	id, err := a.Next(context.Background())
	if err != nil || id != 0 {
		t.Fatalf("Next() = %d, %v; want 0, nil", id, err)
	}
	if fs.callCount() != 1 {
		t.Errorf("source calls after first Next = %d, want 1", fs.callCount())
	}
}

func TestAllocatorSequential(t *testing.T) {
	fs := newFakeSource(0)
	a := mustAllocator(t, fs, 3)
	ctx := context.Background()

	want := []int64{0, 1, 2, 3, 4, 5, 6}
	for i, w := range want {
		got, err := a.Next(ctx)
		if err != nil {
			t.Fatalf("Next #%d error: %v", i, err)
		}
		if got != w {
			t.Fatalf("Next #%d = %d, want %d", i, got, w)
		}
	}
	if calls := fs.callCount(); calls != 3 {
		t.Errorf("source calls = %d, want 3", calls)
	}
	wantSizes := []int64{3, 3, 3}
	wantStarts := []int64{0, 3, 6}
	for i, got := range fs.recordedSizes() {
		if got != wantSizes[i] {
			t.Errorf("call %d size = %d, want %d", i, got, wantSizes[i])
		}
	}
	for i, got := range fs.recordedStarts() {
		if got != wantStarts[i] {
			t.Errorf("successful call %d start = %d, want %d", i, got, wantStarts[i])
		}
	}
}

func TestAllocatorExactSourceCalls(t *testing.T) {
	tests := []struct {
		n         int
		rangeSize int64
		wantCalls int
	}{
		{1, 10, 1},
		{9, 10, 1},
		{10, 10, 1},
		{11, 10, 2},
		{20, 10, 2},
		{21, 10, 3},
		{25, 10, 3},
		{1, 1, 1},
		{7, 1, 7},
		{1000, 37, 28}, // ceil(1000/37) = 28 (27*37 = 999)
		{999, 37, 27},
	}
	for _, tc := range tests {
		t.Run(fmt.Sprintf("n=%d_range=%d", tc.n, tc.rangeSize), func(t *testing.T) {
			fs := newFakeSource(0)
			a := mustAllocator(t, fs, tc.rangeSize)
			for i := 0; i < tc.n; i++ {
				got, err := a.Next(context.Background())
				if err != nil {
					t.Fatalf("Next #%d error: %v", i, err)
				}
				if got != int64(i) {
					t.Fatalf("Next #%d = %d, want %d", i, got, i)
				}
			}
			if calls := fs.callCount(); calls != tc.wantCalls {
				t.Errorf("source calls for %d ids with rangeSize %d = %d, want %d",
					tc.n, tc.rangeSize, calls, tc.wantCalls)
			}
			for i, size := range fs.recordedSizes() {
				if size != tc.rangeSize {
					t.Errorf("recorded call %d size = %d, want %d", i, size, tc.rangeSize)
				}
			}
		})
	}
}

func TestAllocatorNonZeroStart(t *testing.T) {
	fs := newFakeSource(1000)
	a := mustAllocator(t, fs, 100)
	for i := int64(0); i < 250; i++ {
		got, err := a.Next(context.Background())
		if err != nil {
			t.Fatalf("Next #%d error: %v", i, err)
		}
		if got != 1000+i {
			t.Fatalf("Next #%d = %d, want %d", i, got, 1000+i)
		}
	}
	if calls := fs.callCount(); calls != 3 {
		t.Errorf("source calls = %d, want 3", calls)
	}
	wantStarts := []int64{1000, 1100, 1200}
	for i, got := range fs.recordedStarts() {
		if got != wantStarts[i] {
			t.Errorf("start[%d] = %d, want %d", i, got, wantStarts[i])
		}
	}
}

func TestAllocatorContextForwarded(t *testing.T) {
	type ctxKey struct{}
	ctx := context.WithValue(context.Background(), ctxKey{}, "marker")
	fs := newFakeSource(0)
	a := mustAllocator(t, fs, 5)

	id, err := a.Next(ctx)
	if err != nil || id != 0 {
		t.Fatalf("Next() = %d, %v; want 0, nil", id, err)
	}
	fs.mu.Lock()
	gotCtx := fs.lastCtx
	fs.mu.Unlock()
	if gotCtx != ctx {
		t.Errorf("source received ctx %v, want the caller's ctx", gotCtx)
	}

	// A canceled ctx is only observed by the source when a refill is needed.
	cctx, cancel := context.WithCancel(context.Background())
	cancel()
	// Still inside the locally reserved range: no source call, so cancellation
	// must not matter.
	id, err = a.Next(cctx)
	if err != nil || id != 1 {
		t.Errorf("Next(canceled) inside local range = %d, %v; want 1, nil", id, err)
	}
	if calls := fs.callCount(); calls != 1 {
		t.Errorf("source calls = %d, want 1 (no refill needed)", calls)
	}

	var captured context.Context
	src := funcSource(func(ctx context.Context, size int64) (int64, error) {
		captured = ctx
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		return 50, nil
	})
	b := mustAllocator(t, src, 3)
	if _, err := b.Next(cctx); !errors.Is(err, context.Canceled) {
		t.Errorf("Next(canceled) at refill error = %v, want context.Canceled", err)
	}
	if captured != cctx {
		t.Errorf("source did not receive the caller's canceled ctx")
	}
	// State must not advance on failure: the next call with a live ctx retries.
	id, err = b.Next(context.Background())
	if err != nil || id != 50 {
		t.Errorf("Next after canceled refill = %d, %v; want 50, nil", id, err)
	}
	if id, err = b.Next(context.Background()); err != nil || id != 51 {
		t.Errorf("Next() = %d, %v; want 51, nil", id, err)
	}
}

func TestAllocatorSourceErrorNoAdvance(t *testing.T) {
	fs := newFakeSource(0)
	fs.failLeft = 1
	a := mustAllocator(t, fs, 3)

	id, err := a.Next(context.Background())
	if err == nil {
		t.Fatal("Next() error = nil, want source error")
	}
	if !errors.Is(err, fs.failErr) {
		t.Errorf("error = %v, want wrapping fake source failure", err)
	}
	if id != 0 {
		t.Errorf("Next() returned id %d alongside error, want 0", id)
	}
	if calls := fs.callCount(); calls != 1 {
		t.Errorf("source calls = %d, want 1", calls)
	}
	if sizes := fs.recordedSizes(); len(sizes) != 0 {
		t.Errorf("recorded successful ranges = %v, want none", sizes)
	}

	// A subsequent call retries the reservation and succeeds.
	id, err = a.Next(context.Background())
	if err != nil || id != 0 {
		t.Fatalf("Next() after failed reservation = %d, %v; want 0, nil", id, err)
	}
	if calls := fs.callCount(); calls != 2 {
		t.Errorf("source calls = %d, want 2", calls)
	}
	for want := int64(1); want <= 2; want++ {
		if got, err := a.Next(context.Background()); err != nil || got != want {
			t.Errorf("Next() = %d, %v; want %d, nil", got, err, want)
		}
	}
	if calls := fs.callCount(); calls != 2 {
		t.Errorf("source calls after draining local range = %d, want 2", calls)
	}
}

func TestAllocatorErrorAtRefillBoundary(t *testing.T) {
	boom := errors.New("refill failed")
	fs := newFakeSource(0)
	fs.failCalls = map[int]error{2: boom}
	a := mustAllocator(t, fs, 2)
	ctx := context.Background()

	for _, want := range []int64{0, 1} {
		got, err := a.Next(ctx)
		if err != nil || got != want {
			t.Fatalf("Next() = %d, %v; want %d, nil", got, err, want)
		}
	}
	if calls := fs.callCount(); calls != 1 {
		t.Fatalf("source calls = %d, want 1", calls)
	}

	// Local range exhausted: the refill fails and must not advance state.
	id, err := a.Next(ctx)
	if !errors.Is(err, boom) {
		t.Fatalf("Next() at failing refill error = %v, want %v", err, boom)
	}
	if id != 0 {
		t.Errorf("failed refill returned id %d, want 0", id)
	}
	if calls := fs.callCount(); calls != 2 {
		t.Errorf("source calls = %d, want 2", calls)
	}

	// Retry succeeds with the next range [2, 3]; no ids skipped or duplicated.
	want := []int64{2, 3, 4}
	for i, w := range want {
		got, err := a.Next(ctx)
		if err != nil || got != w {
			t.Fatalf("Next() #%d = %d, %v; want %d, nil", i, got, err, w)
		}
	}
	if calls := fs.callCount(); calls != 4 { // failed call 2, ranges at calls 1, 3, 4
		t.Errorf("source calls = %d, want 4", calls)
	}
	wantStarts := []int64{0, 2, 4}
	for i, got := range fs.recordedStarts() {
		if got != wantStarts[i] {
			t.Errorf("start[%d] = %d, want %d", i, got, wantStarts[i])
		}
	}
}

func TestAllocatorNegativeStart(t *testing.T) {
	starts := []int64{-1, -math.MaxInt64, 0}
	calls := 0
	src := funcSource(func(ctx context.Context, size int64) (int64, error) {
		s := starts[calls]
		calls++
		return s, nil
	})
	a := mustAllocator(t, src, 4)
	ctx := context.Background()

	for i, bad := range []int64{-1, -math.MaxInt64} {
		id, err := a.Next(ctx)
		if !errors.Is(err, ErrNegativeStart) {
			t.Errorf("case %d (start %d): error = %v, want ErrNegativeStart", i, bad, err)
		}
		if id != 0 {
			t.Errorf("case %d: returned id %d on error, want 0", i, id)
		}
	}
	if calls != 2 {
		t.Fatalf("source calls = %d, want 2", calls)
	}

	id, err := a.Next(ctx)
	if err != nil || id != 0 {
		t.Fatalf("Next() after negative starts = %d, %v; want 0, nil", id, err)
	}
	for _, want := range []int64{1, 2, 3} {
		if got, err := a.Next(ctx); err != nil || got != want {
			t.Errorf("Next() = %d, %v; want %d, nil", got, err, want)
		}
	}
	if calls != 3 {
		t.Errorf("source calls = %d, want 3", calls)
	}
}

func TestAllocatorOverflow(t *testing.T) {
	t.Run("range overflow rejected then boundary accepted", func(t *testing.T) {
		const rangeSize int64 = 5
		var next int64
		calls := 0
		src := funcSource(func(ctx context.Context, size int64) (int64, error) {
			if size != rangeSize {
				t.Errorf("source called with size %d, want %d", size, rangeSize)
			}
			calls++
			return next, nil
		})
		a := mustAllocator(t, src, rangeSize)
		ctx := context.Background()

		// start + rangeSize overflows int64 for these starts.
		for _, bad := range []int64{math.MaxInt64 - rangeSize + 1, math.MaxInt64 - 1, math.MaxInt64} {
			next = bad
			id, err := a.Next(ctx)
			if !errors.Is(err, ErrRangeOverflow) {
				t.Errorf("start %d: error = %v, want ErrRangeOverflow", bad, err)
			}
			if id != 0 {
				t.Errorf("start %d: returned id %d on error, want 0", bad, id)
			}
		}
		if calls != 3 {
			t.Fatalf("source calls = %d, want 3", calls)
		}

		// Largest start whose exclusive end fits in int64.
		validStart := int64(math.MaxInt64 - rangeSize)
		next = validStart
		for i := int64(0); i < rangeSize; i++ {
			got, err := a.Next(ctx)
			if err != nil {
				t.Fatalf("Next() #%d at valid boundary error: %v", i, err)
			}
			if want := validStart + i; got != want {
				t.Fatalf("Next() #%d = %d, want %d", i, got, want)
			}
		}
		if calls != 4 {
			t.Errorf("source calls = %d, want 4", calls)
		}

		// Next refill overflows again and must not advance state.
		next = math.MaxInt64
		if _, err := a.Next(ctx); !errors.Is(err, ErrRangeOverflow) {
			t.Errorf("refill overflow error = %v, want ErrRangeOverflow", err)
		}
		if calls != 5 {
			t.Errorf("source calls = %d, want 5", calls)
		}
	})

	t.Run("rangeSize 1 at MaxInt64", func(t *testing.T) {
		start := int64(math.MaxInt64)
		src := funcSource(func(ctx context.Context, size int64) (int64, error) {
			return start, nil
		})
		a := mustAllocator(t, src, 1)
		// Conservative: start+rangeSize = MaxInt64+1 overflows int64.
		if _, err := a.Next(context.Background()); !errors.Is(err, ErrRangeOverflow) {
			t.Errorf("error = %v, want ErrRangeOverflow", err)
		}
	})

	t.Run("huge valid range", func(t *testing.T) {
		start := int64(0)
		src := funcSource(func(ctx context.Context, size int64) (int64, error) {
			if size != math.MaxInt64 {
				t.Errorf("size = %d, want MaxInt64", size)
			}
			return start, nil
		})
		a := mustAllocator(t, src, math.MaxInt64)
		for want := int64(0); want < 3; want++ {
			got, err := a.Next(context.Background())
			if err != nil || got != want {
				t.Fatalf("Next() = %d, %v; want %d, nil", got, err, want)
			}
		}
	})

	t.Run("start 1 with rangeSize MaxInt64 overflows", func(t *testing.T) {
		src := funcSource(func(ctx context.Context, size int64) (int64, error) {
			return 1, nil
		})
		a := mustAllocator(t, src, math.MaxInt64)
		if _, err := a.Next(context.Background()); !errors.Is(err, ErrRangeOverflow) {
			t.Errorf("error = %v, want ErrRangeOverflow", err)
		}
	})
}

func TestAllocatorConcurrent(t *testing.T) {
	const (
		workers   = 50
		perWorker = 200
		rangeSize = 17
		total     = workers * perWorker
	)
	fs := newFakeSource(0)
	a := mustAllocator(t, fs, rangeSize)

	results := make([][]int64, workers)
	errs := make(chan error, total)
	startCh := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(workers)
	for w := 0; w < workers; w++ {
		results[w] = make([]int64, perWorker)
		go func(w int) {
			defer wg.Done()
			<-startCh
			for i := 0; i < perWorker; i++ {
				id, err := a.Next(context.Background())
				if err != nil {
					errs <- fmt.Errorf("worker %d call %d: %w", w, i, err)
					return
				}
				results[w][i] = id
			}
		}(w)
	}
	close(startCh)
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent Next error: %v", err)
	}

	all := make([]int64, 0, total)
	for _, r := range results {
		all = append(all, r...)
	}
	if len(all) != total {
		t.Fatalf("got %d ids, want %d", len(all), total)
	}
	sort.Slice(all, func(i, j int) bool { return all[i] < all[j] })
	for i, id := range all {
		if id != int64(i) {
			t.Fatalf("sorted ids[%d] = %d, want %d (duplicate, gap, or out-of-order range)", i, id, i)
		}
	}

	wantCalls := (total + rangeSize - 1) / rangeSize
	if calls := fs.callCount(); calls != wantCalls {
		t.Errorf("source calls = %d, want %d (ceil(%d/%d))", calls, wantCalls, total, rangeSize)
	}
	if mc := fs.maxConcurrent(); mc != 1 {
		t.Errorf("source max concurrent calls = %d, want 1", mc)
	}
	for i, size := range fs.recordedSizes() {
		if size != rangeSize {
			t.Errorf("call %d size = %d, want %d", i, size, rangeSize)
		}
	}
	starts := fs.recordedStarts()
	for i, s := range starts {
		if want := int64(i) * rangeSize; s != want {
			t.Errorf("start[%d] = %d, want %d", i, s, want)
		}
	}
	t.Logf("%d concurrent Next calls used %d source ranges of %d ids (last range left %d ids unused)",
		total, len(starts), rangeSize, wantCalls*rangeSize-total)
}

func TestAllocatorSlowSourceSharedRange(t *testing.T) {
	const (
		workers   = 50
		rangeSize = 50
		delay     = 40 * time.Millisecond
	)
	fs := newFakeSource(0)
	fs.delay = delay
	a := mustAllocator(t, fs, rangeSize)

	results := make([]int64, workers)
	errs := make([]error, workers)
	startCh := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(workers)
	for w := 0; w < workers; w++ {
		go func(w int) {
			defer wg.Done()
			<-startCh
			results[w], errs[w] = a.Next(context.Background())
		}(w)
	}
	begin := time.Now()
	close(startCh)
	wg.Wait()
	elapsed := time.Since(begin)

	for w, err := range errs {
		if err != nil {
			t.Fatalf("worker %d error: %v", w, err)
		}
	}
	sort.Slice(results, func(i, j int) bool { return results[i] < results[j] })
	for i, id := range results {
		if id != int64(i) {
			t.Fatalf("results[%d] = %d, want %d", i, id, i)
		}
	}
	if calls := fs.callCount(); calls != 1 {
		t.Errorf("source calls = %d, want 1 (all callers share one fetched range)", calls)
	}
	if mc := fs.maxConcurrent(); mc != 1 {
		t.Errorf("source max concurrent calls = %d, want 1", mc)
	}
	if elapsed < delay {
		t.Errorf("all Next calls returned in %v, want at least the %v source call delay", elapsed, delay)
	}
	t.Logf("%d callers waited %v and shared 1 fetched range of %d ids", workers, elapsed, rangeSize)
}

func TestAllocatorConcurrentFailureRetry(t *testing.T) {
	const (
		workers   = 10
		rangeSize = 2
	)
	boom := errors.New("transient source failure")
	fs := newFakeSource(0)
	fs.failCalls = map[int]error{1: boom}
	a := mustAllocator(t, fs, rangeSize)

	type res struct {
		id  int64
		err error
	}
	out := make([]res, workers)
	startCh := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(workers)
	for w := 0; w < workers; w++ {
		go func(w int) {
			defer wg.Done()
			<-startCh
			id, err := a.Next(context.Background())
			out[w] = res{id: id, err: err}
		}(w)
	}
	close(startCh)
	wg.Wait()

	errCount := 0
	success := make([]int64, 0, workers)
	for _, r := range out {
		if r.err != nil {
			errCount++
			if !errors.Is(r.err, boom) {
				t.Errorf("unexpected error: %v", r.err)
			}
			continue
		}
		success = append(success, r.id)
	}
	if errCount != 1 {
		t.Errorf("got %d errors, want exactly 1 (the failed first fetch)", errCount)
	}
	sort.Slice(success, func(i, j int) bool { return success[i] < success[j] })
	if len(success) != workers-1 {
		t.Fatalf("got %d successful ids, want %d", len(success), workers-1)
	}
	for i, id := range success {
		if id != int64(i) {
			t.Errorf("success[%d] = %d, want %d", i, id, i)
		}
	}
	// 1 failed call + ceil(9 successful ids / 2 per range) = 5 successful fetches.
	const wantCalls = 1 + 5
	if calls := fs.callCount(); calls != wantCalls {
		t.Errorf("source calls = %d, want %d", calls, wantCalls)
	}
	if mc := fs.maxConcurrent(); mc != 1 {
		t.Errorf("source max concurrent calls = %d, want 1", mc)
	}
	// The last fetched range was [8, 9]; id 9 is still available without a refill.
	id, err := a.Next(context.Background())
	if err != nil || id != 9 {
		t.Errorf("final Next() = %d, %v; want 9, nil", id, err)
	}
	if calls := fs.callCount(); calls != wantCalls {
		t.Errorf("source calls after final Next = %d, want %d (no refill needed)", calls, wantCalls)
	}
}
