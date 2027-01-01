package base62

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sync"
)

// Sentinel errors returned by the allocator.
var (
	// ErrNilSource is returned by NewAllocator when no RangeSource is given.
	ErrNilSource = errors.New("base62: range source must not be nil")
	// ErrInvalidRangeSize is returned by NewAllocator when rangeSize < 1.
	ErrInvalidRangeSize = errors.New("base62: range size must be at least 1")
	// ErrNegativeStart is returned by Allocator.Next when the RangeSource
	// yields a negative range start.
	ErrNegativeStart = errors.New("base62: range source returned negative start")
	// ErrRangeOverflow is returned by Allocator.Next when the reserved range
	// [start, start+rangeSize] would overflow int64.
	ErrRangeOverflow = errors.New("base62: range start + range size overflows int64")
)

// RangeSource fetches the next disjoint block of IDs from durable storage. In
// production this is a row update on the shard-0 Postgres instance.
type RangeSource interface {
	// NextRange atomically reserves size consecutive ids and returns the first
	// id of the reserved range. Implementations must never hand out overlapping
	// ranges for concurrent or sequential calls.
	NextRange(ctx context.Context, size int64) (start int64, err error)
}

// Allocator hands out unique, monotonically increasing IDs by reserving blocks
// of rangeSize consecutive IDs from a RangeSource and serving them locally
// until the block is exhausted. It is safe for concurrent use.
type Allocator struct {
	source    RangeSource
	rangeSize int64

	// mu guards next and remaining. It is held across RangeSource.NextRange
	// calls so the source is never called concurrently and callers arriving
	// during a slow refill block and then share the fetched range.
	mu        sync.Mutex
	next      int64
	remaining int64
}

// NewAllocator returns an Allocator that reserves blocks of rangeSize IDs from
// source. It returns an error wrapping ErrNilSource if source is nil and one
// wrapping ErrInvalidRangeSize if rangeSize < 1. No range is reserved until
// the first call to Next.
func NewAllocator(source RangeSource, rangeSize int64) (*Allocator, error) {
	if source == nil {
		return nil, ErrNilSource
	}
	if rangeSize < 1 {
		return nil, fmt.Errorf("%w: got %d", ErrInvalidRangeSize, rangeSize)
	}
	return &Allocator{source: source, rangeSize: rangeSize}, nil
}

// Next returns the next unique ID. It reserves a fresh range from the source
// only when the local range is exhausted; the first call always reserves.
//
// Concurrent callers never receive the same ID, and the source is never called
// concurrently. ctx is passed to the source only when a reservation is needed.
// If the source fails or returns an invalid range, Next returns a non-zero
// error, does not advance its state, and a later call may retry the
// reservation.
func (a *Allocator) Next(ctx context.Context) (int64, error) {
	a.mu.Lock()
	defer a.mu.Unlock()

	if a.remaining == 0 {
		start, err := a.source.NextRange(ctx, a.rangeSize)
		if err != nil {
			return 0, fmt.Errorf("base62: reserve range: %w", err)
		}
		if start < 0 {
			return 0, fmt.Errorf("%w: %d", ErrNegativeStart, start)
		}
		if start > math.MaxInt64-a.rangeSize {
			return 0, fmt.Errorf("%w: start=%d size=%d", ErrRangeOverflow, start, a.rangeSize)
		}
		a.next = start
		a.remaining = a.rangeSize
	}

	id := a.next
	a.next++
	a.remaining--
	return id, nil
}
