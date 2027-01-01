package analytics

import (
	"context"
	"errors"
	"fmt"

	"shortener/internal/hashing"
)

// ShardWriter inserts a batch of click events into one Postgres shard.
type ShardWriter interface {
	InsertClicks(ctx context.Context, events []Event) error
}

// Sink routes each click event to the shard that owns its code using the
// consistent hash ring, then groups the events into one batch per shard. It
// implements Writer.
type Sink struct {
	ring    *hashing.Ring
	writers map[string]ShardWriter
	// order fixes the shard iteration order (the ring's shard order) so tests
	// and logs are deterministic.
	order []string
}

// NewSink validates that every shard in the ring has a writer.
func NewSink(ring *hashing.Ring, writers map[string]ShardWriter) (*Sink, error) {
	if ring == nil {
		return nil, errors.New("analytics: nil hash ring")
	}
	shards := ring.Shards()
	if len(shards) == 0 {
		return nil, errors.New("analytics: hash ring has no shards")
	}
	copied := make(map[string]ShardWriter, len(shards))
	for _, shard := range shards {
		w, ok := writers[shard]
		if !ok || w == nil {
			return nil, fmt.Errorf("analytics: no click writer for shard %q", shard)
		}
		copied[shard] = w
	}
	return &Sink{ring: ring, writers: copied, order: shards}, nil
}

// WriteClicks groups events by owning shard (preserving arrival order within
// each shard) and writes each non-empty group. A failure on one shard does not
// stop the others; all errors are joined and returned.
func (s *Sink) WriteClicks(ctx context.Context, events []Event) error {
	if len(events) == 0 {
		return nil
	}
	grouped := make(map[string][]Event, len(s.order))
	for _, ev := range events {
		shard := s.ring.ShardFor(ev.Code)
		grouped[shard] = append(grouped[shard], ev)
	}
	var errs []error
	for _, shard := range s.order {
		group := grouped[shard]
		if len(group) == 0 {
			continue
		}
		if err := s.writers[shard].InsertClicks(ctx, group); err != nil {
			errs = append(errs, fmt.Errorf("shard %s: %w", shard, err))
		}
	}
	return errors.Join(errs...)
}
