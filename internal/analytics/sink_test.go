package analytics

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"

	"shortener/internal/hashing"
)

type recordingShardWriter struct {
	mu     sync.Mutex
	events []Event
	calls  int
	err    error
}

func (w *recordingShardWriter) InsertClicks(ctx context.Context, events []Event) error {
	w.mu.Lock()
	w.calls++
	w.events = append(w.events, events...)
	err := w.err
	w.mu.Unlock()
	return err
}

func (w *recordingShardWriter) snapshot() (calls int, events []Event) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.calls, append([]Event(nil), w.events...)
}

func newTestRing(t *testing.T) *hashing.Ring {
	t.Helper()
	ring, err := hashing.NewRing([]string{"shard-0", "shard-1", "shard-2"}, 150)
	if err != nil {
		t.Fatalf("NewRing: %v", err)
	}
	return ring
}

func TestNewSinkValidation(t *testing.T) {
	ring := newTestRing(t)
	if _, err := NewSink(nil, map[string]ShardWriter{}); err == nil {
		t.Fatal("NewSink(nil ring) succeeded; want error")
	}
	if _, err := NewSink(ring, map[string]ShardWriter{
		"shard-0": &recordingShardWriter{},
		"shard-1": &recordingShardWriter{},
	}); err == nil {
		t.Fatal("NewSink with missing shard-2 writer succeeded; want error")
	}
	if _, err := NewSink(ring, map[string]ShardWriter{
		"shard-0": &recordingShardWriter{},
		"shard-1": &recordingShardWriter{},
		"shard-2": nil,
	}); err == nil {
		t.Fatal("NewSink with nil shard-2 writer succeeded; want error")
	}
}

func TestSinkGroupsEventsByRingShard(t *testing.T) {
	ring := newTestRing(t)
	writers := map[string]*recordingShardWriter{
		"shard-0": {}, "shard-1": {}, "shard-2": {},
	}
	asWriters := map[string]ShardWriter{}
	for id, w := range writers {
		asWriters[id] = w
	}
	sink, err := NewSink(ring, asWriters)
	if err != nil {
		t.Fatalf("NewSink: %v", err)
	}

	// Build events until every shard has several, tracking arrival order.
	var events []Event
	wantPerShard := map[string][]string{}
	for i := 0; len(wantPerShard["shard-0"]) < 5 || len(wantPerShard["shard-1"]) < 5 || len(wantPerShard["shard-2"]) < 5; i++ {
		code := fmt.Sprintf("code-%d", i)
		shard := ring.ShardFor(code)
		wantPerShard[shard] = append(wantPerShard[shard], code)
		events = append(events, Event{Code: code, IPHash: "h"})
	}
	if err := sink.WriteClicks(context.Background(), events); err != nil {
		t.Fatalf("WriteClicks: %v", err)
	}
	total := 0
	for id, w := range writers {
		calls, got := w.snapshot()
		if calls != 1 {
			t.Errorf("%s: calls = %d; want 1", id, calls)
		}
		want := wantPerShard[id]
		if len(got) != len(want) {
			t.Fatalf("%s: events = %d; want %d", id, len(got), len(want))
		}
		for i := range want {
			if got[i].Code != want[i] {
				t.Errorf("%s: event %d code = %q; want %q (arrival order not preserved)", id, i, got[i].Code, want[i])
			}
		}
		total += len(got)
	}
	if total != len(events) {
		t.Fatalf("total written = %d; want %d", total, len(events))
	}
}

func TestSinkContinuesAfterShardErrorAndJoinsErrors(t *testing.T) {
	ring := newTestRing(t)
	writers := map[string]*recordingShardWriter{
		"shard-0": {}, "shard-1": {}, "shard-2": {},
	}
	asWriters := map[string]ShardWriter{}
	for id, w := range writers {
		asWriters[id] = w
	}
	boom := errors.New("shard write failed")
	writers["shard-1"].err = boom
	sink, err := NewSink(ring, asWriters)
	if err != nil {
		t.Fatal(err)
	}

	var events []Event
	counts := map[string]int{}
	for i := 0; len(counts) < 3; i++ {
		code := fmt.Sprintf("err-code-%d", i)
		shard := ring.ShardFor(code)
		counts[shard]++
		events = append(events, Event{Code: code})
	}
	err = sink.WriteClicks(context.Background(), events)
	if err == nil {
		t.Fatal("WriteClicks returned nil; want joined error")
	}
	if !errors.Is(err, boom) {
		t.Fatalf("error %v does not wrap shard-1 error", err)
	}
	if !strings.Contains(err.Error(), "shard-1") {
		t.Fatalf("error %v does not name shard-1", err)
	}
	for id, w := range writers {
		_, got := w.snapshot()
		if len(got) != counts[id] {
			t.Errorf("%s: received %d events; want %d (other shards must still be written)", id, len(got), counts[id])
		}
	}
}

func TestSinkEmptyBatchIsNoOp(t *testing.T) {
	ring := newTestRing(t)
	writers := map[string]*recordingShardWriter{"shard-0": {}, "shard-1": {}, "shard-2": {}}
	asWriters := map[string]ShardWriter{}
	for id, w := range writers {
		asWriters[id] = w
	}
	sink, err := NewSink(ring, asWriters)
	if err != nil {
		t.Fatal(err)
	}
	if err := sink.WriteClicks(context.Background(), nil); err != nil {
		t.Fatalf("WriteClicks(nil) = %v; want nil", err)
	}
	for id, w := range writers {
		if calls, _ := w.snapshot(); calls != 0 {
			t.Errorf("%s: calls = %d for empty batch; want 0", id, calls)
		}
	}
}
