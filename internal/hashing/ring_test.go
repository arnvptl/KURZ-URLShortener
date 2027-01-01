package hashing

import (
	"errors"
	"fmt"
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
)

func mustRing(t *testing.T, shards []string, vnodes int) *Ring {
	t.Helper()
	r, err := NewRing(shards, vnodes)
	if err != nil {
		t.Fatalf("NewRing(%v, %d) error: %v", shards, vnodes, err)
	}
	return r
}

func TestNewRingErrors(t *testing.T) {
	tests := []struct {
		name   string
		shards []string
		vnodes int
		want   error
	}{
		{"nil shards", nil, 150, ErrNoShards},
		{"empty shards", []string{}, 150, ErrNoShards},
		{"empty shard ID", []string{""}, 150, ErrEmptyShardID},
		{"empty shard ID among others", []string{"a", "b", ""}, 150, ErrEmptyShardID},
		{"duplicate shard ID", []string{"a", "a"}, 150, ErrDuplicateShardID},
		{"duplicate shard ID non-adjacent", []string{"a", "b", "a"}, 150, ErrDuplicateShardID},
		{"zero vnodes", []string{"a", "b"}, 0, ErrInvalidVnodes},
		{"negative vnodes", []string{"a", "b"}, -1, ErrInvalidVnodes},
		{"min int vnodes", []string{"a"}, math.MinInt, ErrInvalidVnodes},
		{"single shard with zero vnodes", []string{"a"}, 0, ErrInvalidVnodes},
		{"vnode count overflows int", []string{"a", "b"}, maxInt, ErrInvalidVnodes},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			r, err := NewRing(tc.shards, tc.vnodes)
			if err == nil {
				t.Fatalf("NewRing(%v, %d) = %v, want error", tc.shards, tc.vnodes, r)
			}
			if !errors.Is(err, tc.want) {
				t.Errorf("error = %v, want %v", err, tc.want)
			}
			if r != nil {
				t.Errorf("NewRing returned non-nil ring on error")
			}
		})
	}
}

func TestNewRingValidBoundaries(t *testing.T) {
	r := mustRing(t, []string{"only"}, 1)
	if got := r.VirtualNodes(); got != 1 {
		t.Errorf("VirtualNodes() = %d, want 1", got)
	}
	for _, key := range []string{"", "anything", "日本語"} {
		if got := r.ShardFor(key); got != "only" {
			t.Errorf("ShardFor(%q) = %q, want %q", key, got, "only")
		}
	}
}

// TestRingShape checks 150 virtual nodes per shard (450 points for 3 shards),
// shard ordering, sorted ring points, and defensive copying.
func TestRingShape(t *testing.T) {
	shards := []string{"shard-0", "shard-1", "shard-2"}
	const vnodes = 150
	r := mustRing(t, shards, vnodes)

	if got := r.VirtualNodes(); got != 450 {
		t.Fatalf("VirtualNodes() = %d, want 450", got)
	}
	if got := len(r.points); got != 450 {
		t.Fatalf("len(points) = %d, want 450", got)
	}

	// Shards() returns a copy in the order given to NewRing.
	gotShards := r.Shards()
	if len(gotShards) != len(shards) {
		t.Fatalf("Shards() = %v, want %v", gotShards, shards)
	}
	for i := range shards {
		if gotShards[i] != shards[i] {
			t.Fatalf("Shards()[%d] = %q, want %q", i, gotShards[i], shards[i])
		}
	}
	gotShards[0] = "mutated"
	if again := r.Shards(); again[0] != "shard-0" {
		t.Errorf("mutating Shards() result changed the ring: %v", again)
	}

	// Mutating the caller's input slice does not affect the ring.
	pristine := mustRing(t, shards, vnodes)
	shards[1] = "mutated"
	if again := r.Shards(); again[1] != "shard-1" {
		t.Errorf("mutating input slice changed ring shards: %v", again)
	}
	if a, b := r.ShardFor("url-000042"), pristine.ShardFor("url-000042"); a != b {
		t.Errorf("ring changed after mutating input slice: %q vs %q", a, b)
	}

	// Exactly vnodes points per shard, and points are sorted by hash.
	perShard := make(map[string]int)
	sorted := true
	for i, p := range r.points {
		perShard[p.shard]++
		if i > 0 {
			prev := r.points[i-1]
			if prev.hash > p.hash {
				sorted = false
			}
			if prev.hash == p.hash && (prev.shard > p.shard || (prev.shard == p.shard && prev.seq > p.seq)) {
				sorted = false
			}
		}
	}
	for _, s := range []string{"shard-0", "shard-1", "shard-2", "mutated"} {
		want := vnodes
		if s == "mutated" {
			want = 0
		}
		if perShard[s] != want {
			t.Errorf("shard %q has %d ring points, want %d", s, perShard[s], want)
		}
	}
	if !sorted {
		t.Errorf("ring points are not sorted")
	}
}

func TestKnownAnswerPoints(t *testing.T) {
	// SHA-256 values computed independently:
	//   SHA-256("a#0") = a090a256...  -> 0xa090a256
	//   SHA-256("b#0") = 0ab14df9...  -> 0x0ab14df9
	//   SHA-256("c#0") = 1362ad7e...  -> 0x1362ad7e
	if got := hashString("a#0"); got != 0xa090a256 {
		t.Errorf("hashString(%q) = %#08x, want 0xa090a256", "a#0", got)
	}
	if got := hashString("b#0"); got != 0x0ab14df9 {
		t.Errorf("hashString(%q) = %#08x, want 0x0ab14df9", "b#0", got)
	}
	if got := hashString("c#0"); got != 0x1362ad7e {
		t.Errorf("hashString(%q) = %#08x, want 0x1362ad7e", "c#0", got)
	}

	r := mustRing(t, []string{"a", "b", "c"}, 1)
	type pt struct {
		hash  uint32
		shard string
	}
	want := []pt{
		{0x0ab14df9, "b"},
		{0x1362ad7e, "c"},
		{0xa090a256, "a"},
	}
	if len(r.points) != len(want) {
		t.Fatalf("len(points) = %d, want %d", len(r.points), len(want))
	}
	for i, w := range want {
		if r.points[i].hash != w.hash || r.points[i].shard != w.shard {
			t.Errorf("point[%d] = {hash: %#08x, shard: %q}, want {hash: %#08x, shard: %q}",
				i, r.points[i].hash, r.points[i].shard, w.hash, w.shard)
		}
	}
}

func TestKnownAnswerShardFor(t *testing.T) {
	// Ring points (see TestKnownAnswerPoints):
	//   0x0ab14df9 -> b, 0x1362ad7e -> c, 0xa090a256 -> a
	// Key hashes, computed independently as the first 4 bytes of SHA-256(key):
	//   ""            0xe3b0c442 (> all -> wrap to b)
	//   "alpha"       0x8ed3f6ad (between c and a -> a)
	//   "bravo"       0xf144a690 (> all -> wrap to b)
	//   "charlie"     0xb9dd960c (> all -> wrap to b)
	//   "url-000000"  0x641cf157 (between c and a -> a)
	//   "short-code"  0x7bf09758 (between c and a -> a)
	//   "日本語-key"   0xa640374d (> a -> wrap to b)
	r := mustRing(t, []string{"a", "b", "c"}, 1)
	vectors := []struct {
		key  string
		want string
	}{
		{"", "b"},
		{"alpha", "a"},
		{"bravo", "b"},
		{"charlie", "b"},
		{"url-000000", "a"},
		{"short-code", "a"},
		{"日本語-key", "b"},
		{"a-very-long-key-that-keeps-going-and-going-for-a-while-0123456789", "b"},
	}
	for _, v := range vectors {
		if got := r.ShardFor(v.key); got != v.want {
			t.Errorf("ShardFor(%q) = %q, want %q", v.key, got, v.want)
		}
	}
}

func TestDeterminism(t *testing.T) {
	shards := []string{"shard-0", "shard-1", "shard-2"}
	r1 := mustRing(t, shards, 150)
	r2 := mustRing(t, shards, 150)
	// Same shard set in a different order must still assign keys identically:
	// ring points are tie-broken by shard ID, not input position.
	r3 := mustRing(t, []string{"shard-2", "shard-0", "shard-1"}, 150)

	keys := make([]string, 0, 5000)
	for i := 0; i < 5000; i++ {
		keys = append(keys, fmt.Sprintf("url-%06d", i))
	}
	keys = append(keys, "", "日本語", strings.Repeat("long", 1000))

	for _, key := range keys {
		a := r1.ShardFor(key)
		if b := r1.ShardFor(key); a != b {
			t.Fatalf("ShardFor(%q) changed between calls: %q then %q", key, a, b)
		}
		if b := r2.ShardFor(key); a != b {
			t.Fatalf("ShardFor(%q) differs between identical rings: %q vs %q", key, a, b)
		}
		if b := r3.ShardFor(key); a != b {
			t.Fatalf("ShardFor(%q) depends on shard input order: %q vs %q", key, a, b)
		}
	}
}

func TestUniformity(t *testing.T) {
	shards := []string{"shard-a", "shard-b", "shard-c"}
	const (
		vnodes      = 150
		keyCount    = 60000
		ideal       = 1.0 / 3.0
		maxRelError = 0.15
	)
	r := mustRing(t, shards, vnodes)
	counts := make(map[string]int, len(shards))
	for _, s := range shards {
		counts[s] = 0
	}
	for i := 0; i < keyCount; i++ {
		key := fmt.Sprintf("url-%06d", i)
		shard := r.ShardFor(key)
		if _, ok := counts[shard]; !ok {
			t.Fatalf("ShardFor(%q) = unknown shard %q", key, shard)
		}
		counts[shard]++
	}

	total := 0
	for _, s := range shards {
		count := counts[s]
		total += count
		share := float64(count) / float64(keyCount)
		relErr := math.Abs(share-ideal) / ideal
		t.Logf("uniformity: %s -> %d/%d keys (%.4f%%; ideal %.4f%%; relative deviation %.4f%%)",
			s, count, keyCount, share*100, ideal*100, relErr*100)
		if relErr > maxRelError {
			t.Errorf("shard %s has share %.4f%%, relative deviation %.4f%% exceeds %.2f%%",
				s, share*100, relErr*100, maxRelError*100)
		}
	}
	if total != keyCount {
		t.Errorf("total keys assigned = %d, want %d", total, keyCount)
	}
}

func TestConsistencyWhenAddingShard(t *testing.T) {
	shards3 := []string{"shard-a", "shard-b", "shard-c"}
	shards4 := append(append([]string(nil), shards3...), "shard-d")
	r3 := mustRing(t, shards3, 150)
	r4 := mustRing(t, shards4, 150)
	if got := r4.VirtualNodes(); got != 600 {
		t.Fatalf("4-shard ring VirtualNodes() = %d, want 600", got)
	}

	const (
		keyCount     = 60000
		maxMovedFrac = 0.40
	)
	moved := 0
	movedPerOldShard := make(map[string]int, len(shards3))
	for i := 0; i < keyCount; i++ {
		key := fmt.Sprintf("url-%06d", i)
		before := r3.ShardFor(key)
		after := r4.ShardFor(key)
		if before == after {
			continue
		}
		moved++
		movedPerOldShard[before]++
		if after != "shard-d" {
			t.Errorf("key %q moved from %s to %s; adding a shard should only move keys to the new shard", key, before, after)
		}
	}
	frac := float64(moved) / float64(keyCount)
	t.Logf("consistency: adding shard-d moved %d/%d keys (%.3f%%; expected ~25%%); per old shard: %v",
		moved, keyCount, frac*100, movedPerOldShard)
	if frac >= maxMovedFrac {
		t.Errorf("adding a 4th shard moved %.3f%% of keys, want < %.0f%%", frac*100, maxMovedFrac*100)
	}
	if frac < 0.15 {
		t.Errorf("adding a 4th shard moved only %.3f%% of keys, want roughly 25%% (between 15%% and 40%%)", frac*100)
	}
}

func TestConcurrentShardFor(t *testing.T) {
	r := mustRing(t, []string{"shard-0", "shard-1", "shard-2", "shard-4"}, 150)
	const (
		workers   = 50
		perWorker = 2000
	)
	keys := make([]string, 1000)
	expected := make([]string, len(keys))
	for i := range keys {
		keys[i] = fmt.Sprintf("url-%06d", i*37)
		expected[i] = r.ShardFor(keys[i])
	}

	var failures atomic.Int64
	var wg sync.WaitGroup
	wg.Add(workers)
	for w := 0; w < workers; w++ {
		go func(w int) {
			defer wg.Done()
			for i := 0; i < perWorker; i++ {
				idx := (i*7 + w) % len(keys)
				if got := r.ShardFor(keys[idx]); got != expected[idx] {
					failures.Add(1)
				}
				// Concurrent readers of ring metadata must also be safe.
				if n := r.VirtualNodes(); n != 600 {
					failures.Add(1)
				}
				if sh := r.Shards(); len(sh) != 4 {
					failures.Add(1)
				}
			}
		}(w)
	}
	wg.Wait()
	if n := failures.Load(); n > 0 {
		t.Fatalf("concurrent ShardFor observed %d failures", n)
	}
}

func TestEdgeCaseKeys(t *testing.T) {
	shards := []string{"shard-0", "shard-1", "shard-2"}
	r := mustRing(t, shards, 150)
	r2 := mustRing(t, shards, 150)
	valid := map[string]bool{"shard-0": true, "shard-1": true, "shard-2": true}

	keys := []string{
		"",
		" ",
		"#",
		"#0",
		"shard-0#0",
		"日本語-🚀-キー",
		"ключ-пример",
		"emoji-😀-🎉",
		"nul\x00byte",
		"line\nbreak\ttab",
		strings.Repeat("x", 4096),
		strings.Repeat("long-key-", 100000), // 900,000 bytes
	}
	single := mustRing(t, []string{"only-shard"}, 150)
	for _, key := range keys {
		got := r.ShardFor(key)
		if !valid[got] {
			t.Errorf("ShardFor(%q) = %q, want one of %v", key, got, shards)
		}
		if again := r.ShardFor(key); again != got {
			t.Errorf("ShardFor(%q) is not deterministic: %q then %q", key, got, again)
		}
		if other := r2.ShardFor(key); other != got {
			t.Errorf("ShardFor(%q) differs across identical rings: %q vs %q", key, got, other)
		}
		if only := single.ShardFor(key); only != "only-shard" {
			t.Errorf("single-shard ring ShardFor(%q) = %q, want %q", key, only, "only-shard")
		}
	}
}

// TestHashCollisionHandling builds a ring with duplicate point hashes directly
// and verifies that all points are retained, binary search returns the first
// point with hash >= h, and lookups wrap around past the largest hash.
func TestHashCollisionHandling(t *testing.T) {
	r := &Ring{
		points: []point{
			{hash: 100, shard: "a", seq: 0},
			{hash: 100, shard: "b", seq: 1},
			{hash: 200, shard: "c", seq: 2},
		},
		shards: []string{"a", "b", "c"},
		vnodes: 1,
	}
	if got := r.VirtualNodes(); got != 3 {
		t.Errorf("VirtualNodes() = %d, want 3 (all points kept)", got)
	}
	cases := []struct {
		h    uint32
		want string
	}{
		{0, "a"},
		{99, "a"},
		{100, "a"}, // tie: first point in ring order wins
		{101, "c"},
		{199, "c"},
		{200, "c"},
		{201, "a"}, // wrap to the first point
		{math.MaxUint32, "a"},
	}
	for _, tc := range cases {
		if got := r.shardForHash(tc.h); got != tc.want {
			t.Errorf("shardForHash(%d) = %q, want %q", tc.h, got, tc.want)
		}
	}
}
