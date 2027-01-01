package base62

import (
	"errors"
	"fmt"
	"math"
	"math/rand"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

const (
	// 16 bytes: exactly the minimum accepted key length.
	testKeyA = "0123456789abcdef"
	testKeyB = "fedcba9876543210"
)

func newTestGenerator(t *testing.T, key string) *Generator {
	t.Helper()
	g, err := NewGenerator([]byte(key))
	if err != nil {
		t.Fatalf("NewGenerator(%q) error: %v", key, err)
	}
	return g
}

func mustEncode(t *testing.T, g *Generator, id uint64) string {
	t.Helper()
	code, err := g.Encode(id)
	if err != nil {
		t.Fatalf("Encode(%d) error: %v", id, err)
	}
	return code
}

func isBase62Char(c byte) bool {
	return decodeTable[c] >= 0
}

func diffPositions(a, b string) int {
	n := 0
	for i := 0; i < len(a) && i < len(b); i++ {
		if a[i] != b[i] {
			n++
		}
	}
	return n
}

// TestGeneratorKnownAnswer pins the exact key schedule, round function, and
// cycle-walking behavior so codes are reproducible across implementations.
func TestGeneratorKnownAnswer(t *testing.T) {
	g := newTestGenerator(t, testKeyA)
	want := []struct {
		id   uint64
		code string
	}{
		{0, "3rj4Jte"},
		{1, "8l8Cd99"},
		{2, "sLyifSC"},
		{3, "FeUeOd5"},
		{42, "r90ofit"},
		{100, "0SyUVHp"},
		{101, "JPe5JEt"},
		{102, "s998Bud"},
		{Space - 1, "eo9BoO3"},
	}
	for _, tc := range want {
		if got := mustEncode(t, g, tc.id); got != tc.code {
			t.Errorf("Encode(%d) = %q, want %q (key %q)", tc.id, got, tc.code, testKeyA)
		}
		id, err := g.Decode(tc.code)
		if err != nil {
			t.Errorf("Decode(%q) error: %v", tc.code, err)
			continue
		}
		if id != tc.id {
			t.Errorf("Decode(%q) = %d, want %d", tc.code, id, tc.id)
		}
	}

	gB := newTestGenerator(t, testKeyB)
	if got := mustEncode(t, gB, 42); got != "gKpTXWI" {
		t.Errorf("Encode(42) with key B = %q, want %q", got, "gKpTXWI")
	}
}

func TestGeneratorBijection(t *testing.T) {
	g := newTestGenerator(t, testKeyA)
	const n = 50001 // ids 0..50000 inclusive
	seen := make(map[string]uint64, n)
	for id := uint64(0); id < n; id++ {
		code, err := g.Encode(id)
		if err != nil {
			t.Fatalf("Encode(%d) error: %v", id, err)
		}
		if len(code) != Length {
			t.Fatalf("Encode(%d) = %q, length %d, want %d", id, code, len(code), Length)
		}
		for i := 0; i < len(code); i++ {
			if !isBase62Char(code[i]) {
				t.Fatalf("Encode(%d) = %q contains non-Base62 character %q", id, code, code[i])
			}
		}
		if prev, dup := seen[code]; dup {
			t.Fatalf("ids %d and %d both encode to %q", prev, id, code)
		}
		seen[code] = id

		back, err := g.Decode(code)
		if err != nil {
			t.Fatalf("Decode(%q) error: %v", code, err)
		}
		if back != id {
			t.Fatalf("Decode(Encode(%d)) = %d (code %q)", id, back, code)
		}
	}
	if len(seen) != n {
		t.Fatalf("got %d distinct codes for %d ids", len(seen), n)
	}
}

func TestGeneratorRandomLargeIDs(t *testing.T) {
	g := newTestGenerator(t, testKeyB)
	rng := rand.New(rand.NewSource(12345))
	ids := []uint64{0, 1, Space / 2, Space - 2, Space - 1}
	for i := 0; i < 10000; i++ {
		ids = append(ids, uint64(rng.Int63n(int64(Space))))
	}
	seen := make(map[string]struct{}, len(ids))
	for _, id := range ids {
		code := mustEncode(t, g, id)
		if _, dup := seen[code]; dup {
			t.Fatalf("duplicate code %q for id %d", code, id)
		}
		seen[code] = struct{}{}
		back, err := g.Decode(code)
		if err != nil {
			t.Fatalf("Decode(%q) error: %v", code, err)
		}
		if back != id {
			t.Fatalf("Decode(Encode(%d)) = %d (code %q)", id, back, code)
		}
	}
}

// TestGeneratorInverseOnArbitraryCodes checks that Decode followed by Encode
// is the identity on every 7-character code, i.e. Encode is onto the whole
// code space and Decode is defined everywhere.
func TestGeneratorInverseOnArbitraryCodes(t *testing.T) {
	g := newTestGenerator(t, testKeyA)
	rng := rand.New(rand.NewSource(999))
	var buf [Length]byte
	for i := 0; i < 5000; i++ {
		for j := range buf {
			buf[j] = Alphabet[rng.Intn(len(Alphabet))]
		}
		code := string(buf[:])
		id, err := g.Decode(code)
		if err != nil {
			t.Fatalf("Decode(%q) error: %v", code, err)
		}
		if id >= Space {
			t.Fatalf("Decode(%q) = %d, want < Space", code, id)
		}
		if back := mustEncode(t, g, id); back != code {
			t.Fatalf("Encode(Decode(%q)) = %q", code, back)
		}
	}
}

func TestGeneratorNonSequential(t *testing.T) {
	g := newTestGenerator(t, testKeyA)
	c0 := mustEncode(t, g, 0)
	c1 := mustEncode(t, g, 1)
	c2 := mustEncode(t, g, 2)
	c100 := mustEncode(t, g, 100)
	c101 := mustEncode(t, g, 101)

	pairs := []struct {
		name string
		a, b string
	}{
		{"id 0 vs 1", c0, c1},
		{"id 0 vs 2", c0, c2},
		{"id 1 vs 2", c1, c2},
		{"id 100 vs 101", c100, c101},
	}
	const minDiff = 4 // of 7 positions
	for _, p := range pairs {
		if d := diffPositions(p.a, p.b); d < minDiff {
			t.Errorf("%s: %q vs %q differ in %d positions, want at least %d", p.name, p.a, p.b, d, minDiff)
		}
	}

	// The raw Base62 values behind consecutive IDs must not be adjacent;
	// they should be scattered across the code space.
	raw := func(code string) uint64 {
		v, err := Decode(code)
		if err != nil {
			t.Fatalf("Decode(%q) error: %v", code, err)
		}
		return v
	}
	const minGap uint64 = 1_000_000
	for _, p := range []struct {
		lo, hi uint64
	}{{raw(c0), raw(c1)}, {raw(c1), raw(c2)}, {raw(c100), raw(c101)}} {
		var gap uint64
		if p.hi >= p.lo {
			gap = p.hi - p.lo
		} else {
			gap = p.lo - p.hi
		}
		if gap < minGap {
			t.Errorf("consecutive encoded values are too close: %d and %d (gap %d)", p.lo, p.hi, gap)
		}
	}

	// Over many consecutive pairs every code should differ in many positions,
	// and no pair should land on adjacent raw Base62 values.
	const pairsToCheck = 1000
	minObserved := Length
	totalDiff := 0
	prevID := uint64(0)
	prevCode := mustEncode(t, g, prevID)
	prevRaw := raw(prevCode)
	for id := uint64(1); id <= pairsToCheck; id++ {
		code := mustEncode(t, g, id)
		d := diffPositions(prevCode, code)
		if d < minObserved {
			minObserved = d
		}
		totalDiff += d
		if d < minDiff {
			t.Errorf("ids %d and %d: %q vs %q differ in only %d positions", prevID, id, prevCode, code, d)
		}
		v := raw(code)
		delta := v - prevRaw
		if delta == 1 || delta == math.MaxUint64 {
			t.Errorf("ids %d and %d encode to adjacent raw values %d and %d", prevID, id, prevRaw, v)
		}
		prevID, prevCode, prevRaw = id, code, v
	}
	t.Logf("non-sequentiality: min differing positions over %d consecutive pairs = %d, mean = %.2f of %d",
		pairsToCheck, minObserved, float64(totalDiff)/pairsToCheck, Length)
}

func TestGeneratorDifferentKeys(t *testing.T) {
	gA := newTestGenerator(t, testKeyA)
	gB := newTestGenerator(t, testKeyB)
	gC := newTestGenerator(t, testKeyA[:len(testKeyA)-1]+"e") // last byte differs

	if a, b := mustEncode(t, gA, 42), mustEncode(t, gB, 42); a == b {
		t.Errorf("Encode(42) with key A and B both = %q, want different codes", a)
	}
	for id := uint64(0); id < 100; id++ {
		a := mustEncode(t, gA, id)
		b := mustEncode(t, gB, id)
		c := mustEncode(t, gC, id)
		if a == b {
			t.Errorf("keys A and B produce the same code %q for id %d", a, id)
		}
		if a == c {
			t.Errorf("keys A and C produce the same code %q for id %d", a, id)
		}
		if b == c {
			t.Errorf("keys B and C produce the same code %q for id %d", b, id)
		}
		// Each key is still a bijection.
		if back, err := gB.Decode(b); err != nil || back != id {
			t.Errorf("key B Decode(Encode(%d)) = %d, %v", id, back, err)
		}
	}
}

func TestNewGeneratorKeyValidation(t *testing.T) {
	shortKeys := [][]byte{nil, {}, []byte("k"), []byte("0123456789abcde")} // last is 15 bytes
	for _, key := range shortKeys {
		g, err := NewGenerator(key)
		if err == nil {
			t.Errorf("NewGenerator(%q) = %v, want error", key, g)
			continue
		}
		if !errors.Is(err, ErrShortKey) {
			t.Errorf("NewGenerator(%q) error = %v, want ErrShortKey", key, err)
		}
		if g != nil {
			t.Errorf("NewGenerator(%q) returned non-nil generator with error", key)
		}
	}
	if _, err := NewGenerator([]byte("0123456789abcdef")); err != nil {
		t.Errorf("NewGenerator with 16-byte key error: %v", err)
	}
	if _, err := NewGenerator([]byte(strings.Repeat("k", 200))); err != nil {
		t.Errorf("NewGenerator with long key error: %v", err)
	}
}

func TestNewGeneratorCopiesKey(t *testing.T) {
	orig := []byte(testKeyA)
	key := append([]byte(nil), orig...)
	g, err := NewGenerator(key)
	if err != nil {
		t.Fatalf("NewGenerator error: %v", err)
	}
	// Overwrite the caller's key and make sure the generator is unaffected.
	for i := range key {
		key[i] = 'X'
	}
	ref := newTestGenerator(t, string(orig))
	if got, want := mustEncode(t, g, 42), mustEncode(t, ref, 42); got != want {
		t.Errorf("after mutating caller key, Encode(42) = %q, want %q", got, want)
	}
	other := newTestGenerator(t, strings.Repeat("X", len(orig)))
	if got, bad := mustEncode(t, g, 42), mustEncode(t, other, 42); got == bad {
		t.Errorf("generator followed mutated key: both produced %q", got)
	}
}

func TestGeneratorInvalidInput(t *testing.T) {
	g := newTestGenerator(t, testKeyA)

	for _, id := range []uint64{Space, Space + 1, 2 * Space, math.MaxUint64} {
		code, err := g.Encode(id)
		if err == nil {
			t.Errorf("Encode(%d) = %q, want error", id, code)
		} else if !errors.Is(err, ErrOutOfRange) {
			t.Errorf("Encode(%d) error = %v, want ErrOutOfRange", id, err)
		}
		if code != "" {
			t.Errorf("Encode(%d) returned %q alongside error", id, code)
		}
	}

	badCodes := []string{"", "000000", "00000000", "000000!", "zzzzz z", "00000é"}
	for _, code := range badCodes {
		id, err := g.Decode(code)
		if err == nil {
			t.Errorf("Decode(%q) = %d, want error", code, id)
		} else if !errors.Is(err, ErrInvalidCode) {
			t.Errorf("Decode(%q) error = %v, want ErrInvalidCode", code, err)
		}
	}
}

func TestGeneratorConcurrent(t *testing.T) {
	g := newTestGenerator(t, testKeyA)
	const (
		workers   = 50
		perWorker = 200
	)
	type job struct {
		id   uint64
		code string
	}
	expected := make([][]job, workers)
	for w := 0; w < workers; w++ {
		expected[w] = make([]job, perWorker)
		for i := 0; i < perWorker; i++ {
			id := uint64(w*perWorker + i)
			expected[w][i] = job{id: id, code: mustEncode(t, g, id)}
		}
	}

	var failures atomic.Int64
	var mu sync.Mutex
	var firstFailure string
	record := func(format string, args ...any) {
		failures.Add(1)
		mu.Lock()
		if firstFailure == "" {
			firstFailure = fmt.Sprintf(format, args...)
		}
		mu.Unlock()
	}

	var wg sync.WaitGroup
	wg.Add(workers)
	for w := 0; w < workers; w++ {
		go func(w int) {
			defer wg.Done()
			for _, j := range expected[w] {
				code, err := g.Encode(j.id)
				if err != nil {
					record("Encode(%d) error: %v", j.id, err)
					continue
				}
				if code != j.code {
					record("Encode(%d) = %q, want %q", j.id, code, j.code)
				}
				id, err := g.Decode(code)
				if err != nil {
					record("Decode(%q) error: %v", code, err)
					continue
				}
				if id != j.id {
					record("Decode(Encode(%d)) = %d", j.id, id)
				}
			}
		}(w)
	}
	wg.Wait()
	if n := failures.Load(); n > 0 {
		t.Fatalf("%d concurrent failures; first: %s", n, firstFailure)
	}
}

// TestFeistelForwardInverse is a white-box check that the 4-round Feistel
// network is a bijection on the full 42-bit domain, which is what makes cycle
// walking a bijection on [0, Space).
func TestFeistelForwardInverse(t *testing.T) {
	g := newTestGenerator(t, testKeyA)
	const domainMask uint64 = 1<<42 - 1
	values := []uint64{0, 1, 1<<21 - 1, 1 << 21, Space - 1, Space, Space + 1, domainMask - 1, domainMask}
	rng := rand.New(rand.NewSource(7))
	for i := 0; i < 5000; i++ {
		values = append(values, rng.Uint64()&domainMask)
	}
	for _, x := range values {
		y := g.forward(x)
		if y > domainMask {
			t.Fatalf("forward(%d) = %d exceeds 42 bits", x, y)
		}
		if got := g.inverse(y); got != x {
			t.Fatalf("inverse(forward(%d)) = %d (forward = %d)", x, got, y)
		}
		if got := g.forward(g.inverse(x)); got != x {
			t.Fatalf("forward(inverse(%d)) = %d", x, got)
		}
	}
	if got := g.roundFunc(0, 1); got > halfMask {
		t.Fatalf("roundFunc(0, 1) = %d exceeds 21 bits", got)
	}
}

func TestGeneratorEncodePerformance(t *testing.T) {
	g := newTestGenerator(t, testKeyA)
	const n = 100000
	start := time.Now()
	for id := uint64(0); id < n; id++ {
		if _, err := g.Encode(id); err != nil {
			t.Fatalf("Encode(%d) error: %v", id, err)
		}
	}
	elapsed := time.Since(start)
	t.Logf("encoded %d ids in %v (%v per id)", n, elapsed, elapsed/n)
	if elapsed > 10*time.Second {
		t.Fatalf("encoding %d ids took %v, want under 10s", n, elapsed)
	}
}
