package base62

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
)

// MinKeySize is the minimum key length in bytes accepted by NewGenerator.
const MinKeySize = 16

const (
	// feistelRounds is the number of balanced Feistel rounds.
	feistelRounds = 4
	// halfBits is the width of each Feistel half; the full domain is 42 bits.
	halfBits = 21
	// halfMask selects the low halfBits bits.
	halfMask = uint32(1<<halfBits - 1)
	// maxCycleWalk bounds the cycle-walking loop. The 42-bit Feistel domain is
	// about 1.25x Space, so the expected number of iterations is ~1.25; hitting
	// this cap would indicate a pathological key or implementation bug.
	maxCycleWalk = 1000
)

// Generator turns sequential IDs into non-enumerable 7-character Base62
// codes, and back. It applies a keyed 4-round balanced Feistel network over
// 42 bits (two 21-bit halves) followed by cycle walking into [0, Space):
//
//	Encode(id):   x = Feistel(id); while x >= Space { x = Feistel(x) }
//	Decode(code): x = FeistelInverse(rawBase62Decode(code)); while x >= Space { x = FeistelInverse(x) }
//
// Because the Feistel network is a bijection on [0, 2^42) and cycle walking
// maps each cycle's elements of [0, Space) onto the next such element around
// the cycle, Encode is a bijection on [0, Space) and Decode is its exact
// inverse.
//
// Reproducibility details (version 1 of the format):
//   - Round keys, for round r in 1..4:
//     roundKey[r] = SHA-256(key || "round" || byte(r))
//     where byte(r) is a single raw byte.
//   - Round function, for a 21-bit half and round r in 1..4:
//     F(half, r) = uint32_be(SHA-256(roundKey[r] || uint32_be(half))[0:4]) & (2^21 - 1)
//   - Feistel (L = x>>21, R = x & (2^21-1)):
//     for r = 1..4: L, R = R, L ^ F(R, r)
//     result = L<<21 | R
//
// Generator is immutable after construction and safe for concurrent use.
type Generator struct {
	roundKeys [feistelRounds][sha256.Size]byte
}

// NewGenerator derives a Generator from key, which must be at least
// MinKeySize bytes. The key is copied and not retained; the caller may reuse or
// zero its slice afterwards.
func NewGenerator(key []byte) (*Generator, error) {
	if len(key) < MinKeySize {
		return nil, fmt.Errorf("%w: got %d bytes, need at least %d", ErrShortKey, len(key), MinKeySize)
	}
	keyCopy := make([]byte, len(key))
	copy(keyCopy, key)
	defer clear(keyCopy)

	g := &Generator{}
	for r := 1; r <= feistelRounds; r++ {
		h := sha256.New()
		h.Write(keyCopy)
		h.Write([]byte("round"))
		h.Write([]byte{byte(r)})
		copy(g.roundKeys[r-1][:], h.Sum(nil))
	}
	return g, nil
}

// Encode maps a sequential ID in [0, Space) to its 7-character Base62 code.
// Distinct IDs produce distinct codes. It returns an error wrapping
// ErrOutOfRange if id >= Space.
func (g *Generator) Encode(id uint64) (string, error) {
	if id >= Space {
		return "", fmt.Errorf("%w: id %d >= %d", ErrOutOfRange, id, Space)
	}
	x, err := g.cycleWalkForward(id)
	if err != nil {
		return "", err
	}
	return Encode(x)
}

// Decode is the exact inverse of Encode: it returns the sequential ID in
// [0, Space) whose Encode result is code. It returns an error wrapping
// ErrInvalidCode if code is malformed, or ErrCycleWalkLimit if the inverse
// cycle walk exceeds its iteration cap.
func (g *Generator) Decode(code string) (uint64, error) {
	v, err := Decode(code)
	if err != nil {
		return 0, err
	}
	return g.cycleWalkInverse(v)
}

// cycleWalkForward applies forward repeatedly, starting with the first
// application, until the value falls below Space. One full Feistel application
// is always made, which is what makes the result non-sequential.
func (g *Generator) cycleWalkForward(x uint64) (uint64, error) {
	// Note: x is in [0, Space) on entry and every intermediate value is < 2^42.
	for steps := 0; ; steps++ {
		if steps >= maxCycleWalk {
			return 0, fmt.Errorf("%w after %d steps", ErrCycleWalkLimit, maxCycleWalk)
		}
		x = g.forward(x)
		if x < Space {
			return x, nil
		}
	}
}

// cycleWalkInverse applies inverse repeatedly, starting with the first
// application, until the value falls below Space. It undoes
// cycleWalkForward step for step.
func (g *Generator) cycleWalkInverse(x uint64) (uint64, error) {
	for steps := 0; ; steps++ {
		if steps >= maxCycleWalk {
			return 0, fmt.Errorf("%w after %d steps", ErrCycleWalkLimit, maxCycleWalk)
		}
		x = g.inverse(x)
		if x < Space {
			return x, nil
		}
	}
}

// forward runs the 4-round Feistel network on the 42-bit value x.
func (g *Generator) forward(x uint64) uint64 {
	l := uint32(x>>halfBits) & halfMask
	r := uint32(x) & halfMask
	for rnd := 1; rnd <= feistelRounds; rnd++ {
		l, r = r, l^g.roundFunc(r, rnd)
	}
	return uint64(l)<<halfBits | uint64(r)
}

// inverse reverses forward: it applies the round functions in reverse order.
// It is only meaningful for 42-bit inputs, which the callers guarantee.
func (g *Generator) inverse(x uint64) uint64 {
	l := uint32(x>>halfBits) & halfMask
	r := uint32(x) & halfMask
	for rnd := feistelRounds; rnd >= 1; rnd-- {
		l, r = r^g.roundFunc(l, rnd), l
	}
	return uint64(l)<<halfBits | uint64(r)
}

// roundFunc evaluates F(half, r) as documented on Generator. rnd is in 1..4
// and half must fit in 21 bits.
func (g *Generator) roundFunc(half uint32, rnd int) uint32 {
	var buf [sha256.Size + 4]byte
	copy(buf[:sha256.Size], g.roundKeys[rnd-1][:])
	binary.BigEndian.PutUint32(buf[sha256.Size:], half)
	sum := sha256.Sum256(buf[:])
	return binary.BigEndian.Uint32(sum[:4]) & halfMask
}
