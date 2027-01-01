// Package base62 implements fixed-width, non-enumerable Base62 short codes
// and a range-backed ID allocator.
//
// Raw Base62 encoding of sequential IDs is trivially enumerable. Generator
// maps sequential IDs through a keyed 4-round balanced Feistel permutation over
// 42 bits followed by cycle walking into [0, Space), yielding a keyed bijection
// on [0, Space): distinct IDs always produce distinct 7-character codes that
// do not reveal their order.
package base62

import (
	"errors"
	"fmt"
)

const (
	// Length is the number of Base62 characters in every short code.
	Length = 7

	// Space is the number of distinct short codes, 62^7 (3,521,614,606,208).
	// It fits comfortably in a uint64 (and in 42 bits).
	Space uint64 = 62 * 62 * 62 * 62 * 62 * 62 * 62

	// Alphabet is the 62-character Base62 alphabet, ordered by digit value:
	// '0'-'9' (0-9), 'A'-'Z' (10-35), then 'a'-'z' (36-61).
	Alphabet = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz"
)

// Sentinel errors returned by this package. Errors returned from Encode,
// Decode, and Generator methods wrap one of these with context.
var (
	// ErrOutOfRange is returned when a raw value or sequential ID is >= Space.
	ErrOutOfRange = errors.New("base62: value out of range")
	// ErrInvalidCode is returned when a code has the wrong length or contains
	// a character outside Alphabet.
	ErrInvalidCode = errors.New("base62: invalid code")
	// ErrShortKey is returned by NewGenerator when the key is shorter than
	// MinKeySize bytes.
	ErrShortKey = errors.New("base62: key too short")
	// ErrCycleWalkLimit is returned when cycle walking exceeds its iteration
	// cap, which guards against a pathological (practically impossible)
	// permutation cycle.
	ErrCycleWalkLimit = errors.New("base62: cycle walk exceeded iteration limit")
)

// base is the Base62 radix as a uint64.
const base uint64 = 62

// decodeTable maps each ASCII byte to its Base62 digit value, or -1 if the
// byte is not in Alphabet.
var decodeTable = func() [256]int8 {
	var t [256]int8
	for i := range t {
		t[i] = -1
	}
	for i := 0; i < len(Alphabet); i++ {
		t[Alphabet[i]] = int8(i)
	}
	return t
}()

// Encode returns the 7-character, left zero-padded Base62 representation of v.
// It returns an error wrapping ErrOutOfRange if v >= Space.
func Encode(v uint64) (string, error) {
	if v >= Space {
		return "", fmt.Errorf("%w: %d >= %d", ErrOutOfRange, v, Space)
	}
	var buf [Length]byte
	for i := Length - 1; i >= 0; i-- {
		buf[i] = Alphabet[v%base]
		v /= base
	}
	return string(buf[:]), nil
}

// Decode parses a 7-character Base62 code produced with Alphabet and returns
// its numeric value in [0, Space). It returns an error wrapping ErrInvalidCode
// if the code is not exactly Length bytes or contains a character outside
// Alphabet.
func Decode(code string) (uint64, error) {
	if len(code) != Length {
		return 0, fmt.Errorf("%w: length %d, want %d", ErrInvalidCode, len(code), Length)
	}
	var v uint64
	for i := 0; i < len(code); i++ {
		d := decodeTable[code[i]]
		if d < 0 {
			return 0, fmt.Errorf("%w: invalid character %q at index %d", ErrInvalidCode, code[i], i)
		}
		v = v*base + uint64(d)
	}
	return v, nil
}
