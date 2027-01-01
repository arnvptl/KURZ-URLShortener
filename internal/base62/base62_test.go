package base62

import (
	"errors"
	"math"
	"math/rand"
	"strings"
	"testing"
)

func TestConstants(t *testing.T) {
	if Length != 7 {
		t.Fatalf("Length = %d, want 7", Length)
	}
	const wantSpace uint64 = 3521614606208 // 62^7
	if Space != wantSpace {
		t.Fatalf("Space = %d, want %d", Space, wantSpace)
	}
	if Space >= 1<<42 {
		t.Fatalf("Space = %d must fit in 42 bits", Space)
	}
	if len(Alphabet) != 62 {
		t.Fatalf("len(Alphabet) = %d, want 62", len(Alphabet))
	}
	seen := make(map[byte]bool, len(Alphabet))
	for i := 0; i < len(Alphabet); i++ {
		c := Alphabet[i]
		isDigit := c >= '0' && c <= '9'
		isUpper := c >= 'A' && c <= 'Z'
		isLower := c >= 'a' && c <= 'z'
		if !isDigit && !isUpper && !isLower {
			t.Fatalf("Alphabet[%d] = %q is not alphanumeric", i, c)
		}
		if seen[c] {
			t.Fatalf("duplicate character %q in Alphabet", c)
		}
		seen[c] = true
	}
}

func TestEncodeDecodeKnownValues(t *testing.T) {
	tests := []struct {
		v    uint64
		code string
	}{
		{0, "0000000"},
		{1, "0000001"},
		{9, "0000009"},
		{10, "000000A"},
		{35, "000000Z"},
		{36, "000000a"},
		{61, "000000z"},
		{62, "0000010"},
		{62*62 - 1, "00000zz"},
		{62 * 62, "0000100"},
		{123456789, "008M0kX"},
		{Space - 1, "zzzzzzz"},
	}
	for _, tc := range tests {
		got, err := Encode(tc.v)
		if err != nil {
			t.Errorf("Encode(%d) error: %v", tc.v, err)
			continue
		}
		if got != tc.code {
			t.Errorf("Encode(%d) = %q, want %q", tc.v, got, tc.code)
		}
		if len(got) != Length {
			t.Errorf("Encode(%d) length = %d, want %d", tc.v, len(got), Length)
		}
		back, err := Decode(tc.code)
		if err != nil {
			t.Errorf("Decode(%q) error: %v", tc.code, err)
			continue
		}
		if back != tc.v {
			t.Errorf("Decode(%q) = %d, want %d", tc.code, back, tc.v)
		}
	}
}

func TestEncodeOutOfRange(t *testing.T) {
	for _, v := range []uint64{Space, Space + 1, 2 * Space, math.MaxUint64} {
		got, err := Encode(v)
		if err == nil {
			t.Errorf("Encode(%d) = %q, want error", v, got)
		} else if !errors.Is(err, ErrOutOfRange) {
			t.Errorf("Encode(%d) error = %v, want ErrOutOfRange", v, err)
		}
		if got != "" {
			t.Errorf("Encode(%d) returned non-empty string %q on error", v, got)
		}
	}
}

func TestDecodeInvalid(t *testing.T) {
	bad := []string{
		"",
		"0",
		"000000",
		"00000000",
		"000000000",
		"zzzzzzzz",
		"000000-",
		"000000!",
		"000000[",
		"000000{",
		"000000/",
		"00000 0",
		"00000\x00",
		"00000é", // 7 bytes: five '0's and a two-byte UTF-8 sequence
	}
	for _, code := range bad {
		got, err := Decode(code)
		if err == nil {
			t.Errorf("Decode(%q) = %d, want error", code, got)
		} else if !errors.Is(err, ErrInvalidCode) {
			t.Errorf("Decode(%q) error = %v, want ErrInvalidCode", code, err)
		}
	}
}

func TestDecodeEveryByte(t *testing.T) {
	valid := make(map[byte]bool, len(Alphabet))
	for i := 0; i < len(Alphabet); i++ {
		valid[Alphabet[i]] = true
	}
	for c := 0; c < 256; c++ {
		code := "000000" + string([]byte{byte(c)})
		if len(code) != Length {
			t.Fatalf("test bug: len(code) = %d for byte %d", len(code), c)
		}
		v, err := Decode(code)
		if valid[byte(c)] {
			if err != nil {
				t.Errorf("Decode(%q) error: %v", code, err)
			}
			want := uint64(decodeTable[byte(c)])
			if v != want {
				t.Errorf("Decode(%q) = %d, want %d", code, v, want)
			}
		} else if err == nil {
			t.Errorf("Decode(%q) = %d, want error for invalid byte %d", code, v, c)
		}
	}
}

func TestEncodeDecodeRoundTrip(t *testing.T) {
	values := []uint64{0, 1, 61, 62, 63, 12345, Space / 2, Space - 62, Space - 2, Space - 1}
	rng := rand.New(rand.NewSource(20270101))
	for i := 0; i < 20000; i++ {
		values = append(values, uint64(rng.Int63n(int64(Space))))
	}
	for _, v := range values {
		code, err := Encode(v)
		if err != nil {
			t.Fatalf("Encode(%d) error: %v", v, err)
		}
		if len(code) != Length {
			t.Fatalf("Encode(%d) = %q, length %d, want %d", v, code, len(code), Length)
		}
		for i := 0; i < len(code); i++ {
			if !strings.ContainsRune(Alphabet, rune(code[i])) {
				t.Fatalf("Encode(%d) = %q contains character outside Alphabet", v, code)
			}
		}
		back, err := Decode(code)
		if err != nil {
			t.Fatalf("Decode(%q) error: %v", code, err)
		}
		if back != v {
			t.Fatalf("Decode(Encode(%d)) = %d (code %q)", v, back, code)
		}
	}
}
