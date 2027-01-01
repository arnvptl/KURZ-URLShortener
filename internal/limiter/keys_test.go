package limiter

import (
	"strings"
	"testing"
)

// redisClusterSlot implements the Redis Cluster key slot: CRC16-CCITT (XMODEM)
// of the hash tag (first "{" up to the first "}" after it) modulo 16384.
func redisClusterSlot(key string) int {
	tag := key
	if open := strings.IndexByte(key, '{'); open >= 0 {
		if close := strings.IndexByte(key[open+1:], '}'); close > 0 {
			tag = key[open+1 : open+1+close]
		}
	}
	return int(crc16CCITT([]byte(tag))) % 16384
}

func crc16CCITT(data []byte) uint16 {
	var crc uint16
	for _, b := range data {
		crc ^= uint16(b) << 8
		for i := 0; i < 8; i++ {
			if crc&0x8000 != 0 {
				crc = crc<<1 ^ 0x1021
			} else {
				crc <<= 1
			}
		}
	}
	return crc
}

func TestCRC16KnownVectors(t *testing.T) {
	// "123456789" is the standard CRC-16/XMODEM check vector.
	if got := crc16CCITT([]byte("123456789")); got != 0x31C3 {
		t.Fatalf("crc16CCITT(123456789) = %#x; want 0x31c3", got)
	}
	// Redis documents CLUSTER KEYSLOT for "foo{bar}zap" as slot 5061.
	if got := redisClusterSlot("foo{bar}zap"); got != 5061 {
		t.Fatalf("slot(foo{bar}zap) = %d; want 5061", got)
	}
}

func TestTokenBucketKeyFormat(t *testing.T) {
	key, err := tokenBucketKey("redirect", "203.0.113.7")
	if err != nil {
		t.Fatal(err)
	}
	if want := "rl:{redirect:203.0.113.7}:tb"; key != want {
		t.Fatalf("key = %q; want %q", key, want)
	}
}

func TestSlidingWindowBaseKeyFormat(t *testing.T) {
	key, err := slidingWindowBaseKey("shorten", "203.0.113.7")
	if err != nil {
		t.Fatal(err)
	}
	if want := "rl:{shorten:203.0.113.7}:sw"; key != want {
		t.Fatalf("key = %q; want %q", key, want)
	}
}

func TestSlidingWindowDerivedKeysShareSlot(t *testing.T) {
	base, err := slidingWindowBaseKey("shorten", "203.0.113.7")
	if err != nil {
		t.Fatal(err)
	}
	// These are exactly the keys sliding_window.lua builds from KEYS[1].
	cur := base + ":29595600"
	prev := base + ":29595599"
	if redisClusterSlot(cur) != redisClusterSlot(prev) {
		t.Fatalf("slots differ: cur=%d prev=%d", redisClusterSlot(cur), redisClusterSlot(prev))
	}
	// And the token bucket key for the same subject shares the tag/slot too.
	tb, err := tokenBucketKey("shorten", "203.0.113.7")
	if err != nil {
		t.Fatal(err)
	}
	if redisClusterSlot(tb) != redisClusterSlot(cur) {
		t.Fatalf("token bucket slot %d != sliding slot %d", redisClusterSlot(tb), redisClusterSlot(cur))
	}
	if _, err := slidingWindowBaseKey("shorten", "203.0.113.7"); err != nil {
		t.Fatal(err)
	}
}

func TestKeyBuilderSanitizesSubjects(t *testing.T) {
	// Braces, colons and spaces in the subject must not break the hash tag.
	key, err := slidingWindowBaseKey("redirect", "evil}:x {y")
	if err != nil {
		t.Fatal(err)
	}
	if strings.Count(key, "{") != 1 || strings.Count(key, "}") != 1 {
		t.Fatalf("key %q has malformed hash tag", key)
	}
	if !strings.HasPrefix(key, "rl:{redirect:") || !strings.HasSuffix(key, "}:sw") {
		t.Fatalf("unexpected key shape %q", key)
	}
	base := strings.TrimSuffix(key, ":sw")
	if redisClusterSlot(base+":100") != redisClusterSlot(base+":99") {
		t.Fatal("derived window keys do not share a slot for escaped subject")
	}
	// The escaped key must differ from the unescaped route/subject split.
	other, err := slidingWindowBaseKey("redirect", "evil")
	if err != nil {
		t.Fatal(err)
	}
	if other == key {
		t.Fatal("escaped subject collided with a different subject")
	}
}

func TestKeyBuilderHashesLongSubjects(t *testing.T) {
	long := strings.Repeat("a", 500)
	key, err := tokenBucketKey("redirect", long)
	if err != nil {
		t.Fatal(err)
	}
	if len(key) > 80 {
		t.Fatalf("key too long (%d bytes): %q", len(key), key)
	}
	if !strings.Contains(key, ":h:") {
		t.Fatalf("long subject was not hashed: %q", key)
	}
	// Deterministic and distinct for different long subjects.
	again, _ := tokenBucketKey("redirect", long)
	if again != key {
		t.Fatal("key for long subject is not deterministic")
	}
	other, _ := tokenBucketKey("redirect", long+"b")
	if other == key {
		t.Fatal("different long subjects produced the same key")
	}
}

func TestKeyBuilderDefaultSubject(t *testing.T) {
	key, err := tokenBucketKey("redirect", "   ")
	if err != nil {
		t.Fatal(err)
	}
	if want := "rl:{redirect:unknown}:tb"; key != want {
		t.Fatalf("key = %q; want %q", key, want)
	}
}

func TestKeyBuilderRejectsBadRoute(t *testing.T) {
	for _, route := range []string{"", "a:b", "a{b", "has space", strings.Repeat("r", 65)} {
		if _, err := tokenBucketKey(route, "s"); err == nil {
			t.Errorf("tokenBucketKey(%q) succeeded; want error", route)
		}
		if _, err := slidingWindowBaseKey(route, "s"); err == nil {
			t.Errorf("slidingWindowBaseKey(%q) succeeded; want error", route)
		}
	}
}

func TestRouteAndSubjectIsolation(t *testing.T) {
	a, _ := tokenBucketKey("redirect", "a:b")
	b, _ := tokenBucketKey("redirect", "a%3Ab") // literal percent-encoded form
	if a == b {
		t.Fatalf("subjects 'a:b' and 'a%%3Ab' collided: %q", a)
	}
	c, _ := tokenBucketKey("shorten", "1.2.3.4")
	d, _ := tokenBucketKey("redirect", "1.2.3.4")
	if c == d {
		t.Fatal("routes did not isolate keys")
	}
}
