// Package hashing implements a consistent hash ring with virtual nodes.
//
// Keys and virtual nodes are mapped onto a 32-bit ring using the first four
// bytes of their SHA-256 digest interpreted as a big-endian uint32. A key is
// owned by the shard of the first ring point whose hash is greater than or
// equal to the key's hash, wrapping around to the first point when the key's
// hash is larger than every point. Adding or removing a shard only moves keys
// that land on the affected points, unlike modulo-based sharding.
package hashing

import (
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"sort"
)

// Errors returned by NewRing.
var (
	// ErrNoShards is returned when no shards are supplied.
	ErrNoShards = errors.New("hashing: at least one shard is required")
	// ErrEmptyShardID is returned when a shard ID is the empty string.
	ErrEmptyShardID = errors.New("hashing: shard ID must not be empty")
	// ErrDuplicateShardID is returned when a shard ID appears more than once.
	ErrDuplicateShardID = errors.New("hashing: duplicate shard ID")
	// ErrInvalidVnodes is returned when vnodes is less than one or so large
	// that the total number of ring points would overflow an int.
	ErrInvalidVnodes = errors.New("hashing: vnodes must be at least 1")
)

const maxInt = int(^uint(0) >> 1)

// point is a single virtual node on the ring. seq records the insertion order
// so that the sort order is total and deterministic even when both hash and
// shard are equal.
type point struct {
	hash  uint32
	shard string
	seq   int
}

// Ring is an immutable consistent hash ring. It must be created with NewRing
// and is safe for concurrent use by multiple goroutines.
type Ring struct {
	points []point
	shards []string
	vnodes int
}

// NewRing builds a ring with vnodes virtual nodes per shard. Shard IDs must be
// non-empty and unique, len(shards) must be at least 1, and vnodes must be at
// least 1 (callers typically use 150). The shards slice is copied; mutating it
// afterwards does not affect the ring.
//
// Each virtual node is placed at the first four bytes (big-endian uint32) of
// SHA-256("<shardID>#<i>") for i in [0, vnodes). Points are kept sorted
// ascending by hash, with ties broken deterministically by shard ID and then
// insertion order.
func NewRing(shards []string, vnodes int) (*Ring, error) {
	if len(shards) == 0 {
		return nil, ErrNoShards
	}
	if vnodes < 1 || vnodes > maxInt/len(shards) {
		return nil, ErrInvalidVnodes
	}

	seen := make(map[string]struct{}, len(shards))
	shardCopy := make([]string, len(shards))
	for i, s := range shards {
		if s == "" {
			return nil, fmt.Errorf("%w (index %d)", ErrEmptyShardID, i)
		}
		if _, dup := seen[s]; dup {
			return nil, fmt.Errorf("%w: %q", ErrDuplicateShardID, s)
		}
		seen[s] = struct{}{}
		shardCopy[i] = s
	}

	points := make([]point, 0, len(shards)*vnodes)
	seq := 0
	for _, s := range shards {
		for i := 0; i < vnodes; i++ {
			points = append(points, point{
				hash:  hashString(fmt.Sprintf("%s#%d", s, i)),
				shard: s,
				seq:   seq,
			})
			seq++
		}
	}

	sort.Slice(points, func(i, j int) bool {
		a, b := &points[i], &points[j]
		if a.hash != b.hash {
			return a.hash < b.hash
		}
		if a.shard != b.shard {
			return a.shard < b.shard
		}
		return a.seq < b.seq
	})

	return &Ring{points: points, shards: shardCopy, vnodes: vnodes}, nil
}

// ShardFor returns the shard owning key. It hashes key as
// SHA-256(key) -> first 4 bytes big-endian uint32 and returns the shard of the
// first ring point with hash >= h, wrapping around to the first point if no
// such point exists.
func (r *Ring) ShardFor(key string) string {
	return r.shardForHash(hashString(key))
}

// shardForHash implements the ring lookup for a precomputed key hash. When
// several points share the same hash, the first one in ring order wins.
func (r *Ring) shardForHash(h uint32) string {
	idx := sort.Search(len(r.points), func(i int) bool {
		return r.points[i].hash >= h
	})
	if idx == len(r.points) {
		idx = 0
	}
	return r.points[idx].shard
}

// Shards returns a copy of the shard IDs in the order they were given to
// NewRing.
func (r *Ring) Shards() []string {
	out := make([]string, len(r.shards))
	copy(out, r.shards)
	return out
}

// VirtualNodes returns the total number of ring points, which equals
// len(shards) * vnodes.
func (r *Ring) VirtualNodes() int {
	return len(r.points)
}

// hashString returns the first four bytes of SHA-256(s) as a big-endian
// uint32.
func hashString(s string) uint32 {
	sum := sha256.Sum256([]byte(s))
	return binary.BigEndian.Uint32(sum[:4])
}
