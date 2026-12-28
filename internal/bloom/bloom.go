// Package bloom implements a bloom filter with double hashing, serialisable
// so that it can be embedded in an sstable.
package bloom

import (
	"errors"
	"hash/fnv"
	"math"
)

// Filter is a fixed-size bloom filter.
type Filter struct {
	bits []byte
	k    uint8
}

// New sizes a filter for n expected keys at the given false positive rate.
func New(n int, fpRate float64) *Filter {
	if n < 1 {
		n = 1
	}
	if fpRate <= 0 || fpRate >= 1 {
		fpRate = 0.01
	}
	m := math.Ceil(-float64(n) * math.Log(fpRate) / (math.Ln2 * math.Ln2))
	k := math.Round(m / float64(n) * math.Ln2)
	if k < 1 {
		k = 1
	}
	if k > 30 {
		k = 30
	}
	nbytes := (int(m) + 7) / 8
	if nbytes < 8 {
		nbytes = 8
	}
	return &Filter{bits: make([]byte, nbytes), k: uint8(k)}
}

func hashes(key []byte) (uint32, uint32) {
	h := fnv.New64a()
	_, _ = h.Write(key)
	sum := h.Sum64()
	h1 := uint32(sum)
	h2 := uint32(sum>>32) | 1 // odd, so the probe sequence covers all bits
	return h1, h2
}

// Add inserts key.
func (f *Filter) Add(key []byte) {
	h1, h2 := hashes(key)
	nbits := uint32(len(f.bits)) * 8
	for i := uint8(0); i < f.k; i++ {
		pos := (h1 + uint32(i)*h2) % nbits
		f.bits[pos/8] |= 1 << (pos % 8)
	}
}

// MayContain reports whether key might be present. False means definitely absent.
func (f *Filter) MayContain(key []byte) bool {
	h1, h2 := hashes(key)
	nbits := uint32(len(f.bits)) * 8
	for i := uint8(0); i < f.k; i++ {
		pos := (h1 + uint32(i)*h2) % nbits
		if f.bits[pos/8]&(1<<(pos%8)) == 0 {
			return false
		}
	}
	return true
}

// Encode serialises the filter: the bit array followed by one byte for k.
func (f *Filter) Encode() []byte {
	out := make([]byte, len(f.bits)+1)
	copy(out, f.bits)
	out[len(f.bits)] = f.k
	return out
}

// ErrCorrupt is returned by Decode for malformed input.
var ErrCorrupt = errors.New("bloom: corrupt filter")

// Decode parses the output of Encode.
func Decode(data []byte) (*Filter, error) {
	if len(data) < 2 {
		return nil, ErrCorrupt
	}
	k := data[len(data)-1]
	if k == 0 || k > 30 {
		return nil, ErrCorrupt
	}
	bits := make([]byte, len(data)-1)
	copy(bits, data)
	return &Filter{bits: bits, k: k}, nil
}

// SizeBytes returns the encoded size.
func (f *Filter) SizeBytes() int { return len(f.bits) + 1 }
