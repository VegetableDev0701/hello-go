package store

import "bytes"

// KeyRange is the half-open interval [Start, End). An empty Start begins at the
// first key and an empty End has no upper bound.
type KeyRange struct {
	Start, End []byte
}

// All covers every key.
func All() KeyRange { return KeyRange{} }

// Single covers exactly one key.
func Single(key []byte) KeyRange {
	return KeyRange{Start: dup(key), End: append(append([]byte(nil), key...), 0)}
}

// Prefix covers every key that begins with p.
func Prefix(p []byte) KeyRange {
	return KeyRange{Start: dup(p), End: prefixUpperBound(p)}
}

// prefixUpperBound returns the smallest key greater than all keys with the
// prefix, or nil when no such key exists (the prefix is empty or all 0xff).
func prefixUpperBound(p []byte) []byte {
	for i := len(p) - 1; i >= 0; i-- {
		if p[i] != 0xff {
			out := append([]byte(nil), p[:i+1]...)
			out[i]++
			return out
		}
	}
	return nil
}

// Contains reports whether key lies in the range.
func (r KeyRange) Contains(key []byte) bool {
	if len(r.Start) > 0 && bytes.Compare(key, r.Start) < 0 {
		return false
	}
	return len(r.End) == 0 || bytes.Compare(key, r.End) < 0
}

// IsEmpty reports whether the range can contain no key.
func (r KeyRange) IsEmpty() bool {
	return len(r.End) > 0 && bytes.Compare(r.Start, r.End) >= 0
}
