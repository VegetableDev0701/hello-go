// Package kv defines the types shared by every layer that stores or moves
// sorted key-value data.
package kv

import "bytes"

// Entry is one key with its value, or a tombstone marking a deletion.
type Entry struct {
	Key       []byte
	Value     []byte
	Tombstone bool
}

// Compare orders entries by key.
func Compare(a, b Entry) int { return bytes.Compare(a.Key, b.Key) }

// Iterator yields entries in ascending key order.
type Iterator interface {
	// Next advances and reports whether an entry is available.
	Next() bool
	// Entry returns the current entry. Valid only after Next returned true.
	Entry() Entry
	// Err returns the first error hit while iterating.
	Err() error
	// Close releases resources held by the iterator.
	Close() error
}
