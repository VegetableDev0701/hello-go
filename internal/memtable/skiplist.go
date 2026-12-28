// Package memtable holds the in-memory sorted write buffer of the storage
// engine. It is a skip list guarded by a read/write mutex.
package memtable

import (
	"bytes"
	"math/rand"
	"sync"

	"github.com/VegetableDev0701/hello-go/internal/kv"
)

const (
	maxHeight = 16
	branching = 4
)

type node struct {
	key       []byte
	value     []byte
	tombstone bool
	next      []*node
}

// SkipList is an ordered map from byte-slice keys to values with tombstones.
type SkipList struct {
	mu     sync.RWMutex
	head   *node
	height int
	count  int
	size   int // approximate bytes held
	rnd    *rand.Rand
}

// NewSkipList returns an empty list. The seed makes tower heights reproducible.
func NewSkipList(seed int64) *SkipList {
	return &SkipList{
		head:   &node{next: make([]*node, maxHeight)},
		height: 1,
		rnd:    rand.New(rand.NewSource(seed)),
	}
}

func (s *SkipList) randomHeight() int {
	h := 1
	for h < maxHeight && s.rnd.Intn(branching) == 0 {
		h++
	}
	return h
}

// findGE returns the first node with key >= target and, if prev is non-nil,
// fills it with the predecessor at every level.
func (s *SkipList) findGE(target []byte, prev []*node) *node {
	x := s.head
	for level := s.height - 1; level >= 0; level-- {
		for {
			nxt := x.next[level]
			if nxt != nil && bytes.Compare(nxt.key, target) < 0 {
				x = nxt
				continue
			}
			break
		}
		if prev != nil {
			prev[level] = x
		}
	}
	return x.next[0]
}

// Put stores key=value, replacing any existing entry or tombstone.
func (s *SkipList) Put(key, value []byte) { s.set(key, value, false) }

// Delete records a tombstone for key.
func (s *SkipList) Delete(key []byte) { s.set(key, nil, true) }

func (s *SkipList) set(key, value []byte, tombstone bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	var prev [maxHeight]*node
	n := s.findGE(key, prev[:])
	if n != nil && bytes.Equal(n.key, key) {
		s.size += len(value) - len(n.value)
		n.value = append([]byte(nil), value...)
		n.tombstone = tombstone
		return
	}
	h := s.randomHeight()
	if h > s.height {
		for i := s.height; i < h; i++ {
			prev[i] = s.head
		}
		s.height = h
	}
	nn := &node{
		key:       append([]byte(nil), key...),
		value:     append([]byte(nil), value...),
		tombstone: tombstone,
		next:      make([]*node, h),
	}
	for i := 0; i < h; i++ {
		nn.next[i] = prev[i].next[i]
		prev[i].next[i] = nn
	}
	s.count++
	s.size += len(key) + len(value) + 8*h
}

// Get returns the value for key. found is false when the key is unknown;
// deleted is true when the newest entry is a tombstone.
func (s *SkipList) Get(key []byte) (value []byte, found, deleted bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	n := s.findGE(key, nil)
	if n == nil || !bytes.Equal(n.key, key) {
		return nil, false, false
	}
	if n.tombstone {
		return nil, true, true
	}
	return append([]byte(nil), n.value...), true, false
}

// Len returns the number of distinct keys, tombstones included.
func (s *SkipList) Len() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.count
}

// ApproxSize returns the approximate memory footprint in bytes.
func (s *SkipList) ApproxSize() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.size
}

// Entry is one key as seen by an iterator.
type Entry = kv.Entry

// Iterator walks the list in key order. It sees a snapshot taken at creation.
type Iterator struct {
	entries []Entry
	pos     int
}

// NewIterator snapshots the list. If start is non-nil, iteration begins at the
// first key >= start.
func (s *SkipList) NewIterator(start []byte) *Iterator {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var n *node
	if start == nil {
		n = s.head.next[0]
	} else {
		n = s.findGE(start, nil)
	}
	it := &Iterator{pos: -1}
	for ; n != nil; n = n.next[0] {
		it.entries = append(it.entries, Entry{
			Key:       n.key,
			Value:     n.value,
			Tombstone: n.tombstone,
		})
	}
	return it
}

// Next advances and reports whether an entry is available.
func (it *Iterator) Next() bool {
	it.pos++
	return it.pos < len(it.entries)
}

// Entry returns the current entry. Call only after Next returned true.
func (it *Iterator) Entry() Entry { return it.entries[it.pos] }

// Err always returns nil: iterating memory cannot fail.
func (it *Iterator) Err() error { return nil }

// Close is a no-op, present so Iterator satisfies kv.Iterator.
func (it *Iterator) Close() error { return nil }

var _ kv.Iterator = (*Iterator)(nil)
