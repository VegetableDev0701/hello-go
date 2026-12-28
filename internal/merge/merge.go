// Package merge combines several sorted iterators into one. When the same key
// appears in more than one source, the source listed first wins; the rest are
// skipped. That ordering is how newer data shadows older data.
package merge

import (
	"bytes"
	"container/heap"

	"github.com/VegetableDev0701/hello-go/internal/kv"
)

// Options configure a merging iterator.
type Options struct {
	// DropTombstones hides deletion markers from the output. Safe only when no
	// older data can exist below the merged sources.
	DropTombstones bool
}

type child struct {
	it  kv.Iterator
	idx int // priority: lower is newer
	e   kv.Entry
}

type childHeap []*child

func (h childHeap) Len() int { return len(h) }
func (h childHeap) Less(i, j int) bool {
	if c := bytes.Compare(h[i].e.Key, h[j].e.Key); c != 0 {
		return c < 0
	}
	return h[i].idx < h[j].idx
}
func (h childHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *childHeap) Push(x any)   { *h = append(*h, x.(*child)) }
func (h *childHeap) Pop() any {
	old := *h
	n := len(old)
	c := old[n-1]
	old[n-1] = nil
	*h = old[:n-1]
	return c
}

// Iterator is the merged view.
type Iterator struct {
	children []kv.Iterator
	h        childHeap
	opts     Options
	started  bool
	cur      kv.Entry
	err      error
}

// New merges iters, which must be ordered newest first.
func New(iters []kv.Iterator, opts Options) *Iterator {
	return &Iterator{children: iters, opts: opts}
}

func (m *Iterator) start() {
	m.started = true
	for i, it := range m.children {
		if it.Next() {
			m.h = append(m.h, &child{it: it, idx: i, e: it.Entry()})
		} else if err := it.Err(); err != nil {
			m.err = err
			return
		}
	}
	heap.Init(&m.h)
}

// advance moves the heap top forward, removing it when exhausted.
func (m *Iterator) advance(c *child) bool {
	if c.it.Next() {
		c.e = c.it.Entry()
		heap.Fix(&m.h, 0)
		return true
	}
	if err := c.it.Err(); err != nil {
		m.err = err
		return false
	}
	heap.Pop(&m.h)
	return true
}

// Next advances to the next visible entry.
func (m *Iterator) Next() bool {
	if m.err != nil {
		return false
	}
	if !m.started {
		m.start()
		if m.err != nil {
			return false
		}
	}
	for len(m.h) > 0 {
		win := m.h[0].e
		if !m.advance(m.h[0]) {
			return false
		}
		// Skip every older version of the same key.
		for len(m.h) > 0 && bytes.Equal(m.h[0].e.Key, win.Key) {
			if !m.advance(m.h[0]) {
				return false
			}
		}
		if win.Tombstone && m.opts.DropTombstones {
			continue
		}
		m.cur = win
		return true
	}
	return false
}

// Entry returns the current entry.
func (m *Iterator) Entry() kv.Entry { return m.cur }

// Err returns the first error from any source.
func (m *Iterator) Err() error { return m.err }

// Close closes every source and returns the first error.
func (m *Iterator) Close() error {
	var first error
	for _, it := range m.children {
		if err := it.Close(); err != nil && first == nil {
			first = err
		}
	}
	return first
}

var _ kv.Iterator = (*Iterator)(nil)
