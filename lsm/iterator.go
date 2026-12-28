package lsm

import (
	"bytes"
	"sort"

	"github.com/VegetableDev0701/hello-go/internal/kv"
	"github.com/VegetableDev0701/hello-go/internal/manifest"
	"github.com/VegetableDev0701/hello-go/internal/merge"
	"github.com/VegetableDev0701/hello-go/internal/sstable"
)

// levelIter walks the non-overlapping tables of one level as a single stream.
type levelIter struct {
	tables []*table
	start  []byte
	idx    int
	cur    *sstable.Iterator
	err    error
}

func newLevelIter(tables []*table, start []byte) *levelIter {
	li := &levelIter{tables: tables, start: start}
	if start != nil {
		li.idx = sort.Search(len(tables), func(i int) bool {
			return bytes.Compare(tables[i].meta.Largest, start) >= 0
		})
	}
	li.idx-- // Next moves to the first candidate
	return li
}

func (li *levelIter) Next() bool {
	if li.err != nil {
		return false
	}
	for {
		if li.cur != nil {
			if li.cur.Next() {
				return true
			}
			if err := li.cur.Err(); err != nil {
				li.err = err
				return false
			}
		}
		li.idx++
		if li.idx >= len(li.tables) {
			li.cur = nil
			return false
		}
		var from []byte
		if li.cur == nil {
			from = li.start // only the first table needs a seek
		}
		li.cur = li.tables[li.idx].r.NewIterator(from)
	}
}

func (li *levelIter) Entry() kv.Entry { return li.cur.Entry() }
func (li *levelIter) Err() error      { return li.err }
func (li *levelIter) Close() error    { return nil }

// dbIter is the iterator handed to callers: merged, tombstone-free and bounded.
type dbIter struct {
	it     kv.Iterator
	end    []byte
	db     *DB
	v      *version
	done   bool
	closed bool
}

func (d *dbIter) Next() bool {
	if d.done || d.closed {
		return false
	}
	if !d.it.Next() {
		d.done = true
		return false
	}
	if d.end != nil && bytes.Compare(d.it.Entry().Key, d.end) >= 0 {
		d.done = true
		return false
	}
	return true
}

func (d *dbIter) Entry() kv.Entry { return d.it.Entry() }
func (d *dbIter) Err() error      { return d.it.Err() }

func (d *dbIter) Close() error {
	if d.closed {
		return nil
	}
	d.closed = true
	err := d.it.Close()
	d.db.unref(d.v)
	return err
}

// NewIterator returns the live entries with start <= key < end in key order.
// Nil bounds are open. It reads a consistent view of the tree as of the call;
// writes made afterwards to the memtable are not seen. Entries are valid only
// until the next call to Next. Close it when done.
func (db *DB) NewIterator(start, end []byte) (kv.Iterator, error) {
	db.mu.Lock()
	if db.closed {
		db.mu.Unlock()
		return nil, ErrClosed
	}
	mem, imm := db.mem, db.imm
	v := db.cur
	v.refs++
	db.mu.Unlock()

	var its []kv.Iterator
	its = append(its, mem.NewIterator(start))
	if imm != nil {
		its = append(its, imm.NewIterator(start))
	}
	l0 := v.levels[0]
	for i := len(l0) - 1; i >= 0; i-- {
		t := l0[i]
		if start != nil && bytes.Compare(t.meta.Largest, start) < 0 {
			continue
		}
		if end != nil && bytes.Compare(t.meta.Smallest, end) >= 0 {
			continue
		}
		its = append(its, t.r.NewIterator(start))
	}
	for level := 1; level < manifest.NumLevels; level++ {
		if len(v.levels[level]) > 0 {
			its = append(its, newLevelIter(v.levels[level], start))
		}
	}
	mi := merge.New(its, merge.Options{DropTombstones: true})
	return &dbIter{it: mi, end: end, db: db, v: v}, nil
}

// Scan collects up to limit entries (all when limit <= 0) in [start, end),
// copying keys and values so they outlive the call.
func (db *DB) Scan(start, end []byte, limit int) ([]kv.Entry, error) {
	it, err := db.NewIterator(start, end)
	if err != nil {
		return nil, err
	}
	defer it.Close()
	var out []kv.Entry
	for it.Next() {
		e := it.Entry()
		out = append(out, kv.Entry{
			Key:   append([]byte(nil), e.Key...),
			Value: append([]byte(nil), e.Value...),
		})
		if limit > 0 && len(out) >= limit {
			break
		}
	}
	return out, it.Err()
}
