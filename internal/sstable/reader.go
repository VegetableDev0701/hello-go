package sstable

import (
	"bytes"
	"fmt"
	"os"
	"sort"

	"github.com/VegetableDev0701/hello-go/internal/bloom"
	"github.com/VegetableDev0701/hello-go/internal/cache"
	"github.com/VegetableDev0701/hello-go/internal/codec"
	"github.com/VegetableDev0701/hello-go/internal/kv"
)

// ReaderOptions configure how a table is read.
type ReaderOptions struct {
	// Cache, with a non-zero FileID, keeps decoded data blocks in memory. The
	// FileID must be unique among files sharing the cache, and a file's
	// contents must never change under the same id.
	Cache  *cache.Cache[[]kv.Entry]
	FileID uint64
}

// Reader serves lookups and scans over one table file. It is safe for
// concurrent use. Values it returns are shared with the block cache, so callers
// must not modify them.
type Reader struct {
	blocks   *cache.Cache[[]kv.Entry]
	id       uint64
	f        *os.File
	path     string
	size     int64
	index    []indexEntry
	filter   *bloom.Filter
	count    uint64
	smallest []byte
	largest  []byte
}

// Open reads the footer, index and bloom filter of the table at path.
func Open(path string) (*Reader, error) { return OpenWith(path, ReaderOptions{}) }

// OpenWith is Open with options.
func OpenWith(path string, opts ReaderOptions) (*Reader, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	r, err := openReader(f, path)
	if err != nil {
		f.Close()
		return nil, err
	}
	if opts.Cache != nil && opts.FileID != 0 {
		r.blocks, r.id = opts.Cache, opts.FileID
	}
	return r, nil
}

func openReader(f *os.File, path string) (*Reader, error) {
	st, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if st.Size() < footerSize {
		return nil, fmt.Errorf("%w: file too small", ErrCorrupt)
	}
	var footer [footerSize]byte
	if _, err := f.ReadAt(footer[:], st.Size()-footerSize); err != nil {
		return nil, err
	}
	fr := codec.NewReader(footer[:])
	indexOff, indexLen := fr.Uint64(), fr.Uint64()
	bloomOff, bloomLen := fr.Uint64(), fr.Uint64()
	count, mg := fr.Uint64(), fr.Uint64()
	if mg != magic {
		return nil, fmt.Errorf("%w: bad magic", ErrCorrupt)
	}
	limit := uint64(st.Size() - footerSize)
	if indexOff+indexLen > limit || bloomOff+bloomLen > limit {
		return nil, fmt.Errorf("%w: footer offsets out of range", ErrCorrupt)
	}

	r := &Reader{f: f, path: path, size: st.Size(), count: count}

	idxRaw := make([]byte, indexLen)
	if _, err := f.ReadAt(idxRaw, int64(indexOff)); err != nil {
		return nil, err
	}
	idx, err := openBlock(idxRaw)
	if err != nil {
		return nil, fmt.Errorf("%w: index: %v", ErrCorrupt, err)
	}
	ir := codec.NewReader(idx)
	r.smallest = append([]byte(nil), ir.Bytes()...)
	r.largest = append([]byte(nil), ir.Bytes()...)
	n := ir.Uvarint()
	if ir.Err() != nil || n > uint64(len(idx)) {
		return nil, fmt.Errorf("%w: index header", ErrCorrupt)
	}
	for i := uint64(0); i < n; i++ {
		e := indexEntry{
			lastKey: append([]byte(nil), ir.Bytes()...),
			offset:  ir.Uvarint(),
			size:    ir.Uvarint(),
		}
		if ir.Err() != nil || e.offset+e.size > indexOff {
			return nil, fmt.Errorf("%w: index entry %d", ErrCorrupt, i)
		}
		r.index = append(r.index, e)
	}

	blRaw := make([]byte, bloomLen)
	if _, err := f.ReadAt(blRaw, int64(bloomOff)); err != nil {
		return nil, err
	}
	bl, err := openBlock(blRaw)
	if err != nil {
		return nil, fmt.Errorf("%w: bloom: %v", ErrCorrupt, err)
	}
	if r.filter, err = bloom.Decode(bl); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrCorrupt, err)
	}
	return r, nil
}

// Path returns the file path.
func (r *Reader) Path() string { return r.path }

// Size returns the file size in bytes.
func (r *Reader) Size() int64 { return r.size }

// EntryCount returns the number of entries, tombstones included.
func (r *Reader) EntryCount() uint64 { return r.count }

// Smallest returns the first key in the table.
func (r *Reader) Smallest() []byte { return r.smallest }

// Largest returns the last key in the table.
func (r *Reader) Largest() []byte { return r.largest }

// Close closes the file.
func (r *Reader) Close() error { return r.f.Close() }

func (r *Reader) readBlock(i int, fill bool) ([]kv.Entry, error) {
	e := r.index[i]
	key := cache.Key{File: r.id, Offset: e.offset}
	if r.blocks != nil {
		if entries, ok := r.blocks.Get(key); ok {
			return entries, nil
		}
	}
	raw := make([]byte, e.size)
	if _, err := r.f.ReadAt(raw, int64(e.offset)); err != nil {
		return nil, err
	}
	body, err := openBlock(raw)
	if err != nil {
		return nil, fmt.Errorf("%w: block %d: %v", ErrCorrupt, i, err)
	}
	entries, err := decodeBlock(body)
	if err != nil {
		return nil, err
	}
	if r.blocks != nil && fill {
		r.blocks.Put(key, entries, int64(len(body))+int64(len(entries))*64)
	}
	return entries, nil
}

// blockFor returns the index of the first block whose last key is >= key.
func (r *Reader) blockFor(key []byte) int {
	return sort.Search(len(r.index), func(i int) bool {
		return bytes.Compare(r.index[i].lastKey, key) >= 0
	})
}

// Get looks up key. found is false when the table has no entry for it;
// deleted is true when the entry is a tombstone.
func (r *Reader) Get(key []byte) (value []byte, found, deleted bool, err error) {
	if !r.filter.MayContain(key) {
		return nil, false, false, nil
	}
	bi := r.blockFor(key)
	if bi == len(r.index) {
		return nil, false, false, nil
	}
	entries, err := r.readBlock(bi, true)
	if err != nil {
		return nil, false, false, err
	}
	i := sort.Search(len(entries), func(i int) bool {
		return bytes.Compare(entries[i].Key, key) >= 0
	})
	if i == len(entries) || !bytes.Equal(entries[i].Key, key) {
		return nil, false, false, nil
	}
	if entries[i].Tombstone {
		return nil, true, true, nil
	}
	return entries[i].Value, true, false, nil
}

// Iterator scans a table in key order.
type Iterator struct {
	fill    bool // populate the block cache while scanning
	r       *Reader
	blk     int
	entries []kv.Entry
	pos     int
	err     error
}

// NewIterator returns an iterator positioned before the first key >= start.
// A nil start scans from the beginning.
func (r *Reader) NewIterator(start []byte) *Iterator {
	return r.newIterator(start, true)
}

// NewScanIterator is NewIterator for large sequential reads such as
// compaction: cached blocks are used but the scan does not add new ones, so it
// cannot push hot data out of the cache.
func (r *Reader) NewScanIterator(start []byte) *Iterator {
	return r.newIterator(start, false)
}

func (r *Reader) newIterator(start []byte, fill bool) *Iterator {
	it := &Iterator{r: r, pos: -1, fill: fill}
	if start == nil {
		it.blk = 0
		return it
	}
	it.blk = r.blockFor(start)
	if it.blk == len(r.index) {
		return it
	}
	entries, err := r.readBlock(it.blk, fill)
	if err != nil {
		it.err = err
		return it
	}
	i := sort.Search(len(entries), func(i int) bool {
		return bytes.Compare(entries[i].Key, start) >= 0
	})
	it.entries = entries
	it.pos = i - 1
	it.blk++
	return it
}

// Next advances to the next entry.
func (it *Iterator) Next() bool {
	if it.err != nil {
		return false
	}
	it.pos++
	for it.pos >= len(it.entries) {
		if it.blk >= len(it.r.index) {
			return false
		}
		entries, err := it.r.readBlock(it.blk, it.fill)
		if err != nil {
			it.err = err
			return false
		}
		it.blk++
		it.entries, it.pos = entries, 0
	}
	return true
}

// Entry returns the current entry.
func (it *Iterator) Entry() kv.Entry { return it.entries[it.pos] }

// Err returns the first read error.
func (it *Iterator) Err() error { return it.err }

// Close is a no-op; the Reader owns the file.
func (it *Iterator) Close() error { return nil }

var _ kv.Iterator = (*Iterator)(nil)
