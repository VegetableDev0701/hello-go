package sstable

import (
	"bytes"
	"errors"
	"fmt"
	"github.com/VegetableDev0701/hello-go/internal/cache"
	"os"
	"path/filepath"
	"testing"

	"github.com/VegetableDev0701/hello-go/internal/kv"
)

func key(i int) []byte { return []byte(fmt.Sprintf("key-%06d", i)) }
func val(i int) []byte {
	return []byte(fmt.Sprintf("value-%06d-%s", i, bytes.Repeat([]byte("p"), i%40)))
}

// build writes n entries; every 7th is a tombstone.
func build(t *testing.T, n int, opts WriterOptions) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "t.sst")
	if opts.ExpectedKeys == 0 {
		opts.ExpectedKeys = n
	}
	w, err := NewWriter(path, opts)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < n; i++ {
		e := kv.Entry{Key: key(i), Value: val(i)}
		if i%7 == 3 {
			e = kv.Entry{Key: key(i), Tombstone: true}
		}
		if err := w.Add(e); err != nil {
			t.Fatalf("Add(%d): %v", i, err)
		}
	}
	if err := w.Finish(); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestRoundTripGet(t *testing.T) {
	const n = 5000
	path := build(t, n, WriterOptions{BlockSize: 512})
	r, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	if r.EntryCount() != n {
		t.Fatalf("count = %d", r.EntryCount())
	}
	if len(r.index) < 20 {
		t.Fatalf("expected many blocks, got %d", len(r.index))
	}
	for i := 0; i < n; i++ {
		v, found, deleted, err := r.Get(key(i))
		if err != nil || !found {
			t.Fatalf("Get(%d): found=%v err=%v", i, found, err)
		}
		if i%7 == 3 {
			if !deleted {
				t.Fatalf("key %d should be a tombstone", i)
			}
			continue
		}
		if deleted || !bytes.Equal(v, val(i)) {
			t.Fatalf("key %d: value %q deleted=%v", i, v, deleted)
		}
	}
}

func TestGetMissing(t *testing.T) {
	path := build(t, 1000, WriterOptions{BlockSize: 256})
	r, _ := Open(path)
	defer r.Close()
	for _, k := range []string{"a", "key-000000x", "key-999999", "zzz", "key-"} {
		if _, found, _, err := r.Get([]byte(k)); found || err != nil {
			t.Fatalf("Get(%q) found=%v err=%v", k, found, err)
		}
	}
}

func TestSmallestLargest(t *testing.T) {
	path := build(t, 300, WriterOptions{BlockSize: 128})
	r, _ := Open(path)
	defer r.Close()
	if string(r.Smallest()) != string(key(0)) || string(r.Largest()) != string(key(299)) {
		t.Fatalf("range %q..%q", r.Smallest(), r.Largest())
	}
}

func TestFullScan(t *testing.T) {
	const n = 2000
	path := build(t, n, WriterOptions{BlockSize: 300})
	r, _ := Open(path)
	defer r.Close()
	it := r.NewIterator(nil)
	i := 0
	for it.Next() {
		e := it.Entry()
		if !bytes.Equal(e.Key, key(i)) {
			t.Fatalf("entry %d key %q", i, e.Key)
		}
		if e.Tombstone != (i%7 == 3) {
			t.Fatalf("entry %d tombstone=%v", i, e.Tombstone)
		}
		i++
	}
	if it.Err() != nil || i != n {
		t.Fatalf("scanned %d, err=%v", i, it.Err())
	}
}

func TestSeek(t *testing.T) {
	const n = 1500
	path := build(t, n, WriterOptions{BlockSize: 256})
	r, _ := Open(path)
	defer r.Close()

	for _, start := range []int{0, 1, 77, 750, 1499} {
		it := r.NewIterator(key(start))
		cnt := 0
		for it.Next() {
			if !bytes.Equal(it.Entry().Key, key(start+cnt)) {
				t.Fatalf("start %d: got %q at %d", start, it.Entry().Key, cnt)
			}
			cnt++
		}
		if cnt != n-start {
			t.Fatalf("start %d: scanned %d, want %d", start, cnt, n-start)
		}
	}

	// Between two keys lands on the next one.
	it := r.NewIterator([]byte("key-000010a"))
	if !it.Next() || string(it.Entry().Key) != string(key(11)) {
		t.Fatalf("between-keys seek failed")
	}
	// Past the end yields nothing.
	it = r.NewIterator([]byte("zzzz"))
	if it.Next() {
		t.Fatal("seek past end returned an entry")
	}
}

func TestEmptyTable(t *testing.T) {
	path := filepath.Join(t.TempDir(), "e.sst")
	w, _ := NewWriter(path, WriterOptions{})
	if err := w.Finish(); err != nil {
		t.Fatal(err)
	}
	r, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	if _, found, _, _ := r.Get([]byte("x")); found {
		t.Fatal("found key in empty table")
	}
	if r.NewIterator(nil).Next() {
		t.Fatal("empty table yielded an entry")
	}
}

func TestWriterRejectsBadInput(t *testing.T) {
	path := filepath.Join(t.TempDir(), "w.sst")
	w, _ := NewWriter(path, WriterOptions{})
	if err := w.Add(kv.Entry{Key: nil}); !errors.Is(err, ErrEmptyKey) {
		t.Fatalf("empty key err = %v", err)
	}
	_ = w.Add(kv.Entry{Key: []byte("b"), Value: []byte("1")})
	if err := w.Add(kv.Entry{Key: []byte("a")}); !errors.Is(err, ErrOutOfOrder) {
		t.Fatalf("out of order err = %v", err)
	}
	if err := w.Add(kv.Entry{Key: []byte("b")}); !errors.Is(err, ErrOutOfOrder) {
		t.Fatalf("duplicate err = %v", err)
	}
	if err := w.Finish(); err != nil {
		t.Fatal(err)
	}
	if err := w.Add(kv.Entry{Key: []byte("c")}); !errors.Is(err, ErrWriterDone) {
		t.Fatalf("after finish err = %v", err)
	}
	if _, err := NewWriter(path, WriterOptions{}); err == nil {
		t.Fatal("NewWriter overwrote an existing file")
	}
}

func TestAbortRemovesFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "a.sst")
	w, _ := NewWriter(path, WriterOptions{})
	_ = w.Add(kv.Entry{Key: []byte("a")})
	w.Abort()
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("file still there: %v", err)
	}
}

func TestDataBlockCorruptionDetected(t *testing.T) {
	path := build(t, 500, WriterOptions{BlockSize: 256})
	data, _ := os.ReadFile(path)
	data[10] ^= 0xff // inside the first data block
	_ = os.WriteFile(path, data, 0o644)

	r, err := Open(path)
	if err != nil {
		t.Fatalf("Open should succeed, corruption is in a data block: %v", err)
	}
	defer r.Close()
	if _, _, _, err := r.Get(key(0)); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("Get err = %v, want ErrCorrupt", err)
	}
	it := r.NewIterator(nil)
	for it.Next() {
	}
	if !errors.Is(it.Err(), ErrCorrupt) {
		t.Fatalf("iterator err = %v", it.Err())
	}
}

func TestOpenRejectsDamagedFiles(t *testing.T) {
	path := build(t, 100, WriterOptions{})
	data, _ := os.ReadFile(path)
	dir := t.TempDir()

	cases := map[string][]byte{
		"tiny":      data[:10],
		"truncated": data[:len(data)-5],
		"badmagic":  append(append([]byte(nil), data[:len(data)-1]...), data[len(data)-1]^0xff),
		"empty":     {},
	}
	// Corrupt the index block (just before the bloom block + footer).
	idx := append([]byte(nil), data...)
	idx[len(idx)-footerSize-60] ^= 0xff
	cases["badbloom"] = idx

	for name, content := range cases {
		p := filepath.Join(dir, name+".sst")
		_ = os.WriteFile(p, content, 0o644)
		if _, err := Open(p); err == nil {
			t.Errorf("%s: Open succeeded", name)
		}
	}
}

func TestEstimatedSizeGrows(t *testing.T) {
	w, _ := NewWriter(filepath.Join(t.TempDir(), "s.sst"), WriterOptions{BlockSize: 128})
	defer w.Abort()
	var last uint64
	for i := 0; i < 100; i++ {
		_ = w.Add(kv.Entry{Key: key(i), Value: val(i)})
		if s := w.EstimatedSize(); s < last {
			t.Fatalf("size shrank: %d -> %d", last, s)
		} else {
			last = s
		}
	}
	if w.EntryCount() != 100 {
		t.Fatalf("count = %d", w.EntryCount())
	}
}

func TestBlockCacheServesRepeatedReads(t *testing.T) {
	path := build(t, 2000, WriterOptions{BlockSize: 512})
	c := cache.New[[]kv.Entry](4 << 20)
	r, err := OpenWith(path, ReaderOptions{Cache: c, FileID: 7})
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	read := func() {
		for i := 0; i < 2000; i += 5 {
			if _, found, _, err := r.Get(key(i)); err != nil || !found {
				t.Fatalf("key %d: found=%v err=%v", i, found, err)
			}
		}
	}
	read()
	cold := c.Stats()
	if cold.Entries == 0 || cold.Misses == 0 {
		t.Fatalf("first pass did not populate the cache: %+v", cold)
	}
	read()
	warm := c.Stats()
	if warm.Misses != cold.Misses || warm.Hits <= cold.Hits {
		t.Fatalf("second pass went back to disk: cold %+v warm %+v", cold, warm)
	}
}

func TestCachedBlocksOutliveTheFileContents(t *testing.T) {
	// A cache hit does not touch the file at all: truncating the file after a
	// read shows which reads were served from memory.
	path := build(t, 400, WriterOptions{BlockSize: 512})
	c := cache.New[[]kv.Entry](4 << 20)
	r, _ := OpenWith(path, ReaderOptions{Cache: c, FileID: 1})
	defer r.Close()
	if _, found, _, _ := r.Get(key(3)); !found {
		t.Fatal("setup read failed")
	}
	if err := os.Truncate(path, 0); err != nil {
		t.Fatal(err)
	}
	if _, found, _, err := r.Get(key(3)); err != nil || !found {
		t.Fatalf("a cached block was not served from memory: found=%v err=%v", found, err)
	}
	if _, _, _, err := r.Get(key(399)); err == nil {
		t.Fatal("an uncached block was read from a truncated file")
	}
}

func TestScanIteratorDoesNotFillTheCache(t *testing.T) {
	path := build(t, 2000, WriterOptions{BlockSize: 512})
	c := cache.New[[]kv.Entry](4 << 20)
	r, _ := OpenWith(path, ReaderOptions{Cache: c, FileID: 1})
	defer r.Close()
	it := r.NewScanIterator(nil)
	n := 0
	for it.Next() {
		n++
	}
	if it.Err() != nil || n != 2000 {
		t.Fatalf("scan: %d entries, err %v", n, it.Err())
	}
	if e := c.Stats().Entries; e != 0 {
		t.Fatalf("a compaction-style scan left %d blocks in the cache", e)
	}
	it = r.NewIterator(nil)
	for it.Next() {
	}
	if c.Stats().Entries == 0 {
		t.Fatal("a normal iterator should populate the cache")
	}
}

func TestReaderWithoutFileIDIgnoresTheCache(t *testing.T) {
	path := build(t, 300, WriterOptions{BlockSize: 512})
	c := cache.New[[]kv.Entry](1 << 20)
	r, _ := OpenWith(path, ReaderOptions{Cache: c}) // FileID 0: no safe key
	defer r.Close()
	r.Get(key(1))
	if c.Stats().Entries != 0 {
		t.Fatal("blocks were cached under an ambiguous file id")
	}
}
