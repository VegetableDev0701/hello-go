package sstable

import (
	"fmt"
	"math/rand"
	"path/filepath"
	"testing"

	"github.com/VegetableDev0701/hello-go/internal/cache"
	"github.com/VegetableDev0701/hello-go/internal/kv"
)

func benchTable(b *testing.B, n int, c Compression) string {
	b.Helper()
	path := filepath.Join(b.TempDir(), "bench.sst")
	w, err := NewWriter(path, WriterOptions{ExpectedKeys: n, Compression: c})
	if err != nil {
		b.Fatal(err)
	}
	for i := 0; i < n; i++ {
		_ = w.Add(kv.Entry{Key: []byte(fmt.Sprintf("key-%08d", i)), Value: []byte(fmt.Sprintf(`{"id":%d,"state":"active","zone":"eu-west-1"}`, i))})
	}
	if err := w.Finish(); err != nil {
		b.Fatal(err)
	}
	return path
}

func benchGet(b *testing.B, c Compression, cached bool) {
	const n = 50000
	opts := ReaderOptions{}
	if cached {
		opts = ReaderOptions{Cache: cache.New[[]kv.Entry](64 << 20), FileID: 1}
	}
	r, err := OpenWith(benchTable(b, n, c), opts)
	if err != nil {
		b.Fatal(err)
	}
	defer r.Close()
	rnd := rand.New(rand.NewSource(1))
	keys := make([][]byte, 4096)
	for i := range keys {
		keys[i] = []byte(fmt.Sprintf("key-%08d", rnd.Intn(n)))
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, found, _, err := r.Get(keys[i%len(keys)]); err != nil || !found {
			b.Fatal("missing key", err)
		}
	}
}

func BenchmarkGetPlain(b *testing.B)            { benchGet(b, CompressNone, false) }
func BenchmarkGetCompressed(b *testing.B)       { benchGet(b, CompressLZ, false) }
func BenchmarkGetCompressedCached(b *testing.B) { benchGet(b, CompressLZ, true) }

func BenchmarkScan(b *testing.B) {
	r, err := Open(benchTable(b, 50000, CompressLZ))
	if err != nil {
		b.Fatal(err)
	}
	defer r.Close()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		it := r.NewScanIterator(nil)
		n := 0
		for it.Next() {
			n++
		}
		if n != 50000 {
			b.Fatal("short scan")
		}
	}
}

func BenchmarkMissWithBloom(b *testing.B) {
	r, _ := Open(benchTable(b, 50000, CompressLZ))
	defer r.Close()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, _, _, _ = r.Get([]byte(fmt.Sprintf("absent-%08d", i)))
	}
}
