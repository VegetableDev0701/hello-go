package wal

import (
	"bytes"
	"testing"
)

func benchAppend(b *testing.B, size int, syncEvery bool) {
	l, err := Open(b.TempDir(), Options{SegmentSize: 64 << 20, SyncEveryWrite: syncEvery})
	if err != nil {
		b.Fatal(err)
	}
	defer l.Close()
	rec := bytes.Repeat([]byte("x"), size)
	b.SetBytes(int64(size))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := l.Append(rec); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkAppend128(b *testing.B)      { benchAppend(b, 128, false) }
func BenchmarkAppend4K(b *testing.B)       { benchAppend(b, 4096, false) }
func BenchmarkAppend128Fsync(b *testing.B) { benchAppend(b, 128, true) }

func BenchmarkReplay(b *testing.B) {
	dir := b.TempDir()
	l, _ := Open(dir, Options{SegmentSize: 8 << 20})
	rec := bytes.Repeat([]byte("x"), 256)
	for i := 0; i < 20000; i++ {
		_ = l.Append(rec)
	}
	b.SetBytes(int64(20000 * len(rec)))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		n := 0
		if err := l.Replay(0, func([]byte) error { n++; return nil }); err != nil || n != 20000 {
			b.Fatalf("replayed %d, %v", n, err)
		}
	}
	_ = l.Close()
}
