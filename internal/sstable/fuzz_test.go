package sstable

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/VegetableDev0701/hello-go/internal/kv"
)

// FuzzOpen treats arbitrary bytes as a table file. Opening may fail, but it
// must never panic, and reading whatever does open must not panic either.
func FuzzOpen(f *testing.F) {
	dir := f.TempDir()
	for i, c := range []Compression{CompressNone, CompressLZ} {
		path := filepath.Join(dir, "seed"+string(rune('a'+i))+".sst")
		w, err := NewWriter(path, WriterOptions{BlockSize: 128, Compression: c})
		if err != nil {
			f.Fatal(err)
		}
		for j := 0; j < 40; j++ {
			_ = w.Add(kv.Entry{Key: []byte{'k', byte('a' + j/26), byte('a' + j%26)}, Value: []byte("a value that repeats repeats repeats")})
		}
		if err := w.Finish(); err != nil {
			f.Fatal(err)
		}
		data, _ := os.ReadFile(path)
		f.Add(data)
	}
	f.Add([]byte{})
	f.Add(make([]byte, 100))
	f.Fuzz(func(t *testing.T, data []byte) {
		path := filepath.Join(t.TempDir(), "fuzz.sst")
		if err := os.WriteFile(path, data, 0o600); err != nil {
			t.Fatal(err)
		}
		r, err := Open(path)
		if err != nil {
			return
		}
		defer r.Close()
		_, _, _, _ = r.Get([]byte("ka"))
		it := r.NewIterator(nil)
		for n := 0; it.Next() && n < 1000; n++ {
			_ = it.Entry()
		}
		_ = it.Err()
		it = r.NewIterator([]byte("kb"))
		for n := 0; it.Next() && n < 1000; n++ {
		}
	})
}
