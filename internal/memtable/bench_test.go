package memtable

import (
	"fmt"
	"math/rand"
	"testing"
)

func benchKeys(n int) [][]byte {
	keys := make([][]byte, n)
	for i := range keys {
		keys[i] = []byte(fmt.Sprintf("key-%010d", rand.Int63n(1<<40)))
	}
	return keys
}

func BenchmarkPut(b *testing.B) {
	keys := benchKeys(b.N)
	val := make([]byte, 100)
	s := NewSkipList(1)
	b.SetBytes(int64(len(keys[0]) + len(val)))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		s.Put(keys[i], val)
	}
}

func BenchmarkGet(b *testing.B) {
	keys := benchKeys(100000)
	s := NewSkipList(1)
	for _, k := range keys {
		s.Put(k, []byte("v"))
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		s.Get(keys[i%len(keys)])
	}
}

func BenchmarkGetParallel(b *testing.B) {
	keys := benchKeys(100000)
	s := NewSkipList(1)
	for _, k := range keys {
		s.Put(k, []byte("v"))
	}
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			s.Get(keys[i%len(keys)])
			i++
		}
	})
}

func BenchmarkIterate(b *testing.B) {
	s := NewSkipList(1)
	for _, k := range benchKeys(50000) {
		s.Put(k, []byte("v"))
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		it := s.NewIterator(nil)
		for it.Next() {
		}
	}
}
