package merge

import (
	"fmt"
	"testing"

	"github.com/VegetableDev0701/hello-go/internal/kv"
)

func BenchmarkMergeFourSources(b *testing.B) {
	const per = 20000
	mk := func(off int) []kv.Entry {
		es := make([]kv.Entry, per)
		for i := range es {
			es[i] = kv.Entry{Key: []byte(fmt.Sprintf("k%08d", i*4+off)), Value: []byte("value")}
		}
		return es
	}
	srcs := [][]kv.Entry{mk(0), mk(1), mk(2), mk(3)}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		its := make([]kv.Iterator, len(srcs))
		for j, s := range srcs {
			its[j] = newSlice(s...)
		}
		it := New(its, Options{})
		n := 0
		for it.Next() {
			n++
		}
		if n != 4*per {
			b.Fatalf("merged %d", n)
		}
	}
}
