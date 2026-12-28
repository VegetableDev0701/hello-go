package cache

import (
	"fmt"
	"sync"
	"testing"
)

// keyInShard finds a key that falls in the given shard, for tests that need to
// reason about one shard's LRU order.
func keysInShard(shard, n int) []Key {
	var out []Key
	for off := uint64(0); len(out) < n; off++ {
		k := Key{File: 1, Offset: off}
		if k.shard() == shard {
			out = append(out, k)
		}
	}
	return out
}

func TestGetPut(t *testing.T) {
	c := New[string](1 << 20)
	k := Key{File: 3, Offset: 4096}
	if _, ok := c.Get(k); ok {
		t.Fatal("hit on an empty cache")
	}
	if !c.Put(k, "block", 5) {
		t.Fatal("Put refused a small value")
	}
	if v, ok := c.Get(k); !ok || v != "block" {
		t.Fatalf("Get = %q, %v", v, ok)
	}
	c.Put(k, "replaced", 8)
	if v, _ := c.Get(k); v != "replaced" {
		t.Fatalf("replacement = %q", v)
	}
	if st := c.Stats(); st.Entries != 1 || st.Used != 8 {
		t.Fatalf("stats after replace: %+v", st)
	}
}

func TestEvictsLeastRecentlyUsed(t *testing.T) {
	c := New[int](16 * 100) // 100 cost units per shard
	ks := keysInShard(2, 4)
	c.Put(ks[0], 0, 40)
	c.Put(ks[1], 1, 40)
	c.Get(ks[0])        // ks[0] is now more recent than ks[1]
	c.Put(ks[2], 2, 40) // 120 > 100: evict the least recent, which is ks[1]
	if _, ok := c.Get(ks[1]); ok {
		t.Fatal("the least recently used entry survived")
	}
	for _, k := range []Key{ks[0], ks[2]} {
		if _, ok := c.Get(k); !ok {
			t.Fatalf("recently used entry %+v was evicted", k)
		}
	}
	if st := c.Stats(); st.Evictions != 1 {
		t.Fatalf("evictions = %d", st.Evictions)
	}
}

func TestCapacityIsRespected(t *testing.T) {
	c := New[[]byte](64 << 10)
	for i := 0; i < 5000; i++ {
		c.Put(Key{File: uint64(i % 7), Offset: uint64(i)}, make([]byte, 100), 100)
	}
	st := c.Stats()
	if st.Used > st.Capacity {
		t.Fatalf("used %d exceeds capacity %d", st.Used, st.Capacity)
	}
	if st.Evictions == 0 || st.Entries == 0 {
		t.Fatalf("unexpected stats %+v", st)
	}
}

func TestOversizedValuesAreNotCached(t *testing.T) {
	c := New[string](16 * 10) // 10 per shard
	k := Key{File: 1, Offset: 1}
	if c.Put(k, "big", 11) {
		t.Fatal("a value larger than a shard was cached")
	}
	if _, ok := c.Get(k); ok {
		t.Fatal("rejected value is present")
	}
	if !c.Put(k, "fits", 10) {
		t.Fatal("a value that exactly fits was refused")
	}
}

func TestTinyCapacityStillWorks(t *testing.T) {
	c := New[int](1)
	if st := c.Stats(); st.Capacity < shardCount {
		t.Fatalf("capacity %d", st.Capacity)
	}
	c.Put(Key{File: 1}, 1, 1)
	if _, ok := c.Get(Key{File: 1}); !ok {
		t.Fatal("tiny cache could not hold one unit")
	}
	c.Put(Key{File: 2}, 2, 0) // a zero cost counts as one
	if st := c.Stats(); st.Used < 1 {
		t.Fatal("zero-cost entry was free")
	}
}

func TestRemoveAndClear(t *testing.T) {
	c := New[int](1 << 20)
	for f := uint64(1); f <= 3; f++ {
		for off := uint64(0); off < 20; off++ {
			c.Put(Key{File: f, Offset: off}, int(off), 10)
		}
	}
	c.Remove(Key{File: 1, Offset: 5})
	if _, ok := c.Get(Key{File: 1, Offset: 5}); ok {
		t.Fatal("Remove left the entry")
	}
	c.Remove(Key{File: 9, Offset: 9}) // absent: no effect
	c.RemoveFile(2)
	for off := uint64(0); off < 20; off++ {
		if _, ok := c.Get(Key{File: 2, Offset: off}); ok {
			t.Fatalf("RemoveFile left block %d", off)
		}
	}
	if _, ok := c.Get(Key{File: 3, Offset: 7}); !ok {
		t.Fatal("RemoveFile dropped another file's block")
	}
	if st := c.Stats(); st.Entries != 19+20 || st.Used != int64(st.Entries)*10 {
		t.Fatalf("accounting after removals: %+v", st)
	}
	c.Clear()
	if st := c.Stats(); st.Entries != 0 || st.Used != 0 {
		t.Fatalf("after Clear: %+v", st)
	}
}

func TestHitRate(t *testing.T) {
	c := New[int](1 << 20)
	if c.Stats().HitRate() != 0 {
		t.Fatal("hit rate with no lookups")
	}
	k := Key{File: 1, Offset: 1}
	c.Get(k)
	c.Put(k, 1, 1)
	c.Get(k)
	c.Get(k)
	c.Get(Key{File: 2})
	st := c.Stats()
	if st.Hits != 2 || st.Misses != 2 || st.HitRate() != 0.5 {
		t.Fatalf("stats %+v rate %v", st, st.HitRate())
	}
}

func TestShardsSpreadKeys(t *testing.T) {
	used := map[int]bool{}
	for off := uint64(0); off < 4096; off += 4096 / 64 {
		used[Key{File: 5, Offset: off}.shard()] = true
	}
	if len(used) < shardCount/2 {
		t.Fatalf("keys landed in only %d of %d shards", len(used), shardCount)
	}
}

func TestConcurrentUse(t *testing.T) {
	c := New[string](256 << 10)
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < 3000; i++ {
				k := Key{File: uint64(g % 3), Offset: uint64(i % 200)}
				if v, ok := c.Get(k); ok {
					if v != fmt.Sprint(k.File, "/", k.Offset) {
						t.Errorf("wrong value %q for %+v", v, k)
						return
					}
				} else {
					c.Put(k, fmt.Sprint(k.File, "/", k.Offset), 64)
				}
				if i%500 == 0 {
					c.RemoveFile(uint64(g % 3))
				}
			}
		}(g)
	}
	wg.Wait()
	if st := c.Stats(); st.Used > st.Capacity || st.Used < 0 {
		t.Fatalf("accounting broke under concurrency: %+v", st)
	}
}

func BenchmarkGetHit(b *testing.B) {
	c := New[int](1 << 20)
	for i := 0; i < 1000; i++ {
		c.Put(Key{File: 1, Offset: uint64(i)}, i, 8)
	}
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			c.Get(Key{File: 1, Offset: uint64(i % 1000)})
			i++
		}
	})
}
