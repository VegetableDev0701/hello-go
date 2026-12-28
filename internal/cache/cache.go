// Package cache is a sharded, size-bounded LRU cache. Each shard has its own
// lock and recency list, so concurrent readers rarely contend. Entries carry a
// caller-supplied cost (typically bytes) and the cache evicts the least
// recently used entries when the total cost exceeds its capacity.
package cache

import (
	"container/list"
	"sync"
	"sync/atomic"
)

const shardCount = 16

// Key identifies a cached block: the file it came from and its offset.
type Key struct {
	File   uint64
	Offset uint64
}

func (k Key) shard() int {
	h := k.File*0x9e3779b97f4a7c15 ^ k.Offset*0xc2b2ae3d27d4eb4f
	h ^= h >> 29
	return int(h % shardCount)
}

type entry[V any] struct {
	key  Key
	val  V
	cost int64
}

type shard[V any] struct {
	mu   sync.Mutex
	cap  int64
	used int64
	ll   *list.List // front is most recently used
	m    map[Key]*list.Element
}

// Cache is a concurrent LRU keyed by Key.
type Cache[V any] struct {
	shards    [shardCount]*shard[V]
	capacity  int64
	hits      atomic.Uint64
	misses    atomic.Uint64
	evictions atomic.Uint64
}

// New returns a cache holding about capacity cost units in total. A capacity
// below one unit per shard is raised so every shard can hold something.
func New[V any](capacity int64) *Cache[V] {
	if capacity < shardCount {
		capacity = shardCount
	}
	c := &Cache[V]{capacity: capacity}
	per := capacity / shardCount
	for i := range c.shards {
		c.shards[i] = &shard[V]{cap: per, ll: list.New(), m: map[Key]*list.Element{}}
	}
	return c
}

// Get returns the cached value and marks it recently used.
func (c *Cache[V]) Get(k Key) (V, bool) {
	s := c.shards[k.shard()]
	s.mu.Lock()
	el, ok := s.m[k]
	if ok {
		s.ll.MoveToFront(el)
		v := el.Value.(*entry[V]).val
		s.mu.Unlock()
		c.hits.Add(1)
		return v, true
	}
	s.mu.Unlock()
	c.misses.Add(1)
	var zero V
	return zero, false
}

// Put inserts or replaces a value. A value whose cost exceeds a whole shard is
// not cached (it would only evict everything else).
func (c *Cache[V]) Put(k Key, v V, cost int64) bool {
	if cost < 1 {
		cost = 1
	}
	s := c.shards[k.shard()]
	if cost > s.cap {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if el, ok := s.m[k]; ok {
		e := el.Value.(*entry[V])
		s.used += cost - e.cost
		e.val, e.cost = v, cost
		s.ll.MoveToFront(el)
	} else {
		s.m[k] = s.ll.PushFront(&entry[V]{key: k, val: v, cost: cost})
		s.used += cost
	}
	for s.used > s.cap {
		back := s.ll.Back()
		if back == nil {
			break
		}
		e := s.ll.Remove(back).(*entry[V])
		delete(s.m, e.key)
		s.used -= e.cost
		c.evictions.Add(1)
	}
	return true
}

// Remove drops one entry if present.
func (c *Cache[V]) Remove(k Key) {
	s := c.shards[k.shard()]
	s.mu.Lock()
	defer s.mu.Unlock()
	if el, ok := s.m[k]; ok {
		e := s.ll.Remove(el).(*entry[V])
		delete(s.m, k)
		s.used -= e.cost
	}
}

// RemoveFile drops every entry of one file, for when a table is deleted.
func (c *Cache[V]) RemoveFile(file uint64) {
	for _, s := range c.shards {
		s.mu.Lock()
		for k, el := range s.m {
			if k.File == file {
				e := s.ll.Remove(el).(*entry[V])
				delete(s.m, k)
				s.used -= e.cost
			}
		}
		s.mu.Unlock()
	}
}

// Clear empties the cache.
func (c *Cache[V]) Clear() {
	for _, s := range c.shards {
		s.mu.Lock()
		s.ll.Init()
		s.m = map[Key]*list.Element{}
		s.used = 0
		s.mu.Unlock()
	}
}

// Stats is a snapshot of the cache's counters.
type Stats struct {
	Hits, Misses, Evictions uint64
	Entries                 int
	Used, Capacity          int64
}

// HitRate returns hits / (hits + misses), or 0 with no lookups.
func (s Stats) HitRate() float64 {
	if total := s.Hits + s.Misses; total > 0 {
		return float64(s.Hits) / float64(total)
	}
	return 0
}

// Stats returns the counters and current occupancy.
func (c *Cache[V]) Stats() Stats {
	st := Stats{Hits: c.hits.Load(), Misses: c.misses.Load(), Evictions: c.evictions.Load(), Capacity: c.capacity}
	for _, s := range c.shards {
		s.mu.Lock()
		st.Entries += len(s.m)
		st.Used += s.used
		s.mu.Unlock()
	}
	return st
}
