// Package ratelimit implements a token-bucket limiter, plus a keyed variant
// that tracks one bucket per caller (for example per client address).
package ratelimit

import (
	"sort"
	"sync"
	"time"
)

// Limiter is a token bucket: it refills at Rate tokens per second up to Burst.
type Limiter struct {
	mu     sync.Mutex
	rate   float64
	burst  float64
	tokens float64
	last   time.Time
	now    func() time.Time
}

// New returns a limiter that starts full. now may be nil to use time.Now.
func New(rate float64, burst int, now func() time.Time) *Limiter {
	if now == nil {
		now = time.Now
	}
	if burst < 1 {
		burst = 1
	}
	return &Limiter{rate: rate, burst: float64(burst), tokens: float64(burst), last: now(), now: now}
}

func (l *Limiter) refill() {
	t := l.now()
	if d := t.Sub(l.last).Seconds(); d > 0 {
		l.tokens += d * l.rate
		if l.tokens > l.burst {
			l.tokens = l.burst
		}
		l.last = t
	}
}

// Allow takes one token if available.
func (l *Limiter) Allow() bool { return l.AllowN(1) }

// AllowN takes n tokens if available; otherwise it takes none.
func (l *Limiter) AllowN(n int) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.refill()
	if l.tokens >= float64(n) {
		l.tokens -= float64(n)
		return true
	}
	return false
}

// RetryAfter reports how long until n tokens will be available.
func (l *Limiter) RetryAfter(n int) time.Duration {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.refill()
	need := float64(n) - l.tokens
	if need <= 0 || l.rate <= 0 {
		return 0
	}
	return time.Duration(need / l.rate * float64(time.Second))
}

// Keyed keeps one Limiter per key and forgets idle ones.
type Keyed struct {
	mu      sync.Mutex
	rate    float64
	burst   int
	now     func() time.Time
	buckets map[string]*entry
	max     int
}

type entry struct {
	l    *Limiter
	seen time.Time
}

// NewKeyed returns a keyed limiter that remembers at most maxKeys callers.
func NewKeyed(rate float64, burst, maxKeys int, now func() time.Time) *Keyed {
	if now == nil {
		now = time.Now
	}
	if maxKeys < 1 {
		maxKeys = 10000
	}
	return &Keyed{rate: rate, burst: burst, now: now, buckets: map[string]*entry{}, max: maxKeys}
}

// Allow charges one token to key's bucket.
func (k *Keyed) Allow(key string) bool {
	k.mu.Lock()
	e, ok := k.buckets[key]
	if !ok {
		if len(k.buckets) >= k.max {
			k.evictLocked()
		}
		e = &entry{l: New(k.rate, k.burst, k.now)}
		k.buckets[key] = e
	}
	e.seen = k.now()
	l := e.l
	k.mu.Unlock()
	return l.Allow()
}

// evictLocked drops the least recently seen half of the buckets.
func (k *Keyed) evictLocked() {
	type kv struct {
		key  string
		seen time.Time
	}
	all := make([]kv, 0, len(k.buckets))
	for key, e := range k.buckets {
		all = append(all, kv{key, e.seen})
	}
	// Drop everything not newer than the median age.
	times := make([]time.Time, len(all))
	for i, a := range all {
		times[i] = a.seen
	}
	cut := medianTime(times)
	for _, a := range all {
		if !a.seen.After(cut) {
			delete(k.buckets, a.key)
		}
	}
}

func medianTime(ts []time.Time) time.Time {
	sorted := append([]time.Time(nil), ts...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].Before(sorted[j]) })
	return sorted[len(sorted)/2]
}

// Len returns the number of tracked keys.
func (k *Keyed) Len() int {
	k.mu.Lock()
	defer k.mu.Unlock()
	return len(k.buckets)
}
