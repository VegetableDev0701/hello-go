package ratelimit

import (
	"fmt"
	"sync"
	"testing"
	"time"
)

type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *fakeClock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *fakeClock) advance(d time.Duration) {
	c.mu.Lock()
	c.t = c.t.Add(d)
	c.mu.Unlock()
}

func newClock() *fakeClock { return &fakeClock{t: time.Unix(1_700_000_000, 0)} }

func TestBurstThenRefill(t *testing.T) {
	c := newClock()
	l := New(10, 5, c.now) // 10 tokens/s, burst 5
	for i := 0; i < 5; i++ {
		if !l.Allow() {
			t.Fatalf("burst token %d refused", i)
		}
	}
	if l.Allow() {
		t.Fatal("allowed beyond the burst")
	}
	c.advance(300 * time.Millisecond) // +3 tokens
	for i := 0; i < 3; i++ {
		if !l.Allow() {
			t.Fatalf("refilled token %d refused", i)
		}
	}
	if l.Allow() {
		t.Fatal("allowed more than was refilled")
	}
}

func TestRefillIsCappedAtBurst(t *testing.T) {
	c := newClock()
	l := New(100, 3, c.now)
	c.advance(time.Hour)
	n := 0
	for l.Allow() {
		n++
	}
	if n != 3 {
		t.Fatalf("got %d tokens after a long idle, want the burst of 3", n)
	}
}

func TestAllowNIsAllOrNothing(t *testing.T) {
	c := newClock()
	l := New(1, 4, c.now)
	if l.AllowN(5) {
		t.Fatal("AllowN above the burst succeeded")
	}
	if !l.AllowN(4) {
		t.Fatal("AllowN(4) refused at full bucket")
	}
	if l.AllowN(1) {
		t.Fatal("bucket should be empty")
	}
}

func TestRetryAfter(t *testing.T) {
	c := newClock()
	l := New(2, 2, c.now) // 2/s
	l.AllowN(2)
	if d := l.RetryAfter(1); d < 490*time.Millisecond || d > 510*time.Millisecond {
		t.Fatalf("RetryAfter(1) = %v, want ~500ms", d)
	}
	c.advance(time.Second)
	if d := l.RetryAfter(1); d != 0 {
		t.Fatalf("RetryAfter with tokens available = %v", d)
	}
}

func TestBurstClampedToOne(t *testing.T) {
	l := New(1, 0, newClock().now)
	if !l.Allow() {
		t.Fatal("a zero burst should behave as one")
	}
}

func TestKeyedIsolatesCallers(t *testing.T) {
	c := newClock()
	k := NewKeyed(1, 2, 100, c.now)
	if !k.Allow("a") || !k.Allow("a") || k.Allow("a") {
		t.Fatal("caller a should get exactly its burst of 2")
	}
	if !k.Allow("b") {
		t.Fatal("caller b was throttled by caller a")
	}
}

func TestKeyedEvictsOldCallers(t *testing.T) {
	c := newClock()
	k := NewKeyed(1, 1, 8, c.now)
	for i := 0; i < 8; i++ {
		k.Allow(fmt.Sprint("old-", i))
		c.advance(time.Second)
	}
	if k.Len() != 8 {
		t.Fatalf("len = %d", k.Len())
	}
	k.Allow("new") // the table is full: the older half is dropped
	if k.Len() > 5 {
		t.Fatalf("len = %d after eviction", k.Len())
	}
	// The newest callers survive; the oldest are forgotten and start fresh.
	k.mu.Lock()
	_, keptNewest := k.buckets["old-7"]
	_, keptOldest := k.buckets["old-0"]
	k.mu.Unlock()
	if !keptNewest || keptOldest {
		t.Fatalf("eviction kept the wrong callers: newest=%v oldest=%v", keptNewest, keptOldest)
	}
}

func TestConcurrentAllow(t *testing.T) {
	c := newClock() // frozen: no refill
	l := New(0, 1000, c.now)
	var wg sync.WaitGroup
	var mu sync.Mutex
	granted := 0
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 200; j++ {
				if l.Allow() {
					mu.Lock()
					granted++
					mu.Unlock()
				}
			}
		}()
	}
	wg.Wait()
	if granted != 1000 {
		t.Fatalf("granted %d tokens from a bucket of 1000", granted)
	}
}
