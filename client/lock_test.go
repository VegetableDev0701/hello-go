package client

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/VegetableDev0701/hello-go/internal/testcluster"
)

func TestMutexExcludesConcurrentHolders(t *testing.T) {
	cl := newClient(t, testcluster.New(t, testcluster.Options{}), nil)
	ctx := ctxT(t)
	var inside, maxInside atomic.Int64
	var order []int
	var mu sync.Mutex
	var wg sync.WaitGroup
	for w := 0; w < 5; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			m := cl.NewMutex("shared", 2*time.Second)
			if err := m.Lock(ctx); err != nil {
				t.Error(err)
				return
			}
			n := inside.Add(1)
			for {
				old := maxInside.Load()
				if n <= old || maxInside.CompareAndSwap(old, n) {
					break
				}
			}
			time.Sleep(30 * time.Millisecond)
			mu.Lock()
			order = append(order, w)
			mu.Unlock()
			inside.Add(-1)
			if err := m.Unlock(ctx); err != nil {
				t.Error(err)
			}
		}(w)
	}
	wg.Wait()
	if maxInside.Load() != 1 {
		t.Fatalf("%d holders were inside the critical section at once", maxInside.Load())
	}
	if len(order) != 5 {
		t.Fatalf("only %d of 5 holders ran", len(order))
	}
}

func TestMutexFencingTokensIncrease(t *testing.T) {
	cl := newClient(t, testcluster.New(t, testcluster.Options{}), nil)
	ctx := ctxT(t)
	var prev uint64
	for i := 0; i < 4; i++ {
		m := cl.NewMutex("fence", time.Second)
		if err := m.Lock(ctx); err != nil {
			t.Fatal(err)
		}
		if tok := m.Revision(); tok <= prev {
			t.Fatalf("token %d did not increase past %d", tok, prev)
		} else {
			prev = tok
		}
		if err := m.Unlock(ctx); err != nil {
			t.Fatal(err)
		}
	}
}

func TestTryLock(t *testing.T) {
	cl := newClient(t, testcluster.New(t, testcluster.Options{}), nil)
	ctx := ctxT(t)
	a, b := cl.NewMutex("try", time.Second), cl.NewMutex("try", time.Second)
	if ok, err := a.TryLock(ctx); !ok || err != nil {
		t.Fatalf("first TryLock: %v %v", ok, err)
	}
	if ok, err := b.TryLock(ctx); ok || err != nil {
		t.Fatalf("second TryLock: %v %v", ok, err)
	}
	if err := a.Unlock(ctx); err != nil {
		t.Fatal(err)
	}
	if ok, _ := b.TryLock(ctx); !ok {
		t.Fatal("lock not available after release")
	}
	b.Unlock(ctx)
}

func TestMutexLeaseIsRenewedWhileHeld(t *testing.T) {
	cl := newClient(t, testcluster.New(t, testcluster.Options{}), nil)
	ctx := ctxT(t)
	m := cl.NewMutex("renew", 450*time.Millisecond)
	if err := m.Lock(ctx); err != nil {
		t.Fatal(err)
	}
	// Hold it for several lease lengths; a rival must never get in.
	rival := cl.NewMutex("renew", 450*time.Millisecond)
	deadline := time.Now().Add(1500 * time.Millisecond)
	for time.Now().Before(deadline) {
		if ok, _ := rival.TryLock(ctx); ok {
			t.Fatal("a rival acquired a lock whose holder was alive")
		}
		time.Sleep(50 * time.Millisecond)
	}
	select {
	case <-m.Lost():
		t.Fatal("the holder reported its lease lost")
	default:
	}
	if err := m.Unlock(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestMutexExpiresWhenTheHolderVanishes(t *testing.T) {
	cl := newClient(t, testcluster.New(t, testcluster.Options{}), nil)
	ctx := ctxT(t)
	dead := cl.NewMutex("crash", 400*time.Millisecond)
	if err := dead.Lock(ctx); err != nil {
		t.Fatal(err)
	}
	// Simulate a crashed holder: stop its renewals without releasing.
	dead.mu.Lock()
	close(dead.stop)
	dead.mu.Unlock()
	<-dead.done

	next := cl.NewMutex("crash", 400*time.Millisecond)
	lctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	start := time.Now()
	if err := next.Lock(lctx); err != nil {
		t.Fatalf("the lock never became available: %v", err)
	}
	if took := time.Since(start); took < 200*time.Millisecond {
		t.Fatalf("lock was granted after only %v: the old lease was ignored", took)
	}
	next.Unlock(ctx)
}

func TestMutexLockHonoursContext(t *testing.T) {
	cl := newClient(t, testcluster.New(t, testcluster.Options{}), nil)
	ctx := ctxT(t)
	holder := cl.NewMutex("busy", 2*time.Second)
	if err := holder.Lock(ctx); err != nil {
		t.Fatal(err)
	}
	defer holder.Unlock(ctx)
	short, cancel := context.WithTimeout(ctx, 300*time.Millisecond)
	defer cancel()
	if err := cl.NewMutex("busy", time.Second).Lock(short); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v", err)
	}
}

func TestMutexMisuse(t *testing.T) {
	cl := newClient(t, testcluster.New(t, testcluster.Options{}), nil)
	ctx := ctxT(t)
	m := cl.NewMutex("misuse", time.Second)
	if err := m.Unlock(ctx); err == nil {
		t.Fatal("unlocking an unheld mutex succeeded")
	}
	if err := m.Lock(ctx); err != nil {
		t.Fatal(err)
	}
	if err := m.Lock(ctx); err == nil {
		t.Fatal("locking twice through one handle succeeded")
	}
	if err := m.Unlock(ctx); err != nil {
		t.Fatal(err)
	}
	if m.String() == "" {
		t.Fatal("empty String")
	}
}

func TestUnlockDoesNotReleaseSomeoneElsesLock(t *testing.T) {
	cl := newClient(t, testcluster.New(t, testcluster.Options{}), nil)
	ctx := ctxT(t)
	old := cl.NewMutex("steal", 300*time.Millisecond)
	if err := old.Lock(ctx); err != nil {
		t.Fatal(err)
	}
	old.mu.Lock()
	close(old.stop) // renewals stop; the lease will lapse
	old.mu.Unlock()
	<-old.done
	newer := cl.NewMutex("steal", 5*time.Second)
	lctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := newer.Lock(lctx); err != nil {
		t.Fatal(err)
	}
	// The stale holder now wakes up and "unlocks": it must not delete the new
	// owner's lock.
	old.mu.Lock()
	old.held = true
	old.stop, old.done, old.lost = make(chan struct{}), make(chan struct{}), make(chan struct{})
	close(old.done)
	old.mu.Unlock()
	if err := old.Unlock(ctx); err != nil {
		t.Fatalf("stale Unlock: %v", err)
	}
	if ok, _ := cl.NewMutex("steal", time.Second).TryLock(ctx); ok {
		t.Fatal("a stale unlock freed the new owner's lock")
	}
	newer.Unlock(ctx)
}
