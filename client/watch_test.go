package client

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/VegetableDev0701/hello-go/internal/testcluster"
)

func nextWatch(t *testing.T, ch <-chan WatchResponse) WatchResponse {
	t.Helper()
	select {
	case r, ok := <-ch:
		if !ok {
			t.Fatal("watch channel closed")
		}
		return r
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for a watch event")
	}
	return WatchResponse{}
}

func TestWatchDeliversEventsInOrder(t *testing.T) {
	cl := newClient(t, testcluster.New(t, testcluster.Options{}), nil)
	ctx, cancel := context.WithCancel(ctxT(t))
	defer cancel()
	ch := cl.Watch(ctx, WatchOptions{Prefix: []byte("w/")})
	time.Sleep(100 * time.Millisecond) // let the stream attach
	cl.Put(ctx, []byte("other"), []byte("x"))
	cl.Put(ctx, []byte("w/a"), []byte("1"))
	cl.Put(ctx, []byte("w/b"), []byte("2"))
	cl.Delete(ctx, []byte("w/a"))

	want := []struct{ typ, key string }{{EventPut, "w/a"}, {EventPut, "w/b"}, {EventDelete, "w/a"}}
	var last uint64
	for i, w := range want {
		r := nextWatch(t, ch)
		if r.Err != nil || r.Event.Type != w.typ || string(r.Event.Key) != w.key {
			t.Fatalf("event %d = %+v, want %v", i, r, w)
		}
		if r.Event.Revision <= last {
			t.Fatalf("revisions not increasing: %d after %d", r.Event.Revision, last)
		}
		last = r.Event.Revision
	}
	cancel()
	for range ch { // the channel closes after cancellation
	}
}

func TestWatchFromRevisionReplays(t *testing.T) {
	cl := newClient(t, testcluster.New(t, testcluster.Options{}), nil)
	ctx := ctxT(t)
	first, _ := cl.Put(ctx, []byte("k"), []byte("v1"))
	cl.Put(ctx, []byte("k"), []byte("v2"))
	cl.Put(ctx, []byte("k"), []byte("v3"))
	wctx, cancel := context.WithCancel(ctx)
	defer cancel()
	ch := cl.Watch(wctx, WatchOptions{Key: []byte("k"), FromRevision: first.Revision})
	for _, want := range []string{"v1", "v2", "v3"} {
		if r := nextWatch(t, ch); r.Err != nil || string(r.Event.Value) != want {
			t.Fatalf("replay got %+v, want %s", r, want)
		}
	}
}

func TestWatchSeesTTLExpiry(t *testing.T) {
	cl := newClient(t, testcluster.New(t, testcluster.Options{}), nil)
	ctx, cancel := context.WithCancel(ctxT(t))
	defer cancel()
	ch := cl.Watch(ctx, WatchOptions{Key: []byte("lease")})
	time.Sleep(100 * time.Millisecond)
	cl.Put(ctx, []byte("lease"), []byte("v"), WithTTL(100*time.Millisecond))
	if r := nextWatch(t, ch); r.Event.Type != EventPut {
		t.Fatalf("first: %+v", r)
	}
	if r := nextWatch(t, ch); r.Event.Type != EventExpire {
		t.Fatalf("second: %+v, want an expire event", r)
	}
}

// Killing the node that serves the stream must not lose or repeat events: the
// client reconnects elsewhere and resumes after the last revision it delivered.
func TestWatchResumesAfterTheServingNodeDies(t *testing.T) {
	c := testcluster.New(t, testcluster.Options{})
	follower := c.Follower()
	watcher := newClient(t, c, func(cfg *Config) {
		cfg.Endpoints = []string{follower.Addr, c.Endpoints()[0], c.Endpoints()[1], c.Endpoints()[2]}
	})
	writer := newClient(t, c, nil)
	ctx, cancel := context.WithCancel(ctxT(t))
	defer cancel()
	ch := watcher.Watch(ctx, WatchOptions{Prefix: []byte("seq/")})
	time.Sleep(150 * time.Millisecond)

	const total = 30
	for i := 0; i < 10; i++ {
		writer.Put(ctx, []byte(fmt.Sprintf("seq/%03d", i)), []byte("v"))
	}
	seen := 0
	for seen < 10 {
		r := nextWatch(t, ch)
		if r.Err != nil || string(r.Event.Key) != fmt.Sprintf("seq/%03d", seen) {
			t.Fatalf("event %d: %+v", seen, r)
		}
		seen++
	}
	c.Kill(follower.ID) // the stream's server disappears
	for i := 10; i < total; i++ {
		if _, err := writer.Put(ctx, []byte(fmt.Sprintf("seq/%03d", i)), []byte("v")); err != nil {
			t.Fatal(err)
		}
	}
	for seen < total {
		r := nextWatch(t, ch)
		if r.Err != nil {
			t.Fatalf("watch failed after reconnect: %v", r.Err)
		}
		if string(r.Event.Key) != fmt.Sprintf("seq/%03d", seen) {
			t.Fatalf("after the node died, event %d was %s: an event was lost or repeated", seen, r.Event.Key)
		}
		seen++
	}
}

func TestWatchFromCompactedHistoryReportsAnError(t *testing.T) {
	c := testcluster.New(t, testcluster.Options{})
	cl := newClient(t, c, nil)
	ctx, cancel := context.WithCancel(ctxT(t))
	defer cancel()
	// Revision numbers below the node's retained history cannot be replayed.
	// Restart a node so its history starts at its applied index.
	for i := 0; i < 5; i++ {
		cl.Put(ctx, keyN(i), []byte("v"))
	}
	f := c.Follower()
	c.Kill(f.ID)
	c.Restart(f.ID)
	fc := newClient(t, c, func(cfg *Config) { cfg.Endpoints = []string{f.Addr}; cfg.MaxAttempts = 3 })
	waitFor(t, "the restarted node to be serving", func() bool {
		_, err := fc.Get(ctx, keyN(0), Serializable())
		return err == nil
	})
	ch := fc.Watch(ctx, WatchOptions{Prefix: []byte("key-"), FromRevision: 1})
	r := nextWatch(t, ch)
	if !errors.Is(r.Err, ErrCompacted) {
		t.Fatalf("got %+v, want ErrCompacted", r)
	}
	if _, open := <-ch; open {
		t.Fatal("channel still open after a terminal error")
	}
}
