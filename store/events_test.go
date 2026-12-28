package store

import (
	"context"
	"testing"
	"time"
)

func ctxWithTimeout(d time.Duration) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), d)
}

func nextEvents(t *testing.T, w *Watcher, max int) []Event {
	t.Helper()
	ctx, cancel := ctxWithTimeout(2 * time.Second)
	defer cancel()
	evs, err := w.Next(ctx, max)
	if err != nil {
		t.Fatalf("Next: %v", err)
	}
	return evs
}

func TestWatchFromNowSeesOnlyLaterEvents(t *testing.T) {
	s := newTestStore(t)
	s.put("before", "1")
	w, err := s.Watch(All(), 0)
	if err != nil {
		t.Fatal(err)
	}
	s.put("after", "1")
	evs := nextEvents(t, w, 10)
	if len(evs) != 1 || string(evs[0].Key) != "after" || evs[0].Type != EventPut || evs[0].Rev != 2 {
		t.Fatalf("events = %+v", evs)
	}
}

func TestWatchBlocksUntilAnEventArrives(t *testing.T) {
	s := newTestStore(t)
	w, _ := s.Watch(All(), 0)
	got := make(chan []Event, 1)
	go func() {
		ctx, cancel := ctxWithTimeout(5 * time.Second)
		defer cancel()
		evs, _ := w.Next(ctx, 10)
		got <- evs
	}()
	select {
	case <-got:
		t.Fatal("Next returned with nothing to report")
	case <-time.After(50 * time.Millisecond):
	}
	s.put("k", "v")
	select {
	case evs := <-got:
		if len(evs) != 1 || string(evs[0].Key) != "k" {
			t.Fatalf("events = %+v", evs)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("watcher never woke up")
	}
}

func TestWatchContextCancel(t *testing.T) {
	s := newTestStore(t)
	w, _ := s.Watch(All(), 0)
	ctx, cancel := ctxWithTimeout(30 * time.Millisecond)
	defer cancel()
	if _, err := w.Next(ctx, 10); err != context.DeadlineExceeded {
		t.Fatalf("err = %v", err)
	}
}

func TestWatchFiltersByRange(t *testing.T) {
	s := newTestStore(t)
	w, _ := s.Watch(Prefix([]byte("app/")), 0)
	s.put("other/x", "1")
	s.put("app/a", "1")
	s.put("apple", "1") // shares only part of the prefix
	s.put("app/b", "1")
	var keys []string
	for len(keys) < 2 {
		for _, ev := range nextEvents(t, w, 10) {
			keys = append(keys, string(ev.Key))
		}
	}
	if len(keys) != 2 || keys[0] != "app/a" || keys[1] != "app/b" {
		t.Fatalf("keys = %v", keys)
	}
}

func TestWatchSingleKey(t *testing.T) {
	s := newTestStore(t)
	w, _ := s.Watch(Single([]byte("k")), 0)
	s.put("k2", "x")
	s.put("k", "1")
	s.do(Delete([]byte("k")))
	evs := nextEvents(t, w, 10)
	if evs[0].Type != EventPut {
		t.Fatalf("first event %+v", evs[0])
	}
	if len(evs) == 1 {
		evs = append(evs, nextEvents(t, w, 10)...)
	}
	if len(evs) != 2 || evs[1].Type != EventDelete {
		t.Fatalf("events = %+v", evs)
	}
}

func TestWatchFromRevisionReplaysHistory(t *testing.T) {
	s := newTestStore(t)
	for i := 0; i < 10; i++ {
		s.put(keyf(i), "v")
	}
	w, err := s.Watch(All(), 6)
	if err != nil {
		t.Fatal(err)
	}
	evs := nextEvents(t, w, 100)
	if len(evs) != 5 || evs[0].Rev != 6 || evs[4].Rev != 10 {
		t.Fatalf("replayed %d events starting at rev %d", len(evs), evs[0].Rev)
	}
}

func TestTransactionEventsAreDeliveredTogether(t *testing.T) {
	s := newTestStore(t)
	w, _ := s.Watch(All(), 0)
	s.do(&Command{Kind: CmdTxn, Then: []Mutation{
		{Kind: MutPut, Key: []byte("a"), Value: []byte("1")},
		{Kind: MutPut, Key: []byte("b"), Value: []byte("1")},
		{Kind: MutPut, Key: []byte("c"), Value: []byte("1")},
	}})
	evs := nextEvents(t, w, 1) // asks for one, but a revision is never split
	if len(evs) != 3 {
		t.Fatalf("got %d events of the transaction, want all 3", len(evs))
	}
	for _, ev := range evs {
		if ev.Rev != evs[0].Rev {
			t.Fatal("events of one transaction carry different revisions")
		}
	}
}

func TestWatchHistoryCompaction(t *testing.T) {
	s := openStore(t, t.TempDir(), Options{EventHistory: 5})
	defer s.Close()
	for i := 0; i < 20; i++ {
		s.put(keyf(i), "v")
	}
	if _, err := s.Watch(All(), 3); err != ErrCompacted {
		t.Fatalf("watching compacted history: err = %v", err)
	}
	w, err := s.Watch(All(), 17)
	if err != nil {
		t.Fatal(err)
	}
	if evs := nextEvents(t, w, 100); evs[0].Rev != 17 {
		t.Fatalf("first event rev %d", evs[0].Rev)
	}
}

func TestSlowWatcherIsToldItFellBehind(t *testing.T) {
	s := openStore(t, t.TempDir(), Options{EventHistory: 5})
	defer s.Close()
	w, _ := s.Watch(All(), 0)
	for i := 0; i < 30; i++ {
		s.put(keyf(i), "v")
	}
	ctx, cancel := ctxWithTimeout(time.Second)
	defer cancel()
	if _, err := w.Next(ctx, 10); err != ErrCompacted {
		t.Fatalf("err = %v, want ErrCompacted", err)
	}
}

func TestWatchAfterReopenStartsAtCurrentRevision(t *testing.T) {
	dir := t.TempDir()
	s := openStore(t, dir, Options{})
	for i := 0; i < 5; i++ {
		s.put(keyf(i), "v")
	}
	_ = s.Close()
	s = openStore(t, dir, Options{})
	defer s.Close()
	if _, err := s.Watch(All(), 3); err != ErrCompacted {
		t.Fatalf("history from before the restart should be gone: %v", err)
	}
	w, err := s.Watch(All(), 6)
	if err != nil {
		t.Fatal(err)
	}
	s.put("new", "1")
	if evs := nextEvents(t, w, 10); string(evs[0].Key) != "new" {
		t.Fatalf("events = %+v", evs)
	}
}
