package store

import (
	"testing"
	"time"

	"github.com/VegetableDev0701/hello-go/lsm"
)

func putTTL(s *testStore, k, v string, ttl time.Duration) *Response {
	s.t.Helper()
	return s.do(Put([]byte(k), []byte(v), ttl.Nanoseconds()))
}

func sweep(s *testStore) *Response {
	s.t.Helper()
	return s.do(&Command{Kind: CmdSweep})
}

func TestTTLHidesExpiredKeysBeforeSweep(t *testing.T) {
	s := newTestStore(t)
	s.advance(time.Second)
	putTTL(s, "lease", "v", 10*time.Second)
	putTTL(s, "forever", "v", 0)
	s.advance(9 * time.Second)
	s.put("tick", "1") // moves the logical clock
	s.mustGet("lease")
	s.advance(2 * time.Second)
	s.put("tick", "2")
	s.missing("lease")
	s.mustGet("forever")
	if got := s.keys(All()); len(got) != 2 || got[0] != "forever" || got[1] != "tick" {
		t.Fatalf("range shows expired keys: %v", got)
	}
}

func TestSweepRemovesExpiredKeysAndEmitsEvents(t *testing.T) {
	s := newTestStore(t)
	s.advance(time.Second)
	w, err := s.Watch(All(), 0)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 5; i++ {
		putTTL(s, keyf(i), "v", 5*time.Second)
	}
	putTTL(s, "stays", "v", time.Hour)
	s.advance(10 * time.Second)
	r := sweep(s)
	if r.Swept != 5 {
		t.Fatalf("swept %d, want 5", r.Swept)
	}
	if got := s.keys(All()); len(got) != 1 || got[0] != "stays" {
		t.Fatalf("keys after sweep: %v", got)
	}
	// Physically gone: the data space no longer holds them.
	s.mu.RLock()
	for i := 0; i < 5; i++ {
		if _, err := s.db.Get(dataKey([]byte(keyf(i)))); err == nil {
			t.Errorf("%s still stored after sweep", keyf(i))
		}
	}
	s.mu.RUnlock()

	ctx, cancel := ctxWithTimeout(2 * time.Second)
	defer cancel()
	var expired int
	for expired < 5 {
		evs, err := w.Next(ctx, 100)
		if err != nil {
			t.Fatal(err)
		}
		for _, ev := range evs {
			if ev.Type == EventExpire {
				expired++
			}
		}
	}
}

func TestSweepIsBounded(t *testing.T) {
	dir := t.TempDir()
	s := openStore(t, dir, Options{SweepBatch: 10})
	defer s.Close()
	s.advance(time.Second)
	for i := 0; i < 25; i++ {
		putTTL(s, keyf(i), "v", time.Second)
	}
	s.advance(5 * time.Second)
	total := uint64(0)
	rounds := 0
	for total < 25 && rounds < 10 {
		r := sweep(s)
		if r.Swept > 10 {
			t.Fatalf("one sweep removed %d keys, limit is 10", r.Swept)
		}
		total += r.Swept
		rounds++
	}
	if total != 25 || rounds != 3 {
		t.Fatalf("total=%d rounds=%d", total, rounds)
	}
}

func expiryIndexEntries(s *testStore) int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	it, err := s.db.NewIterator([]byte{spaceExpiry}, prefixEnd(spaceExpiry))
	if err != nil {
		s.t.Fatal(err)
	}
	defer it.Close()
	n := 0
	for it.Next() {
		n++
	}
	return n
}

func TestOverwritingClearsOldExpiry(t *testing.T) {
	s := newTestStore(t)
	s.advance(time.Second)
	putTTL(s, "k", "v1", 365*24*time.Hour)
	if n := expiryIndexEntries(s); n != 1 {
		t.Fatalf("%d index entries after a TTL put, want 1", n)
	}
	s.put("k", "v2") // no TTL: the key lives forever
	// The old deadline is a year away; its index entry must not wait that long
	// to disappear.
	if n := expiryIndexEntries(s); n != 0 {
		t.Fatalf("%d stale expiry index entries linger after overwrite", n)
	}
	s.advance(400 * 24 * time.Hour)
	sweep(s)
	if got := string(s.mustGet("k").Value); got != "v2" {
		t.Fatalf("k = %q", got)
	}
}

func TestDeleteClearsExpiryIndexImmediately(t *testing.T) {
	s := newTestStore(t)
	s.advance(time.Second)
	putTTL(s, "k", "v", time.Hour)
	s.do(Delete([]byte("k")))
	if n := expiryIndexEntries(s); n != 0 {
		t.Fatalf("%d index entries after delete", n)
	}
	putTTL(s, "a", "v", time.Hour)
	putTTL(s, "b", "v", time.Hour)
	s.do(DeleteRange([]byte("a"), nil))
	if n := expiryIndexEntries(s); n != 0 {
		t.Fatalf("%d index entries after range delete", n)
	}
}

func TestExtendingTTLSurvivesTheOldDeadline(t *testing.T) {
	s := newTestStore(t)
	s.advance(time.Second)
	putTTL(s, "k", "v", 5*time.Second)
	s.advance(3 * time.Second)
	putTTL(s, "k", "v", 10*time.Second) // deadline moves to +13s
	s.advance(4 * time.Second)          // now +7s: past the first deadline
	if r := sweep(s); r.Swept != 0 {
		t.Fatalf("sweep removed %d live keys", r.Swept)
	}
	s.mustGet("k")
	s.advance(10 * time.Second)
	if r := sweep(s); r.Swept != 1 {
		t.Fatalf("second sweep removed %d", r.Swept)
	}
	s.missing("k")
}

func TestWritingOverExpiredKeyStartsNewIncarnation(t *testing.T) {
	s := newTestStore(t)
	s.advance(time.Second)
	putTTL(s, "k", "old", time.Second) // rev 1
	s.advance(5 * time.Second)
	s.put("tick", "1")
	r := s.put("k", "new") // key was expired but never swept
	if r.Results[0].HadPrev {
		t.Fatal("an expired value was reported as the previous value")
	}
	if kv := s.mustGet("k"); kv.CreateRev != r.Revision {
		t.Fatalf("create rev %d, want %d (new incarnation)", kv.CreateRev, r.Revision)
	}
	sweep(s)
	s.mustGet("k") // the stale index entry must not delete the new value
}

func TestDeletingTTLKeyRemovesIndexEntry(t *testing.T) {
	s := newTestStore(t)
	s.advance(time.Second)
	putTTL(s, "k", "v", 5*time.Second)
	s.do(Delete([]byte("k")))
	s.put("k", "again")
	s.advance(30 * time.Second)
	sweep(s)
	s.mustGet("k")
}

func TestClockOnlyMovesForward(t *testing.T) {
	s := newTestStore(t)
	s.now = 100
	s.put("a", "1")
	s.now = 50 // a proposer with a slow clock
	s.put("b", "1")
	if s.Clock() != 100 {
		t.Fatalf("clock moved backwards to %d", s.Clock())
	}
}

func TestExpiredKeyHiddenFromCompares(t *testing.T) {
	s := newTestStore(t)
	s.advance(time.Second)
	putTTL(s, "lock", "owner", 2*time.Second)
	s.advance(5 * time.Second)
	s.put("tick", "1")
	// The lock lapsed, so create-if-absent must succeed.
	if r := s.do(CompareAndSwap([]byte("lock"), nil, []byte("new-owner"), false)); !r.Succeeded {
		t.Fatal("could not take a lapsed lock")
	}
}

// A stray index entry (from a bug or damage) must never delete a live value:
// sweep only removes a key whose stored deadline matches the index entry.
func TestSweepNeverDeletesLiveKeyBecauseOfStaleIndexEntry(t *testing.T) {
	s := newTestStore(t)
	s.advance(time.Second)
	putTTL(s, "k", "v", time.Hour)
	stale := expiryKey(s.now+int64(time.Second), []byte("k")) // earlier than k's real deadline
	s.mu.Lock()
	var b lsm.Batch
	b.Put(stale, nil)
	if err := s.db.Write(&b); err != nil {
		t.Fatal(err)
	}
	s.mu.Unlock()
	s.advance(10 * time.Second)
	sweep(s)
	s.mustGet("k")
	if n := expiryIndexEntries(s); n != 1 {
		t.Fatalf("%d index entries after sweep, want only the real one", n)
	}
}
