package lsm

import (
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
)

func TestConcurrentWritersAndReaders(t *testing.T) {
	db := openDB(t, t.TempDir(), smallOpts())
	defer db.Close()

	const writers, perWriter = 6, 400
	var wg sync.WaitGroup
	var stop atomic.Bool
	var readErrs atomic.Int64

	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < perWriter; i++ {
				k := fmt.Sprintf("w%d-%05d", w, i)
				if err := db.Put([]byte(k), []byte("v-"+k)); err != nil {
					t.Errorf("Put(%s): %v", k, err)
					return
				}
			}
		}(w)
	}

	var readers sync.WaitGroup
	for r := 0; r < 3; r++ {
		readers.Add(1)
		go func(r int) {
			defer readers.Done()
			for !stop.Load() {
				w, i := r%writers, (r*131)%perWriter
				k := fmt.Sprintf("w%d-%05d", w, i)
				v, err := db.Get([]byte(k))
				if err == nil && string(v) != "v-"+k {
					readErrs.Add(1)
				}
				if err != nil && err != ErrNotFound {
					readErrs.Add(1)
				}
				it, err := db.NewIterator(nil, nil)
				if err != nil {
					readErrs.Add(1)
					continue
				}
				var prev []byte
				for n := 0; it.Next() && n < 200; n++ {
					key := append([]byte(nil), it.Entry().Key...)
					if prev != nil && string(key) <= string(prev) {
						readErrs.Add(1)
					}
					prev = key
				}
				it.Close()
			}
		}(r)
	}
	wg.Wait()
	stop.Store(true)
	readers.Wait()
	if n := readErrs.Load(); n != 0 {
		t.Fatalf("%d read errors", n)
	}
	for w := 0; w < writers; w++ {
		for i := 0; i < perWriter; i++ {
			k := fmt.Sprintf("w%d-%05d", w, i)
			if got := mustGet(t, db, k); got != "v-"+k {
				t.Fatalf("%s = %q", k, got)
			}
		}
	}
}

func TestConcurrentIteratorsDuringCompaction(t *testing.T) {
	db := openDB(t, t.TempDir(), smallOpts())
	defer db.Close()
	for i := 0; i < 600; i++ {
		mustPut(t, db, keyN(i), valN(i, 0))
	}
	var wg sync.WaitGroup
	for r := 0; r < 4; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for pass := 0; pass < 20; pass++ {
				entries, err := db.Scan(nil, nil, 0)
				if err != nil {
					t.Errorf("scan: %v", err)
					return
				}
				if len(entries) != 600 {
					t.Errorf("scan saw %d entries", len(entries))
					return
				}
			}
		}()
	}
	for gen := 1; gen <= 3; gen++ {
		for i := 0; i < 600; i++ {
			mustPut(t, db, keyN(i), valN(i, gen))
		}
	}
	if err := db.CompactAll(); err != nil {
		t.Fatal(err)
	}
	wg.Wait()
}

func TestCloseWhileBackgroundWorkRuns(t *testing.T) {
	for round := 0; round < 5; round++ {
		dir := t.TempDir()
		db := openDB(t, dir, smallOpts())
		for i := 0; i < 700; i++ {
			mustPut(t, db, keyN(i), valN(i, round))
		}
		if err := db.Close(); err != nil {
			t.Fatalf("round %d: %v", round, err)
		}
		db = openDB(t, dir, smallOpts())
		for i := 0; i < 700; i += 11 {
			if got := mustGet(t, db, keyN(i)); got != valN(i, round) {
				t.Fatalf("round %d key %d = %q", round, i, got)
			}
		}
		_ = db.Close()
	}
}
