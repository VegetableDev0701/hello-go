package lsm

import (
	"testing"
)

func TestL0CompactionTriggers(t *testing.T) {
	db := openDB(t, t.TempDir(), smallOpts())
	defer db.Close()
	for i := 0; i < 1500; i++ {
		mustPut(t, db, keyN(i), valN(i, 0))
	}
	waitFor(t, "compactions", func() bool { return db.Stats().Compactions > 0 })
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "level 0 to drain", func() bool { return db.Stats().LevelFiles[0] < smallOpts().L0CompactionTrigger })
	for i := 0; i < 1500; i += 3 {
		if got := mustGet(t, db, keyN(i)); got != valN(i, 0) {
			t.Fatalf("key %d = %q", i, got)
		}
	}
}

func TestCompactAllPushesToBottom(t *testing.T) {
	db := openDB(t, t.TempDir(), smallOpts())
	defer db.Close()
	for i := 0; i < 800; i++ {
		mustPut(t, db, keyN(i), valN(i, 0))
	}
	if err := db.CompactAll(); err != nil {
		t.Fatal(err)
	}
	st := db.Stats()
	total := 0
	for l, n := range st.LevelFiles {
		if l < len(st.LevelFiles)-1 && n != 0 {
			t.Fatalf("level %d still has %d files: %+v", l, n, st.LevelFiles)
		}
		total += n
	}
	if total == 0 || st.LevelFiles[len(st.LevelFiles)-1] != total {
		t.Fatalf("tables not all at the bottom: %+v", st.LevelFiles)
	}
	for i := 0; i < 800; i++ {
		if got := mustGet(t, db, keyN(i)); got != valN(i, 0) {
			t.Fatalf("key %d = %q", i, got)
		}
	}
}

func TestCompactionDropsTombstonesAndShadowedValues(t *testing.T) {
	opts := smallOpts()
	opts.DisableAutoCompaction = true
	db := openDB(t, t.TempDir(), opts)
	defer db.Close()
	const n = 500
	for gen := 0; gen < 3; gen++ {
		for i := 0; i < n; i++ {
			mustPut(t, db, keyN(i), valN(i, gen))
		}
		if err := db.Flush(); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < n; i += 2 {
		if err := db.Delete([]byte(keyN(i))); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.CompactAll(); err != nil {
		t.Fatal(err)
	}
	var entries uint64
	db.mu.Lock()
	for _, tbl := range db.cur.levels[6] {
		entries += tbl.meta.Entries
	}
	db.mu.Unlock()
	if entries != n/2 {
		t.Fatalf("bottom level holds %d entries, want %d (tombstones and old versions should be gone)", entries, n/2)
	}
	for i := 0; i < n; i++ {
		if i%2 == 0 {
			expectMissing(t, db, keyN(i))
		} else if got := mustGet(t, db, keyN(i)); got != valN(i, 2) {
			t.Fatalf("key %d = %q, want generation 2", i, got)
		}
	}
}

func TestTombstoneKeptWhileOlderDataExistsBelow(t *testing.T) {
	opts := smallOpts()
	opts.DisableAutoCompaction = true
	db := openDB(t, t.TempDir(), opts)
	defer db.Close()
	mustPut(t, db, "victim", "old")
	for i := 0; i < 50; i++ {
		mustPut(t, db, keyN(i), valN(i, 0))
	}
	if err := db.CompactAll(); err != nil { // everything now at level 6
		t.Fatal(err)
	}
	if err := db.Delete([]byte("victim")); err != nil {
		t.Fatal(err)
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	// A second level-0 table makes the compaction a real merge, not a trivial move.
	mustPut(t, db, "zz-other", "x")
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	if got := db.Stats().LevelFiles[0]; got != 2 {
		t.Fatalf("level 0 has %d tables, want 2", got)
	}
	// Compact only level 0 into level 1: older data for "victim" lives at level 6,
	// so the tombstone must survive or the old value would reappear.
	db.mu.Lock()
	db.compacting = true
	c := db.setupCompactionLocked(0, true)
	db.mu.Unlock()
	if err := db.runCompaction(c); err != nil {
		t.Fatal(err)
	}
	db.mu.Lock()
	db.compacting = false
	db.mu.Unlock()
	expectMissing(t, db, "victim")
}

func TestTrivialMove(t *testing.T) {
	opts := smallOpts()
	opts.DisableAutoCompaction = true
	db := openDB(t, t.TempDir(), opts)
	defer db.Close()
	for i := 0; i < 20; i++ {
		mustPut(t, db, keyN(i), valN(i, 0))
	}
	if err := db.CompactAll(); err != nil {
		t.Fatal(err)
	}
	st := db.Stats()
	if st.TrivialMoves == 0 {
		t.Fatalf("expected trivial moves, got %+v", st)
	}
	for i := 0; i < 20; i++ {
		if got := mustGet(t, db, keyN(i)); got != valN(i, 0) {
			t.Fatalf("key %d = %q", i, got)
		}
	}
}

func TestObsoleteTablesAreDeleted(t *testing.T) {
	dir := t.TempDir()
	opts := smallOpts()
	opts.DisableAutoCompaction = true
	db := openDB(t, dir, opts)
	defer db.Close()
	for gen := 0; gen < 4; gen++ {
		for i := 0; i < 100; i++ {
			mustPut(t, db, keyN(i), valN(i, gen))
		}
		_ = db.Flush()
	}
	before := countTables(t, dir)
	if before < 4 {
		t.Fatalf("only %d tables before compaction", before)
	}
	if err := db.CompactAll(); err != nil {
		t.Fatal(err)
	}
	st := db.Stats()
	live := 0
	for _, n := range st.LevelFiles {
		live += n
	}
	if got := countTables(t, dir); got != live {
		t.Fatalf("%d files on disk, %d live tables", got, live)
	}
}

func TestIteratorPinsTablesAcrossCompaction(t *testing.T) {
	opts := smallOpts()
	opts.DisableAutoCompaction = true
	db := openDB(t, t.TempDir(), opts)
	defer db.Close()
	for i := 0; i < 200; i++ {
		mustPut(t, db, keyN(i), valN(i, 0))
	}
	_ = db.Flush()
	it, err := db.NewIterator(nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	// Compaction rewrites and deletes the tables the iterator is reading.
	if err := db.CompactAll(); err != nil {
		t.Fatal(err)
	}
	n := 0
	for it.Next() {
		if string(it.Entry().Key) != keyN(n) {
			t.Fatalf("entry %d = %q", n, it.Entry().Key)
		}
		n++
	}
	if it.Err() != nil || n != 200 {
		t.Fatalf("scanned %d, err %v", n, it.Err())
	}
	_ = it.Close()
}

func TestReopenAfterCompaction(t *testing.T) {
	dir := t.TempDir()
	opts := smallOpts()
	db := openDB(t, dir, opts)
	for gen := 0; gen < 3; gen++ {
		for i := 0; i < 400; i++ {
			mustPut(t, db, keyN(i), valN(i, gen))
		}
	}
	if err := db.CompactAll(); err != nil {
		t.Fatal(err)
	}
	_ = db.Close()
	db = openDB(t, dir, opts)
	defer db.Close()
	for i := 0; i < 400; i++ {
		if got := mustGet(t, db, keyN(i)); got != valN(i, 2) {
			t.Fatalf("key %d = %q", i, got)
		}
	}
}

func TestCompactionCountersAndManifestCompaction(t *testing.T) {
	db := openDB(t, t.TempDir(), smallOpts())
	defer db.Close()
	for round := 0; round < 6; round++ {
		for i := 0; i < 600; i++ {
			mustPut(t, db, keyN(i), valN(i, round))
		}
	}
	if err := db.CompactAll(); err != nil {
		t.Fatal(err)
	}
	if st := db.Stats(); st.Compactions < 3 || st.Flushes < 6 {
		t.Fatalf("stats too low: %+v", st)
	}
}

func countTables(t *testing.T, dir string) int {
	t.Helper()
	return countFiles(t, dir+"/tables", ".sst")
}
