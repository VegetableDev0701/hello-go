package lsm

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

func TestFlushCreatesLevelZeroTable(t *testing.T) {
	opts := smallOpts()
	opts.DisableAutoCompaction = true
	db := openDB(t, t.TempDir(), opts)
	defer db.Close()
	for i := 0; i < 20; i++ {
		mustPut(t, db, keyN(i), valN(i, 0))
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	st := db.Stats()
	if st.LevelFiles[0] != 1 || st.Flushes != 1 || st.MemBytes != 0 {
		t.Fatalf("after Flush: %+v", st)
	}
	for i := 0; i < 20; i++ {
		if got := mustGet(t, db, keyN(i)); got != valN(i, 0) {
			t.Fatalf("key %d = %q", i, got)
		}
	}
}

func TestFlushOfEmptyMemtableIsNoop(t *testing.T) {
	db := openDB(t, t.TempDir(), smallOpts())
	defer db.Close()
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	if db.Stats().Flushes != 0 {
		t.Fatal("flushed an empty memtable")
	}
}

func TestAutomaticFlushOnSize(t *testing.T) {
	opts := smallOpts()
	opts.DisableAutoCompaction = true
	db := openDB(t, t.TempDir(), opts)
	defer db.Close()
	for i := 0; i < 400; i++ {
		mustPut(t, db, keyN(i), valN(i, 0))
	}
	waitFor(t, "background flushes", func() bool { return db.Stats().Flushes >= 3 })
	for i := 0; i < 400; i += 7 {
		if got := mustGet(t, db, keyN(i)); got != valN(i, 0) {
			t.Fatalf("key %d = %q", i, got)
		}
	}
}

func TestReopenAfterFlushReadsTables(t *testing.T) {
	dir := t.TempDir()
	opts := smallOpts()
	db := openDB(t, dir, opts)
	for i := 0; i < 300; i++ {
		mustPut(t, db, keyN(i), valN(i, 0))
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	_ = db.Close()

	db = openDB(t, dir, opts)
	defer db.Close()
	for i := 0; i < 300; i++ {
		if got := mustGet(t, db, keyN(i)); got != valN(i, 0) {
			t.Fatalf("key %d = %q after reopen", i, got)
		}
	}
}

func TestWALTruncatedAfterFlush(t *testing.T) {
	dir := t.TempDir()
	opts := smallOpts()
	opts.DisableAutoCompaction = true
	db := openDB(t, dir, opts)
	defer db.Close()
	for i := 0; i < 300; i++ {
		mustPut(t, db, keyN(i), valN(i, 0))
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	entries, _ := os.ReadDir(filepath.Join(dir, "wal"))
	if len(entries) > 2 {
		t.Fatalf("%d wal segments left after flush", len(entries))
	}
}

func TestUnflushedDataSurvivesCrashWithoutClose(t *testing.T) {
	// Simulate a crash: copy the directory while the DB is still open and
	// recover from the copy.
	dir := t.TempDir()
	opts := smallOpts()
	opts.SyncWrites = true
	db := openDB(t, dir, opts)
	defer db.Close()
	for i := 0; i < 100; i++ {
		mustPut(t, db, keyN(i), valN(i, 0))
	}
	crashed := t.TempDir()
	copyTree(t, dir, crashed)

	db2 := openDB(t, crashed, opts)
	defer db2.Close()
	for i := 0; i < 100; i++ {
		if got := mustGet(t, db2, keyN(i)); got != valN(i, 0) {
			t.Fatalf("key %d = %q after crash recovery", i, got)
		}
	}
}

func TestOrphanTableRemovedOnOpen(t *testing.T) {
	dir := t.TempDir()
	db := openDB(t, dir, smallOpts())
	mustPut(t, db, "k", "v")
	_ = db.Close()
	orphan := filepath.Join(dir, "tables", tableFileName(9999))
	_ = os.WriteFile(orphan, []byte("left by a crashed flush"), 0o644)
	db = openDB(t, dir, smallOpts())
	defer db.Close()
	if _, err := os.Stat(orphan); !os.IsNotExist(err) {
		t.Fatalf("orphan survived: %v", err)
	}
}

func copyTree(t *testing.T, src, dst string) {
	t.Helper()
	err := filepath.Walk(src, func(p string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		rel, _ := filepath.Rel(src, p)
		target := filepath.Join(dst, rel)
		if info.IsDir() {
			return os.MkdirAll(target, 0o755)
		}
		if filepath.Base(p) == "LOCK" {
			return nil
		}
		data, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		return os.WriteFile(target, data, 0o644)
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestCompressionShrinksTablesAndKeepsData(t *testing.T) {
	sizeOf := func(disable bool) int64 {
		opts := smallOpts()
		opts.DisableCompression = disable
		opts.DisableAutoCompaction = true
		db := openDB(t, t.TempDir(), opts)
		defer db.Close()
		for i := 0; i < 1500; i++ {
			mustPut(t, db, keyN(i), fmt.Sprintf(`{"id":%d,"state":"active","zone":"eu-west-1","labels":["a","b","c"]}`, i))
		}
		if err := db.Flush(); err != nil {
			t.Fatal(err)
		}
		for i := 0; i < 1500; i += 13 {
			want := fmt.Sprintf(`{"id":%d,"state":"active","zone":"eu-west-1","labels":["a","b","c"]}`, i)
			if got := mustGet(t, db, keyN(i)); got != want {
				t.Fatalf("key %d = %q", i, got)
			}
		}
		var total int64
		for _, b := range db.Stats().LevelBytes {
			total += b
		}
		return total
	}
	plain, packed := sizeOf(true), sizeOf(false)
	if packed >= plain*2/3 {
		t.Fatalf("compressed tables take %d bytes against %d: expected a clear saving", packed, plain)
	}
}

func TestBlockCacheHitsAndOptOut(t *testing.T) {
	run := func(cacheBytes int64) Stats {
		opts := smallOpts()
		opts.BlockCacheBytes = cacheBytes
		db := openDB(t, t.TempDir(), opts)
		defer db.Close()
		for i := 0; i < 800; i++ {
			mustPut(t, db, keyN(i), valN(i, 0))
		}
		if err := db.Flush(); err != nil {
			t.Fatal(err)
		}
		for pass := 0; pass < 3; pass++ {
			for i := 0; i < 800; i += 3 {
				if got := mustGet(t, db, keyN(i)); got != valN(i, 0) {
					t.Fatalf("key %d = %q", i, got)
				}
			}
		}
		return db.Stats()
	}
	on := run(0) // the default cache
	if on.CacheHits == 0 || on.CacheHits < on.CacheMisses {
		t.Fatalf("repeated reads should mostly hit the cache: %+v", on)
	}
	off := run(-1)
	if off.CacheHits != 0 || off.CacheMisses != 0 || off.CacheBytes != 0 {
		t.Fatalf("a disabled cache reports activity: %+v", off)
	}
}

func TestCacheStaysCorrectAcrossCompaction(t *testing.T) {
	opts := smallOpts()
	opts.DisableAutoCompaction = true
	db := openDB(t, t.TempDir(), opts)
	defer db.Close()
	for gen := 0; gen < 4; gen++ {
		for i := 0; i < 300; i++ {
			mustPut(t, db, keyN(i), valN(i, gen))
		}
		_ = db.Flush()
		for i := 0; i < 300; i += 4 { // warm the cache with this generation
			mustGet(t, db, keyN(i))
		}
	}
	if err := db.CompactAll(); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 300; i++ {
		if got := mustGet(t, db, keyN(i)); got != valN(i, 3) {
			t.Fatalf("key %d = %q after compaction; a stale cached block was served", i, got)
		}
	}
	if st := db.Stats(); st.CacheBytes > 32<<20 {
		t.Fatalf("cache grew past its capacity: %d", st.CacheBytes)
	}
}
