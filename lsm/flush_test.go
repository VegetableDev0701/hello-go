package lsm

import (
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
