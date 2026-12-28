package lsm

import (
	"fmt"
	"os"
	"strings"
	"testing"
	"time"
)

// smallOpts makes the tree tiny so a few hundred writes exercise flushes and
// every level of compaction.
func smallOpts() Options {
	return Options{
		MemtableSize:        4 << 10,
		L0CompactionTrigger: 3,
		L0StallTrigger:      9,
		BaseLevelBytes:      16 << 10,
		LevelMultiplier:     4,
		TargetFileSize:      4 << 10,
		BlockSize:           256,
		WALSegmentSize:      16 << 10,
	}
}

func openDB(t *testing.T, dir string, opts Options) *DB {
	t.Helper()
	db, err := Open(dir, opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	return db
}

func mustPut(t *testing.T, db *DB, k, v string) {
	t.Helper()
	if err := db.Put([]byte(k), []byte(v)); err != nil {
		t.Fatalf("Put(%s): %v", k, err)
	}
}

func mustGet(t *testing.T, db *DB, k string) string {
	t.Helper()
	v, err := db.Get([]byte(k))
	if err != nil {
		t.Fatalf("Get(%s): %v", k, err)
	}
	return string(v)
}

func expectMissing(t *testing.T, db *DB, k string) {
	t.Helper()
	if v, err := db.Get([]byte(k)); err != ErrNotFound {
		t.Fatalf("Get(%s) = %q, %v; want ErrNotFound", k, v, err)
	}
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

func keyN(i int) string { return fmt.Sprintf("key-%06d", i) }
func valN(i, gen int) string {
	return fmt.Sprintf("val-%06d-gen%d-%s", i, gen, "xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx")
}

func countFiles(t *testing.T, dir, suffix string) int {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	for _, e := range entries {
		if strings.HasSuffix(e.Name(), suffix) {
			n++
		}
	}
	return n
}
