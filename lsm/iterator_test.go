package lsm

import (
	"fmt"
	"testing"
)

func scanKeys(t *testing.T, db *DB, start, end string) []string {
	t.Helper()
	var s, e []byte
	if start != "" {
		s = []byte(start)
	}
	if end != "" {
		e = []byte(end)
	}
	entries, err := db.Scan(s, e, 0)
	if err != nil {
		t.Fatal(err)
	}
	out := make([]string, len(entries))
	for i, en := range entries {
		out[i] = string(en.Key)
	}
	return out
}

func TestScanAcrossMemtableAndTables(t *testing.T) {
	opts := smallOpts()
	opts.DisableAutoCompaction = true
	db := openDB(t, t.TempDir(), opts)
	defer db.Close()
	// Interleave keys over several tables and the live memtable.
	for round := 0; round < 3; round++ {
		for i := round; i < 90; i += 3 {
			mustPut(t, db, keyN(i), valN(i, round))
		}
		if round < 2 {
			_ = db.Flush()
		}
	}
	got := scanKeys(t, db, "", "")
	if len(got) != 90 {
		t.Fatalf("scanned %d keys, want 90", len(got))
	}
	for i, k := range got {
		if k != keyN(i) {
			t.Fatalf("key %d = %s", i, k)
		}
	}
}

func TestScanBounds(t *testing.T) {
	db := openDB(t, t.TempDir(), smallOpts())
	defer db.Close()
	for i := 0; i < 100; i++ {
		mustPut(t, db, keyN(i), valN(i, 0))
	}
	_ = db.Flush()
	got := scanKeys(t, db, keyN(10), keyN(20))
	if len(got) != 10 || got[0] != keyN(10) || got[9] != keyN(19) {
		t.Fatalf("bounded scan = %v", got)
	}
	if got := scanKeys(t, db, keyN(95), ""); len(got) != 5 {
		t.Fatalf("open end scan = %d keys", len(got))
	}
	if got := scanKeys(t, db, "", keyN(3)); len(got) != 3 {
		t.Fatalf("open start scan = %d keys", len(got))
	}
	if got := scanKeys(t, db, "zzz", ""); len(got) != 0 {
		t.Fatalf("scan past end = %v", got)
	}
	if got := scanKeys(t, db, keyN(50), keyN(50)); len(got) != 0 {
		t.Fatalf("empty range = %v", got)
	}
}

func TestScanHidesDeletedAndShowsNewest(t *testing.T) {
	opts := smallOpts()
	opts.DisableAutoCompaction = true
	db := openDB(t, t.TempDir(), opts)
	defer db.Close()
	for i := 0; i < 30; i++ {
		mustPut(t, db, keyN(i), valN(i, 0))
	}
	_ = db.Flush()
	for i := 0; i < 30; i += 2 {
		_ = db.Delete([]byte(keyN(i)))
	}
	_ = db.Flush()
	mustPut(t, db, keyN(1), "rewritten")
	mustPut(t, db, keyN(2), "resurrected")

	entries, err := db.Scan(nil, nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	want := 0
	for i := 0; i < 30; i++ {
		if i%2 == 1 || i == 2 {
			want++
		}
	}
	if len(entries) != want {
		t.Fatalf("scan returned %d entries, want %d", len(entries), want)
	}
	for _, e := range entries {
		switch string(e.Key) {
		case keyN(1):
			if string(e.Value) != "rewritten" {
				t.Fatalf("key 1 = %q", e.Value)
			}
		case keyN(2):
			if string(e.Value) != "resurrected" {
				t.Fatalf("key 2 = %q", e.Value)
			}
		case keyN(4):
			t.Fatal("deleted key 4 visible")
		}
	}
}

func TestScanLimit(t *testing.T) {
	db := openDB(t, t.TempDir(), smallOpts())
	defer db.Close()
	for i := 0; i < 50; i++ {
		mustPut(t, db, keyN(i), valN(i, 0))
	}
	entries, err := db.Scan(nil, nil, 7)
	if err != nil || len(entries) != 7 {
		t.Fatalf("got %d entries, err %v", len(entries), err)
	}
}

func TestIteratorSnapshotIgnoresLaterWrites(t *testing.T) {
	db := openDB(t, t.TempDir(), smallOpts())
	defer db.Close()
	for i := 0; i < 10; i++ {
		mustPut(t, db, keyN(i), valN(i, 0))
	}
	it, _ := db.NewIterator(nil, nil)
	defer it.Close()
	mustPut(t, db, keyN(100), "late")
	n := 0
	for it.Next() {
		n++
	}
	if n != 10 {
		t.Fatalf("iterator saw %d entries, want 10", n)
	}
}

func TestScanDeepLevels(t *testing.T) {
	db := openDB(t, t.TempDir(), smallOpts())
	defer db.Close()
	const n = 1200
	for i := 0; i < n; i++ {
		mustPut(t, db, keyN(i), valN(i, 0))
	}
	if err := db.CompactAll(); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < n; i += 4 {
		mustPut(t, db, keyN(i), valN(i, 1))
	}
	got, err := db.Scan([]byte(keyN(300)), []byte(keyN(900)), 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 600 {
		t.Fatalf("scanned %d, want 600", len(got))
	}
	for j, e := range got {
		i := 300 + j
		want := valN(i, 0)
		if i%4 == 0 {
			want = valN(i, 1)
		}
		if string(e.Key) != keyN(i) || string(e.Value) != want {
			t.Fatalf("entry %d = %s/%s", j, e.Key, e.Value)
		}
	}
}

func TestIteratorCloseIsIdempotent(t *testing.T) {
	db := openDB(t, t.TempDir(), smallOpts())
	defer db.Close()
	mustPut(t, db, "a", "1")
	it, _ := db.NewIterator(nil, nil)
	if err := it.Close(); err != nil {
		t.Fatal(err)
	}
	if err := it.Close(); err != nil {
		t.Fatal(err)
	}
	if it.Next() {
		t.Fatal("Next succeeded after Close")
	}
}

func TestEmptyDatabaseScan(t *testing.T) {
	db := openDB(t, t.TempDir(), smallOpts())
	defer db.Close()
	if got := scanKeys(t, db, "", ""); len(got) != 0 {
		t.Fatal(fmt.Sprint("scan of empty db returned ", got))
	}
}
