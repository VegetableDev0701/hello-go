package lsm

import (
	"bytes"
	"errors"
	"testing"
)

func TestPutGetDelete(t *testing.T) {
	db := openDB(t, t.TempDir(), Options{})
	defer db.Close()
	mustPut(t, db, "alpha", "1")
	mustPut(t, db, "beta", "2")
	if got := mustGet(t, db, "alpha"); got != "1" {
		t.Fatalf("alpha = %q", got)
	}
	mustPut(t, db, "alpha", "one")
	if got := mustGet(t, db, "alpha"); got != "one" {
		t.Fatalf("overwrite: alpha = %q", got)
	}
	if err := db.Delete([]byte("alpha")); err != nil {
		t.Fatal(err)
	}
	expectMissing(t, db, "alpha")
	expectMissing(t, db, "never-written")
	if got := mustGet(t, db, "beta"); got != "2" {
		t.Fatalf("beta = %q", got)
	}
	if err := db.Delete([]byte("never-written")); err != nil {
		t.Fatalf("deleting a missing key: %v", err)
	}
}

func TestHas(t *testing.T) {
	db := openDB(t, t.TempDir(), Options{})
	defer db.Close()
	mustPut(t, db, "k", "v")
	if ok, err := db.Has([]byte("k")); !ok || err != nil {
		t.Fatalf("Has(k) = %v, %v", ok, err)
	}
	if ok, err := db.Has([]byte("z")); ok || err != nil {
		t.Fatalf("Has(z) = %v, %v", ok, err)
	}
}

func TestInvalidKeysAndValues(t *testing.T) {
	db := openDB(t, t.TempDir(), Options{})
	defer db.Close()
	if err := db.Put(nil, []byte("v")); !errors.Is(err, ErrEmptyKey) {
		t.Fatalf("empty key: %v", err)
	}
	if _, err := db.Get(nil); !errors.Is(err, ErrEmptyKey) {
		t.Fatalf("Get empty key: %v", err)
	}
	if err := db.Put(bytes.Repeat([]byte("k"), MaxKeySize+1), nil); !errors.Is(err, ErrKeyTooLarge) {
		t.Fatalf("big key: %v", err)
	}
	if err := db.Put([]byte("k"), make([]byte, MaxValueSize+1)); !errors.Is(err, ErrValueTooLarge) {
		t.Fatalf("big value: %v", err)
	}
	if err := db.Put([]byte("k"), nil); err != nil {
		t.Fatalf("empty value should be allowed: %v", err)
	}
	if v := mustGet(t, db, "k"); v != "" {
		t.Fatalf("empty value read back as %q", v)
	}
}

func TestGetReturnsCopy(t *testing.T) {
	db := openDB(t, t.TempDir(), Options{})
	defer db.Close()
	mustPut(t, db, "k", "value")
	v, _ := db.Get([]byte("k"))
	v[0] = 'X'
	if got := mustGet(t, db, "k"); got != "value" {
		t.Fatalf("mutating a result changed the store: %q", got)
	}
}

func TestBatchAppliesAtomically(t *testing.T) {
	db := openDB(t, t.TempDir(), Options{})
	defer db.Close()
	mustPut(t, db, "old", "x")
	var b Batch
	b.Put([]byte("a"), []byte("1"))
	b.Put([]byte("b"), []byte("2"))
	b.Delete([]byte("old"))
	if err := db.Write(&b); err != nil {
		t.Fatal(err)
	}
	if mustGet(t, db, "a") != "1" || mustGet(t, db, "b") != "2" {
		t.Fatal("batch puts missing")
	}
	expectMissing(t, db, "old")
}

func TestBatchWithInvalidOpWritesNothing(t *testing.T) {
	db := openDB(t, t.TempDir(), Options{})
	defer db.Close()
	var b Batch
	b.Put([]byte("good"), []byte("1"))
	b.Put(nil, []byte("bad"))
	if err := db.Write(&b); !errors.Is(err, ErrEmptyKey) {
		t.Fatalf("err = %v", err)
	}
	expectMissing(t, db, "good")
}

func TestBatchLaterOpWins(t *testing.T) {
	db := openDB(t, t.TempDir(), Options{})
	defer db.Close()
	var b Batch
	b.Put([]byte("k"), []byte("first"))
	b.Put([]byte("k"), []byte("second"))
	b.Delete([]byte("gone"))
	b.Put([]byte("gone"), []byte("back"))
	_ = db.Write(&b)
	if mustGet(t, db, "k") != "second" || mustGet(t, db, "gone") != "back" {
		t.Fatal("ops within a batch applied out of order")
	}
}

func TestEmptyBatchIsNoop(t *testing.T) {
	db := openDB(t, t.TempDir(), Options{})
	defer db.Close()
	if err := db.Write(&Batch{}); err != nil {
		t.Fatal(err)
	}
}

func TestBatchEncodeDecode(t *testing.T) {
	var b Batch
	b.Put([]byte("k1"), []byte("v1"))
	b.Delete([]byte("k2"))
	b.Put([]byte("k3"), nil)
	got, err := decodeBatch(b.encode())
	if err != nil {
		t.Fatal(err)
	}
	if got.Len() != 3 || got.ops[1].kind != opDelete || string(got.ops[0].value) != "v1" {
		t.Fatalf("decoded %+v", got.ops)
	}
	enc := b.encode()
	for i := 0; i < len(enc); i++ {
		if _, err := decodeBatch(enc[:i]); err == nil {
			t.Fatalf("truncation at %d decoded", i)
		}
	}
	if _, err := decodeBatch(append(enc, 0)); err == nil {
		t.Fatal("trailing garbage accepted")
	}
}

func TestReopenRecoversFromWAL(t *testing.T) {
	dir := t.TempDir()
	db := openDB(t, dir, Options{})
	mustPut(t, db, "a", "1")
	mustPut(t, db, "b", "2")
	_ = db.Delete([]byte("a"))
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db = openDB(t, dir, Options{})
	defer db.Close()
	expectMissing(t, db, "a")
	if mustGet(t, db, "b") != "2" {
		t.Fatal("b lost across reopen")
	}
}

func TestClosedDB(t *testing.T) {
	db := openDB(t, t.TempDir(), Options{})
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if err := db.Put([]byte("k"), []byte("v")); !errors.Is(err, ErrClosed) {
		t.Fatalf("Put: %v", err)
	}
	if _, err := db.Get([]byte("k")); !errors.Is(err, ErrClosed) {
		t.Fatalf("Get: %v", err)
	}
	if _, err := db.NewIterator(nil, nil); !errors.Is(err, ErrClosed) {
		t.Fatalf("NewIterator: %v", err)
	}
	if err := db.Flush(); !errors.Is(err, ErrClosed) {
		t.Fatalf("Flush: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
}

func TestDirectoryLock(t *testing.T) {
	dir := t.TempDir()
	db := openDB(t, dir, Options{})
	if _, err := Open(dir, Options{}); !errors.Is(err, ErrLocked) {
		t.Fatalf("second Open err = %v, want ErrLocked", err)
	}
	_ = db.Close()
	db2, err := Open(dir, Options{})
	if err != nil {
		t.Fatalf("Open after Close: %v", err)
	}
	_ = db2.Close()
}
