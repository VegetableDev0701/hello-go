package store

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func fill(s *testStore, n int) {
	s.advance(time.Second)
	for i := 0; i < n; i++ {
		s.put(keyf(i), "value-"+keyf(i))
	}
	s.do(Put([]byte("ttl"), []byte("t"), int64(time.Hour)))
	s.do(withSession(Put([]byte("sess"), []byte("s"), 0), 11, 1))
}

func TestSnapshotRestoreRoundTrip(t *testing.T) {
	src := newTestStore(t)
	fill(src, 300)
	data, err := src.Snapshot()
	if err != nil {
		t.Fatal(err)
	}

	dst := newTestStore(t)
	dst.put("pre-existing", "must disappear")
	if err := dst.Restore(src.Applied(), data); err != nil {
		t.Fatal(err)
	}
	dst.missing("pre-existing")
	if dst.Applied() != src.Applied() || dst.Clock() != src.Clock() {
		t.Fatalf("applied/clock %d/%d vs %d/%d", dst.Applied(), dst.Clock(), src.Applied(), src.Clock())
	}
	a, _ := src.Range(All(), 0, false)
	b, _ := dst.Range(All(), 0, false)
	if len(a.KVs) != len(b.KVs) {
		t.Fatalf("%d vs %d keys", len(a.KVs), len(b.KVs))
	}
	for i := range a.KVs {
		if !bytes.Equal(a.KVs[i].Key, b.KVs[i].Key) || !bytes.Equal(a.KVs[i].Value, b.KVs[i].Value) || a.KVs[i].ModRev != b.KVs[i].ModRev {
			t.Fatalf("key %d differs: %+v vs %+v", i, a.KVs[i], b.KVs[i])
		}
	}
	// Sessions and the expiry index travel too.
	retry := dst.do(withSession(Put([]byte("sess"), []byte("s"), 0), 11, 1))
	if retry.Code != CodeOK || dst.mustGet("sess").ModRev != src.mustGet("sess").ModRev {
		t.Fatal("session did not survive the snapshot")
	}
	dst.advance(2 * time.Hour)
	dst.put("tick", "1")
	if r := sweep(dst); r.Swept == 0 {
		t.Fatal("expiry index did not survive the snapshot")
	}
}

func TestRestoreUsesTheRaftIndexNotTheStoredOne(t *testing.T) {
	src := newTestStore(t)
	fill(src, 10)
	data, _ := src.Snapshot()
	dst := newTestStore(t)
	// The snapshot may be taken at a log index past the last command (no-ops).
	if err := dst.Restore(src.Applied()+3, data); err != nil {
		t.Fatal(err)
	}
	if dst.Applied() != src.Applied()+3 {
		t.Fatalf("applied = %d", dst.Applied())
	}
}

func TestRestoredStoreKeepsWorking(t *testing.T) {
	src := newTestStore(t)
	fill(src, 50)
	data, _ := src.Snapshot()
	dst := newTestStore(t)
	if err := dst.Restore(src.Applied(), data); err != nil {
		t.Fatal(err)
	}
	dst.next = dst.Applied() + 1
	dst.put("after", "restore")
	dst.do(DeleteRange([]byte(keyf(0)), []byte(keyf(10))))
	if len(dst.keys(All())) != 50-10+1+1+1 { // 50 + ttl + sess + after - 10
		t.Fatalf("keys: %d", len(dst.keys(All())))
	}
}

func TestRestoreResetsWatchHistory(t *testing.T) {
	src := newTestStore(t)
	fill(src, 20)
	data, _ := src.Snapshot()
	dst := newTestStore(t)
	dst.put("old", "1")
	w, _ := dst.Watch(All(), 0)
	if err := dst.Restore(src.Applied(), data); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := ctxWithTimeout(time.Second)
	defer cancel()
	if _, err := w.Next(ctx, 10); err != ErrCompacted {
		t.Fatalf("watcher across a restore: err = %v, want ErrCompacted", err)
	}
	if _, err := dst.Watch(All(), 2); err != ErrCompacted {
		t.Fatalf("history before the restore must be unavailable: %v", err)
	}
}

func TestRestorePersistsAcrossReopen(t *testing.T) {
	src := newTestStore(t)
	fill(src, 100)
	data, _ := src.Snapshot()
	dir := t.TempDir()
	dst := openStore(t, dir, Options{})
	if err := dst.Restore(src.Applied(), data); err != nil {
		t.Fatal(err)
	}
	_ = dst.Close()
	dst = openStore(t, dir, Options{})
	defer dst.Close()
	if dst.Applied() != src.Applied() || len(dst.keys(All())) != len(src.keys(All())) {
		t.Fatalf("after reopen: applied=%d keys=%d", dst.Applied(), len(dst.keys(All())))
	}
}

func TestInterruptedRestoreIsDiscardedOnOpen(t *testing.T) {
	dir := t.TempDir()
	s := openStore(t, dir, Options{})
	fill(s, 30)
	_ = s.Close()
	// Simulate a crash during Restore: the marker is present.
	if err := os.WriteFile(filepath.Join(dir, restoringMarker), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	s = openStore(t, dir, Options{})
	defer s.Close()
	if s.Applied() != 0 || len(s.keys(All())) != 0 {
		t.Fatalf("partial database kept: applied=%d keys=%d", s.Applied(), len(s.keys(All())))
	}
	if _, err := os.Stat(filepath.Join(dir, restoringMarker)); !os.IsNotExist(err) {
		t.Fatal("marker not cleaned up")
	}
}

func TestCorruptSnapshotsAreRejected(t *testing.T) {
	src := newTestStore(t)
	fill(src, 20)
	data, _ := src.Snapshot()
	dst := newTestStore(t)
	dst.put("keep", "me")

	flipped := append([]byte(nil), data...)
	flipped[len(flipped)/2] ^= 0xff
	cases := map[string][]byte{
		"empty":     nil,
		"bad magic": append([]byte("XXXXXXXX"), data[8:]...),
		"bit flip":  flipped,
		"truncated": data[:len(data)-10],
	}
	for name, bad := range cases {
		if err := dst.Restore(5, bad); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	// A rejected snapshot must leave the store untouched.
	dst.mustGet("keep")
}

func TestSnapshotIsDeterministic(t *testing.T) {
	a, b := newTestStore(t), newTestStore(t)
	for _, s := range []*testStore{a, b} {
		fill(s, 40)
	}
	da, _ := a.Snapshot()
	db, _ := b.Snapshot()
	if !bytes.Equal(da, db) {
		t.Fatal("identical command streams produced different snapshots")
	}
}

func TestSnapshotsAreCompressedWhenWorthIt(t *testing.T) {
	s := newTestStore(t)
	s.advance(time.Second)
	for i := 0; i < 500; i++ {
		s.put(keyf(i), fmt.Sprintf(`{"id":%d,"state":"active","zone":"eu-west-1"}`, i))
	}
	data, err := s.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	if string(data[:len(snapPackedMagic)]) != snapPackedMagic {
		t.Fatal("a large repetitive snapshot was not compressed")
	}
	plain, err := unpackSnapshot(data)
	if err != nil {
		t.Fatal(err)
	}
	if len(data) > len(plain)/2 {
		t.Fatalf("compressed %d bytes to %d: expected at least a halving", len(plain), len(data))
	}
	dst := newTestStore(t)
	if err := dst.Restore(s.Applied(), data); err != nil {
		t.Fatal(err)
	}
	if got := len(dst.keys(All())); got != 500 {
		t.Fatalf("restored %d keys", got)
	}
}

func TestSmallSnapshotsStayPlain(t *testing.T) {
	s := newTestStore(t)
	s.put("a", "1")
	data, _ := s.Snapshot()
	if string(data[:len(snapMagic)]) != snapMagic {
		t.Fatalf("a tiny snapshot should not be wrapped: %q", data[:8])
	}
}

func TestRestoreAcceptsBothEncodings(t *testing.T) {
	s := newTestStore(t)
	fill(s, 400)
	packed, _ := s.Snapshot()
	plain, err := unpackSnapshot(packed)
	if err != nil {
		t.Fatal(err)
	}
	for name, data := range map[string][]byte{"packed": packed, "plain": plain} {
		dst := newTestStore(t)
		if err := dst.Restore(s.Applied(), data); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if len(dst.keys(All())) != len(s.keys(All())) {
			t.Fatalf("%s: key counts differ", name)
		}
	}
}

func TestCorruptPackedSnapshotsAreRejected(t *testing.T) {
	s := newTestStore(t)
	fill(s, 400)
	packed, _ := s.Snapshot()
	dst := newTestStore(t)
	dst.put("keep", "me")

	flipped := append([]byte(nil), packed...)
	flipped[len(flipped)-3] ^= 0x55
	headerFlip := append([]byte(nil), packed...)
	headerFlip[len(snapPackedMagic)] ^= 0xff
	bomb := append([]byte(snapPackedMagic), 0, 0, 0, 0)
	bomb = append(bomb, 0xff, 0xff, 0xff, 0xff, 0x0f) // a claimed size in the gigabytes
	cases := map[string][]byte{
		"payload bit flip": flipped,
		"checksum flip":    headerFlip,
		"truncated":        packed[:len(packed)/2],
		"header only":      []byte(snapPackedMagic),
		"size bomb":        bomb,
	}
	for name, bad := range cases {
		if err := dst.Restore(3, bad); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	dst.mustGet("keep") // every rejection left the store untouched
}
