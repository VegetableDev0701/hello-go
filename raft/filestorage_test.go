package raft

import (
	"bytes"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

func openFS(t *testing.T, dir string, opts FileStorageOptions) *FileStorage {
	t.Helper()
	fs, err := OpenFileStorage(dir, opts)
	if err != nil {
		t.Fatalf("OpenFileStorage: %v", err)
	}
	return fs
}

// sameState compares everything observable through the Storage interface.
func sameState(t *testing.T, a, b Storage) {
	t.Helper()
	ha, _ := a.InitialState()
	hb, _ := b.InitialState()
	if ha != hb {
		t.Fatalf("hard state %+v vs %+v", ha, hb)
	}
	if a.FirstIndex() != b.FirstIndex() || a.LastIndex() != b.LastIndex() {
		t.Fatalf("range [%d,%d] vs [%d,%d]", a.FirstIndex(), a.LastIndex(), b.FirstIndex(), b.LastIndex())
	}
	sa, sb := a.Snapshot(), b.Snapshot()
	if sa.Index != sb.Index || sa.Term != sb.Term || !reflect.DeepEqual(sa.Peers, sb.Peers) || !bytes.Equal(sa.Data, sb.Data) {
		t.Fatalf("snapshot %+v vs %+v", sa, sb)
	}
	if a.LastIndex() >= a.FirstIndex() {
		ea, err1 := a.Entries(a.FirstIndex(), a.LastIndex()+1)
		eb, err2 := b.Entries(b.FirstIndex(), b.LastIndex()+1)
		if err1 != nil || err2 != nil || !reflect.DeepEqual(ea, eb) {
			t.Fatalf("entries differ: %v %v\n%+v\n%+v", err1, err2, ea, eb)
		}
	}
}

func TestFileStorageSurvivesReopen(t *testing.T) {
	dir := t.TempDir()
	fs := openFS(t, dir, FileStorageOptions{})
	_ = fs.SetHardState(HardState{Term: 4, Vote: 2})
	_ = fs.Append(ents(1, 1, 5))
	_ = fs.Append(ents(3, 4, 7)) // overwrites the tail
	if err := fs.Close(); err != nil {
		t.Fatal(err)
	}
	fs = openFS(t, dir, FileStorageOptions{})
	defer fs.Close()
	hs, _ := fs.InitialState()
	if hs.Term != 4 || hs.Vote != 2 {
		t.Fatalf("hard state = %+v", hs)
	}
	if fs.LastIndex() != 7 {
		t.Fatalf("last = %d", fs.LastIndex())
	}
	for idx, want := range map[uint64]uint64{3: 1, 4: 3, 7: 3} {
		if got, _ := fs.Term(idx); got != want {
			t.Fatalf("Term(%d) = %d, want %d", idx, got, want)
		}
	}
}

func TestFileStorageSnapshotRoundTrip(t *testing.T) {
	dir := t.TempDir()
	fs := openFS(t, dir, FileStorageOptions{})
	_ = fs.Append(ents(2, 1, 9))
	snap := Snapshot{Index: 6, Peers: []uint64{1, 2, 3}, Data: bytes.Repeat([]byte("state"), 100)}
	if err := fs.SaveSnapshot(snap); err != nil {
		t.Fatal(err)
	}
	_ = fs.Close()
	fs = openFS(t, dir, FileStorageOptions{})
	defer fs.Close()
	got := fs.Snapshot()
	if got.Index != 6 || got.Term != 2 || !bytes.Equal(got.Data, snap.Data) || !reflect.DeepEqual(got.Peers, snap.Peers) {
		t.Fatalf("snapshot after reopen = %+v", got)
	}
	if fs.FirstIndex() != 7 || fs.LastIndex() != 9 {
		t.Fatalf("range [%d,%d]", fs.FirstIndex(), fs.LastIndex())
	}
}

func TestFileStorageApplySnapshotReplacesLog(t *testing.T) {
	dir := t.TempDir()
	fs := openFS(t, dir, FileStorageOptions{})
	_ = fs.Append(ents(1, 1, 4))
	if err := fs.ApplySnapshot(Snapshot{Index: 50, Term: 6, Peers: []uint64{1, 2}, Data: []byte("img")}); err != nil {
		t.Fatal(err)
	}
	_ = fs.Append(ents(6, 51, 53))
	_ = fs.Close()
	fs = openFS(t, dir, FileStorageOptions{})
	defer fs.Close()
	if fs.FirstIndex() != 51 || fs.LastIndex() != 53 {
		t.Fatalf("range [%d,%d]", fs.FirstIndex(), fs.LastIndex())
	}
	if s := fs.Snapshot(); s.Index != 50 || string(s.Data) != "img" || s.Term != 6 {
		t.Fatalf("snapshot = %+v", s)
	}
}

func TestFileStorageCheckpointShrinksJournal(t *testing.T) {
	dir := t.TempDir()
	fs := openFS(t, dir, FileStorageOptions{CheckpointBytes: 1 << 40}) // manual only
	for i := uint64(1); i <= 200; i++ {
		_ = fs.Append(ents(1, i, i))
		_ = fs.SetHardState(HardState{Term: 1, Vote: i % 3})
	}
	mirror := NewMemoryStorage()
	_ = mirror.Append(ents(1, 1, 200))
	_ = mirror.SetHardState(HardState{Term: 1, Vote: 200 % 3})
	before := dirSize(t, filepath.Join(dir, "journal"))
	if err := fs.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	after := dirSize(t, filepath.Join(dir, "journal"))
	if after >= before {
		t.Fatalf("journal grew or stayed: %d -> %d", before, after)
	}
	sameState(t, fs, mirror)
	_ = fs.Close()
	fs = openFS(t, dir, FileStorageOptions{})
	defer fs.Close()
	sameState(t, fs, mirror)
}

func TestFileStorageAutomaticCheckpoint(t *testing.T) {
	dir := t.TempDir()
	fs := openFS(t, dir, FileStorageOptions{CheckpointBytes: 2 << 10})
	mirror := NewMemoryStorage()
	for i := uint64(1); i <= 400; i++ {
		e := Entry{Term: 1, Index: i, Data: bytes.Repeat([]byte("p"), 40)}
		_ = fs.Append([]Entry{e})
		_ = mirror.Append([]Entry{e})
	}
	if n := dirSize(t, filepath.Join(dir, "journal")); n > 64<<10 {
		t.Fatalf("journal is %d bytes: checkpoints are not trimming it", n)
	}
	_ = fs.Close()
	fs = openFS(t, dir, FileStorageOptions{CheckpointBytes: 2 << 10})
	defer fs.Close()
	sameState(t, fs, mirror)
}

func TestFileStorageRejectsGapAndStaleSnapshot(t *testing.T) {
	fs := openFS(t, t.TempDir(), FileStorageOptions{})
	defer fs.Close()
	_ = fs.Append(ents(1, 1, 3))
	if err := fs.Append(ents(1, 9, 9)); err == nil {
		t.Fatal("gap accepted")
	}
	if fs.LastIndex() != 3 {
		t.Fatal("rejected append changed the log")
	}
	_ = fs.SaveSnapshot(Snapshot{Index: 2})
	if err := fs.SaveSnapshot(Snapshot{Index: 1}); err == nil {
		t.Fatal("stale snapshot accepted")
	}
	if err := fs.SaveSnapshot(Snapshot{Index: 99}); err == nil {
		t.Fatal("snapshot beyond log accepted")
	}
	// Journal must still replay after the rejected operations.
	_ = fs.Close()
	fs2 := openFS(t, fs.dir, FileStorageOptions{})
	defer fs2.Close()
	if fs2.LastIndex() != 3 || fs2.Snapshot().Index != 2 {
		t.Fatalf("replay after rejects: last=%d snap=%d", fs2.LastIndex(), fs2.Snapshot().Index)
	}
}

func TestFileStorageRepairsSnapshotFileNewerThanJournal(t *testing.T) {
	dir := t.TempDir()
	fs := openFS(t, dir, FileStorageOptions{})
	_ = fs.Append(ents(1, 1, 8))
	_ = fs.Close()
	// Crash between writing the snapshot file and journaling the compaction.
	if err := writeSnapshotFile(filepath.Join(dir, "snapshot"), Snapshot{Index: 5, Term: 1, Peers: []uint64{1}, Data: []byte("d")}); err != nil {
		t.Fatal(err)
	}
	fs = openFS(t, dir, FileStorageOptions{})
	defer fs.Close()
	if fs.FirstIndex() != 6 || fs.Snapshot().Index != 5 || string(fs.Snapshot().Data) != "d" {
		t.Fatalf("first=%d snap=%+v", fs.FirstIndex(), fs.Snapshot())
	}
}

func TestFileStorageDetectsCorruptSnapshotFile(t *testing.T) {
	dir := t.TempDir()
	fs := openFS(t, dir, FileStorageOptions{})
	_ = fs.Append(ents(1, 1, 5))
	_ = fs.SaveSnapshot(Snapshot{Index: 3, Data: []byte("data")})
	_ = fs.Close()
	path := filepath.Join(dir, "snapshot")
	b, _ := os.ReadFile(path)
	b[len(b)-1] ^= 0xff
	_ = os.WriteFile(path, b, 0o644)
	if _, err := OpenFileStorage(dir, FileStorageOptions{}); err == nil {
		t.Fatal("corrupt snapshot file accepted")
	}
}

func TestFileStorageToleratesTornJournalTail(t *testing.T) {
	dir := t.TempDir()
	fs := openFS(t, dir, FileStorageOptions{})
	_ = fs.Append(ents(1, 1, 4))
	_ = fs.SetHardState(HardState{Term: 2, Vote: 1})
	_ = fs.Close()
	seg := filepath.Join(dir, "journal", "00000001.wal")
	f, _ := os.OpenFile(seg, os.O_WRONLY|os.O_APPEND, 0o644)
	_, _ = f.Write([]byte{9, 9, 9, 9, 200, 0, 0, 0, 1})
	f.Close()
	fs = openFS(t, dir, FileStorageOptions{})
	defer fs.Close()
	if fs.LastIndex() != 4 {
		t.Fatalf("last = %d", fs.LastIndex())
	}
	if hs, _ := fs.InitialState(); hs.Term != 2 {
		t.Fatalf("hard state = %+v", hs)
	}
	if err := fs.Append(ents(2, 5, 5)); err != nil {
		t.Fatalf("append after recovery: %v", err)
	}
}

// TestFileStorageMatchesMemoryModel applies random operations to a FileStorage
// (with random reopens) and a MemoryStorage and compares them throughout.
func TestFileStorageMatchesMemoryModel(t *testing.T) {
	for seed := int64(1); seed <= 12; seed++ {
		seed := seed
		t.Run(fmt.Sprintf("seed%d", seed), func(t *testing.T) {
			rnd := rand.New(rand.NewSource(seed))
			dir := t.TempDir()
			opts := FileStorageOptions{CheckpointBytes: 1 << 10}
			fs := openFS(t, dir, opts)
			model := NewMemoryStorage()
			term := uint64(1)
			for step := 0; step < 400; step++ {
				switch r := rnd.Intn(100); {
				case r < 50: // extend, sometimes overwriting a suffix
					last := model.LastIndex()
					from := last + 1
					if last >= model.FirstIndex() && rnd.Intn(4) == 0 {
						from = model.FirstIndex() + uint64(rnd.Intn(int(last-model.FirstIndex()+1)))
						term++
					}
					n := 1 + uint64(rnd.Intn(5))
					var es []Entry
					for i := uint64(0); i < n; i++ {
						es = append(es, Entry{Term: term, Index: from + i, Data: []byte(fmt.Sprint(step, i))})
					}
					if err := fs.Append(es); err != nil {
						t.Fatal(err)
					}
					if err := model.Append(es); err != nil {
						t.Fatal(err)
					}
				case r < 60:
					hs := HardState{Term: term, Vote: uint64(rnd.Intn(4))}
					_ = fs.SetHardState(hs)
					_ = model.SetHardState(hs)
				case r < 72: // local snapshot
					first, last := model.FirstIndex(), model.LastIndex()
					if last > first+3 {
						idx := first + uint64(rnd.Intn(int(last-first)))
						s := Snapshot{Index: idx, Peers: []uint64{1, 2, 3}, Data: []byte(fmt.Sprint("img", step))}
						if e1, e2 := fs.SaveSnapshot(s), model.SaveSnapshot(s); (e1 == nil) != (e2 == nil) {
							t.Fatalf("SaveSnapshot disagreement: %v vs %v", e1, e2)
						}
					}
				case r < 76: // snapshot from the leader, far ahead
					idx := model.LastIndex() + uint64(5+rnd.Intn(20))
					term++
					s := Snapshot{Index: idx, Term: term, Peers: []uint64{1, 2}, Data: []byte("remote")}
					if e1, e2 := fs.ApplySnapshot(s), model.ApplySnapshot(s); (e1 == nil) != (e2 == nil) {
						t.Fatalf("ApplySnapshot disagreement: %v vs %v", e1, e2)
					}
				case r < 88:
					_ = fs.Close()
					fs = openFS(t, dir, opts)
				}
				if step%20 == 0 {
					sameState(t, fs, model)
				}
			}
			sameState(t, fs, model)
			_ = fs.Close()
		})
	}
}

func TestChaosWithFileStorage(t *testing.T) {
	for seed := int64(300); seed < 312; seed++ {
		seed := seed
		t.Run(fmt.Sprintf("seed%d", seed), func(t *testing.T) {
			root := t.TempDir()
			o := clusterOpts{seed: seed, preVote: seed%2 == 0, checkQuorum: seed%3 == 0}
			runChaosWith(t, seed, 5, 150, o, func(c *cluster) {
				c.newStorage = func(id uint64) Storage {
					return openFS(t, filepath.Join(root, fmt.Sprint(id)), FileStorageOptions{CheckpointBytes: 4 << 10})
				}
				c.reopen = func(id uint64, old Storage) Storage {
					_ = old.(*FileStorage).Close()
					return openFS(t, filepath.Join(root, fmt.Sprint(id)), FileStorageOptions{CheckpointBytes: 4 << 10})
				}
			})
		})
	}
}

func dirSize(t *testing.T, dir string) int64 {
	t.Helper()
	var n int64
	_ = filepath.Walk(dir, func(_ string, info os.FileInfo, err error) error {
		if err == nil && !info.IsDir() {
			n += info.Size()
		}
		return nil
	})
	return n
}
