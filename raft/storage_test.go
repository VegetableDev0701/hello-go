package raft

import (
	"errors"
	"testing"
)

func ents(term uint64, from, to uint64) []Entry {
	var out []Entry
	for i := from; i <= to; i++ {
		out = append(out, Entry{Term: term, Index: i, Data: []byte{byte(i)}})
	}
	return out
}

func TestMemoryStorageAppendAndRead(t *testing.T) {
	s := NewMemoryStorage()
	if s.FirstIndex() != 1 || s.LastIndex() != 0 {
		t.Fatalf("empty: first=%d last=%d", s.FirstIndex(), s.LastIndex())
	}
	if err := s.Append(ents(1, 1, 5)); err != nil {
		t.Fatal(err)
	}
	if s.LastIndex() != 5 {
		t.Fatalf("last = %d", s.LastIndex())
	}
	got, err := s.Entries(2, 5)
	if err != nil || len(got) != 3 || got[0].Index != 2 || got[2].Index != 4 {
		t.Fatalf("Entries(2,5) = %+v, %v", got, err)
	}
	if _, err := s.Entries(2, 7); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("beyond end: %v", err)
	}
	if term, err := s.Term(3); err != nil || term != 1 {
		t.Fatalf("Term(3) = %d, %v", term, err)
	}
	if _, err := s.Term(6); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("Term(6): %v", err)
	}
}

func TestMemoryStorageAppendTruncatesConflicts(t *testing.T) {
	s := NewMemoryStorage()
	_ = s.Append(ents(1, 1, 5))
	if err := s.Append(ents(2, 4, 6)); err != nil {
		t.Fatal(err)
	}
	if s.LastIndex() != 6 {
		t.Fatalf("last = %d", s.LastIndex())
	}
	for idx, want := range map[uint64]uint64{3: 1, 4: 2, 6: 2} {
		if got, _ := s.Term(idx); got != want {
			t.Fatalf("Term(%d) = %d, want %d", idx, got, want)
		}
	}
	// A shorter overwrite also drops the tail.
	_ = s.Append(ents(3, 2, 2))
	if s.LastIndex() != 2 {
		t.Fatalf("last after short overwrite = %d", s.LastIndex())
	}
}

func TestMemoryStorageRejectsGap(t *testing.T) {
	s := NewMemoryStorage()
	_ = s.Append(ents(1, 1, 2))
	if err := s.Append(ents(1, 5, 6)); err == nil {
		t.Fatal("append with a gap accepted")
	}
}

func TestSaveSnapshotCompacts(t *testing.T) {
	s := NewMemoryStorage()
	_ = s.Append(ents(1, 1, 3))
	_ = s.Append(ents(2, 4, 8))
	if err := s.SaveSnapshot(Snapshot{Index: 5, Peers: []uint64{1, 2}, Data: []byte("sm")}); err != nil {
		t.Fatal(err)
	}
	if s.FirstIndex() != 6 || s.LastIndex() != 8 {
		t.Fatalf("first=%d last=%d", s.FirstIndex(), s.LastIndex())
	}
	if snap := s.Snapshot(); snap.Index != 5 || snap.Term != 2 || string(snap.Data) != "sm" {
		t.Fatalf("snapshot = %+v", snap)
	}
	if term, err := s.Term(5); err != nil || term != 2 {
		t.Fatalf("Term at snapshot point = %d, %v", term, err)
	}
	if _, err := s.Term(4); !errors.Is(err, ErrCompacted) {
		t.Fatalf("Term(4): %v", err)
	}
	if _, err := s.Entries(5, 7); !errors.Is(err, ErrCompacted) {
		t.Fatalf("Entries(5,7): %v", err)
	}
	if got, _ := s.Entries(6, 9); len(got) != 3 {
		t.Fatalf("remaining entries = %d", len(got))
	}
	// Appends into the compacted region keep only the live part.
	_ = s.Append(ents(2, 4, 9))
	if s.LastIndex() != 9 {
		t.Fatalf("last = %d", s.LastIndex())
	}
}

func TestSaveSnapshotValidation(t *testing.T) {
	s := NewMemoryStorage()
	_ = s.Append(ents(1, 1, 4))
	if err := s.SaveSnapshot(Snapshot{Index: 9}); err == nil {
		t.Fatal("snapshot beyond log accepted")
	}
	if err := s.SaveSnapshot(Snapshot{Index: 3, Term: 7}); err == nil {
		t.Fatal("snapshot with wrong term accepted")
	}
	_ = s.SaveSnapshot(Snapshot{Index: 3})
	if err := s.SaveSnapshot(Snapshot{Index: 2}); err == nil {
		t.Fatal("older snapshot accepted")
	}
}

func TestApplySnapshotResetsLog(t *testing.T) {
	s := NewMemoryStorage()
	_ = s.Append(ents(1, 1, 5))
	if err := s.ApplySnapshot(Snapshot{Index: 20, Term: 4, Peers: []uint64{1, 2, 3}}); err != nil {
		t.Fatal(err)
	}
	if s.FirstIndex() != 21 || s.LastIndex() != 20 {
		t.Fatalf("first=%d last=%d", s.FirstIndex(), s.LastIndex())
	}
	if term, _ := s.Term(20); term != 4 {
		t.Fatalf("Term(20) = %d", term)
	}
	if err := s.ApplySnapshot(Snapshot{Index: 10}); err == nil {
		t.Fatal("older snapshot applied")
	}
	if err := s.Append(ents(4, 21, 22)); err != nil {
		t.Fatal(err)
	}
}

func TestHardStatePersists(t *testing.T) {
	s := NewMemoryStorage()
	_ = s.SetHardState(HardState{Term: 7, Vote: 3})
	if hs, _ := s.InitialState(); hs.Term != 7 || hs.Vote != 3 {
		t.Fatalf("hard state = %+v", hs)
	}
}
