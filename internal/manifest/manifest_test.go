package manifest

import (
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

func tbl(num uint64, level int, lo, hi string) TableMeta {
	return TableMeta{Num: num, Level: level, Size: int64(num) * 100, Entries: num, Smallest: []byte(lo), Largest: []byte(hi)}
}

func u64(v uint64) *uint64 { return &v }

func TestEditRoundTrip(t *testing.T) {
	e := &Edit{
		Add:      []TableMeta{tbl(5, 0, "a", "m"), tbl(6, 1, "n", "z")},
		Delete:   []TableRef{{Level: 0, Num: 1}, {Level: 2, Num: 9}},
		NextFile: u64(42),
		LogNum:   u64(7),
	}
	got, err := DecodeEdit(e.Encode())
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(e, got) {
		t.Fatalf("round trip mismatch:\n%+v\n%+v", e, got)
	}
	empty, err := DecodeEdit((&Edit{}).Encode())
	if err != nil || empty.NextFile != nil || empty.LogNum != nil {
		t.Fatalf("empty edit: %+v %v", empty, err)
	}
}

func TestDecodeRejectsGarbage(t *testing.T) {
	good := (&Edit{Add: []TableMeta{tbl(1, 0, "a", "b")}, NextFile: u64(2)}).Encode()
	for i := 0; i < len(good); i++ {
		if _, err := DecodeEdit(good[:i]); err == nil {
			t.Fatalf("truncated at %d decoded fine", i)
		}
	}
	bad := append([]byte{9}, good[1:]...)
	if _, err := DecodeEdit(bad); !errors.Is(err, ErrBadEdit) {
		t.Fatalf("bad version err = %v", err)
	}
}

func TestApplyAndReopen(t *testing.T) {
	dir := t.TempDir()
	m, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Apply(&Edit{Add: []TableMeta{tbl(1, 0, "a", "f"), tbl(2, 0, "c", "k")}, NextFile: u64(3)}); err != nil {
		t.Fatal(err)
	}
	if err := m.Apply(&Edit{
		Add:    []TableMeta{tbl(3, 1, "a", "k")},
		Delete: []TableRef{{0, 1}, {0, 2}},
		LogNum: u64(4),
	}); err != nil {
		t.Fatal(err)
	}
	want := m.State()
	_ = m.Close()

	m, err = Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	got := m.State()
	if !reflect.DeepEqual(want, got) {
		t.Fatalf("state after reopen differs:\n%+v\n%+v", want, got)
	}
	if len(got.Levels[0]) != 0 || len(got.Levels[1]) != 1 || got.NextFile != 3 || got.LogNum != 4 {
		t.Fatalf("unexpected state %+v", got)
	}
}

func TestApplyValidation(t *testing.T) {
	m, _ := Open(t.TempDir())
	defer m.Close()
	_ = m.Apply(&Edit{Add: []TableMeta{tbl(1, 1, "a", "m")}})
	before := m.State()

	cases := map[string]*Edit{
		"overlap at level 1": {Add: []TableMeta{tbl(2, 1, "k", "z")}},
		"duplicate number":   {Add: []TableMeta{tbl(1, 2, "x", "y")}},
		"unknown delete":     {Delete: []TableRef{{Level: 1, Num: 99}}},
		"bad level":          {Add: []TableMeta{tbl(3, NumLevels, "a", "b")}},
		"inverted range":     {Add: []TableMeta{tbl(4, 3, "z", "a")}},
		"empty smallest":     {Add: []TableMeta{{Num: 5, Level: 3}}},
	}
	for name, e := range cases {
		if err := m.Apply(e); !errors.Is(err, ErrBadEdit) {
			t.Errorf("%s: err = %v", name, err)
		}
	}
	if !reflect.DeepEqual(before, m.State()) {
		t.Fatal("rejected edits changed the state")
	}
}

func TestLevelZeroMayOverlap(t *testing.T) {
	m, _ := Open(t.TempDir())
	defer m.Close()
	if err := m.Apply(&Edit{Add: []TableMeta{tbl(2, 0, "a", "z"), tbl(1, 0, "a", "z")}}); err != nil {
		t.Fatal(err)
	}
	l0 := m.State().Levels[0]
	if len(l0) != 2 || l0[0].Num != 1 || l0[1].Num != 2 {
		t.Fatalf("level 0 not ordered by number: %+v", l0)
	}
}

func TestLevelOneSortedBySmallest(t *testing.T) {
	m, _ := Open(t.TempDir())
	defer m.Close()
	_ = m.Apply(&Edit{Add: []TableMeta{tbl(1, 1, "m", "p"), tbl(2, 1, "a", "c"), tbl(3, 1, "f", "h")}})
	lv := m.State().Levels[1]
	if string(lv[0].Smallest) != "a" || string(lv[1].Smallest) != "f" || string(lv[2].Smallest) != "m" {
		t.Fatalf("unsorted: %+v", lv)
	}
}

func TestAllocFileNum(t *testing.T) {
	m, _ := Open(t.TempDir())
	defer m.Close()
	a, b := m.AllocFileNum(), m.AllocFileNum()
	if b != a+1 || a != 1 {
		t.Fatalf("a=%d b=%d", a, b)
	}
}

func TestCompactKeepsState(t *testing.T) {
	dir := t.TempDir()
	m, _ := Open(dir)
	for i := uint64(1); i <= 20; i++ {
		_ = m.Apply(&Edit{Add: []TableMeta{tbl(i, 0, "a", "z")}, NextFile: u64(i + 1)})
	}
	for i := uint64(1); i <= 15; i++ {
		_ = m.Apply(&Edit{Delete: []TableRef{{0, i}}})
	}
	want := m.State()
	if err := m.Compact(); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(want, m.State()) {
		t.Fatal("state changed by Compact")
	}
	// Still appendable and durable after the swap.
	if err := m.Apply(&Edit{Add: []TableMeta{tbl(50, 2, "a", "b")}}); err != nil {
		t.Fatal(err)
	}
	want = m.State()
	_ = m.Close()

	for _, leftover := range []string{newName, oldName} {
		if _, err := os.Stat(filepath.Join(dir, leftover)); !os.IsNotExist(err) {
			t.Fatalf("%s left behind", leftover)
		}
	}
	m, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	if !reflect.DeepEqual(want, m.State()) {
		t.Fatalf("state after compact+reopen differs:\n%+v\n%+v", want, m.State())
	}
}

func TestRecoverMidSwap(t *testing.T) {
	// Build a snapshot directory, then simulate a crash after the first rename.
	dir := t.TempDir()
	m, _ := Open(dir)
	_ = m.Apply(&Edit{Add: []TableMeta{tbl(1, 0, "a", "b")}, NextFile: u64(2)})
	want := m.State()
	_ = m.Compact()
	_ = m.Close()

	cur := filepath.Join(dir, dirName)
	if err := os.Rename(cur, filepath.Join(dir, newName)); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(dir, oldName), 0o755); err != nil {
		t.Fatal(err)
	}
	m, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	if !reflect.DeepEqual(want, m.State()) {
		t.Fatalf("mid-swap recovery lost state: %+v", m.State())
	}
}

func TestRecoverPartialSnapshotDiscarded(t *testing.T) {
	dir := t.TempDir()
	m, _ := Open(dir)
	_ = m.Apply(&Edit{Add: []TableMeta{tbl(1, 0, "a", "b")}})
	want := m.State()
	_ = m.Close()

	partial := filepath.Join(dir, newName)
	_ = os.MkdirAll(partial, 0o755)
	_ = os.WriteFile(filepath.Join(partial, "00000001.wal"), []byte("garbage"), 0o644)

	m, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	if !reflect.DeepEqual(want, m.State()) {
		t.Fatal("partial snapshot corrupted state")
	}
	if _, err := os.Stat(partial); !os.IsNotExist(err) {
		t.Fatal("partial snapshot not removed")
	}
}
