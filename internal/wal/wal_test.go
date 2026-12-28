package wal

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
)

func collect(t *testing.T, l *Log, from uint64) [][]byte {
	t.Helper()
	var out [][]byte
	err := l.Replay(from, func(p []byte) error {
		out = append(out, append([]byte(nil), p...))
		return nil
	})
	if err != nil {
		t.Fatalf("Replay: %v", err)
	}
	return out
}

func open(t *testing.T, dir string, opts Options) *Log {
	t.Helper()
	l, err := Open(dir, opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	return l
}

func TestAppendReplay(t *testing.T) {
	dir := t.TempDir()
	l := open(t, dir, Options{})
	want := [][]byte{[]byte("one"), []byte("two"), {}, []byte("four")}
	for _, p := range want {
		if err := l.Append(p); err != nil {
			t.Fatal(err)
		}
	}
	got := collect(t, l, 0)
	if len(got) != len(want) {
		t.Fatalf("got %d records, want %d", len(got), len(want))
	}
	for i := range want {
		if !bytes.Equal(got[i], want[i]) {
			t.Fatalf("record %d = %q, want %q", i, got[i], want[i])
		}
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestReopenKeepsRecordsAndAppends(t *testing.T) {
	dir := t.TempDir()
	l := open(t, dir, Options{})
	_ = l.Append([]byte("a"))
	_ = l.Append([]byte("b"))
	_ = l.Close()

	l = open(t, dir, Options{})
	_ = l.Append([]byte("c"))
	got := collect(t, l, 0)
	if fmt.Sprintf("%q", got) != `["a" "b" "c"]` {
		t.Fatalf("got %q", got)
	}
	_ = l.Close()
}

func TestTornTailIsTruncated(t *testing.T) {
	dir := t.TempDir()
	l := open(t, dir, Options{})
	_ = l.Append([]byte("good-1"))
	_ = l.Append([]byte("good-2"))
	_ = l.Close()

	path := filepath.Join(dir, segmentName(1))
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	// A header promising 100 bytes followed by only 3.
	torn := appendFrame(nil, bytes.Repeat([]byte("x"), 100))
	if _, err := f.Write(torn[:headerSize+3]); err != nil {
		t.Fatal(err)
	}
	f.Close()

	l = open(t, dir, Options{})
	got := collect(t, l, 0)
	if len(got) != 2 {
		t.Fatalf("got %d records after recovery, want 2", len(got))
	}
	// New writes must land cleanly after the truncation point.
	_ = l.Append([]byte("good-3"))
	got = collect(t, l, 0)
	if len(got) != 3 || string(got[2]) != "good-3" {
		t.Fatalf("got %q", got)
	}
	_ = l.Close()
}

func TestBitFlipInActiveTailIsDropped(t *testing.T) {
	dir := t.TempDir()
	l := open(t, dir, Options{})
	_ = l.Append([]byte("keep"))
	_ = l.Append([]byte("flip-me"))
	_ = l.Close()

	path := filepath.Join(dir, segmentName(1))
	data, _ := os.ReadFile(path)
	data[len(data)-1] ^= 0xff
	_ = os.WriteFile(path, data, 0o644)

	l = open(t, dir, Options{})
	got := collect(t, l, 0)
	if len(got) != 1 || string(got[0]) != "keep" {
		t.Fatalf("got %q", got)
	}
	_ = l.Close()
}

func TestCorruptSealedSegmentIsAnError(t *testing.T) {
	dir := t.TempDir()
	l := open(t, dir, Options{SegmentSize: 64})
	for i := 0; i < 20; i++ {
		_ = l.Append([]byte(fmt.Sprintf("record-%02d-padding-padding", i)))
	}
	if len(l.Segments()) < 3 {
		t.Fatalf("expected several segments, got %v", l.Segments())
	}
	_ = l.Close()

	path := filepath.Join(dir, segmentName(1))
	data, _ := os.ReadFile(path)
	data[headerSize+1] ^= 0xff
	_ = os.WriteFile(path, data, 0o644)

	l = open(t, dir, Options{SegmentSize: 64})
	defer l.Close()
	err := l.Replay(0, func([]byte) error { return nil })
	if !errors.Is(err, ErrCorrupt) {
		t.Fatalf("err = %v, want ErrCorrupt", err)
	}
}

func TestRotationAndReplayOrder(t *testing.T) {
	dir := t.TempDir()
	l := open(t, dir, Options{SegmentSize: 100})
	const n = 50
	for i := 0; i < n; i++ {
		if err := l.Append([]byte(fmt.Sprintf("entry-%03d", i))); err != nil {
			t.Fatal(err)
		}
	}
	if len(l.Segments()) < 5 {
		t.Fatalf("only %d segments", len(l.Segments()))
	}
	got := collect(t, l, 0)
	if len(got) != n {
		t.Fatalf("got %d records", len(got))
	}
	for i, p := range got {
		if string(p) != fmt.Sprintf("entry-%03d", i) {
			t.Fatalf("record %d = %q", i, p)
		}
	}
	_ = l.Close()
}

func TestExplicitRotateAndRemoveBefore(t *testing.T) {
	dir := t.TempDir()
	l := open(t, dir, Options{})
	_ = l.Append([]byte("old-1"))
	_ = l.Append([]byte("old-2"))
	id, err := l.Rotate()
	if err != nil || id != 2 {
		t.Fatalf("Rotate = %d, %v", id, err)
	}
	_ = l.Append([]byte("new-1"))

	// Rotating an empty active segment is a no-op.
	l2, _ := l.Rotate()
	l3, _ := l.Rotate()
	if l2 != 3 || l3 != 3 {
		t.Fatalf("rotate ids %d %d", l2, l3)
	}

	if err := l.RemoveBefore(id); err != nil {
		t.Fatal(err)
	}
	got := collect(t, l, 0)
	if len(got) != 1 || string(got[0]) != "new-1" {
		t.Fatalf("after RemoveBefore got %q", got)
	}
	if _, err := os.Stat(filepath.Join(dir, segmentName(1))); !os.IsNotExist(err) {
		t.Fatalf("segment 1 still exists: %v", err)
	}
	// The active segment is never removed.
	if err := l.RemoveBefore(1000); err != nil {
		t.Fatal(err)
	}
	if segs := l.Segments(); len(segs) != 1 || segs[0] != l.ActiveSegment() {
		t.Fatalf("segments = %v", segs)
	}
	_ = l.Close()
}

func TestReplayFrom(t *testing.T) {
	dir := t.TempDir()
	l := open(t, dir, Options{})
	_ = l.Append([]byte("a"))
	id, _ := l.Rotate()
	_ = l.Append([]byte("b"))
	got := collect(t, l, id)
	if len(got) != 1 || string(got[0]) != "b" {
		t.Fatalf("got %q", got)
	}
	_ = l.Close()
}

func TestReplayCallbackErrorStops(t *testing.T) {
	l := open(t, t.TempDir(), Options{})
	for i := 0; i < 5; i++ {
		_ = l.Append([]byte{byte(i)})
	}
	stop := errors.New("stop")
	calls := 0
	err := l.Replay(0, func([]byte) error {
		calls++
		if calls == 3 {
			return stop
		}
		return nil
	})
	if !errors.Is(err, stop) || calls != 3 {
		t.Fatalf("err=%v calls=%d", err, calls)
	}
	_ = l.Close()
}

func TestClosedLog(t *testing.T) {
	l := open(t, t.TempDir(), Options{})
	_ = l.Close()
	if err := l.Append([]byte("x")); !errors.Is(err, ErrClosed) {
		t.Fatalf("Append err = %v", err)
	}
	if err := l.Sync(); !errors.Is(err, ErrClosed) {
		t.Fatalf("Sync err = %v", err)
	}
	if _, err := l.Rotate(); !errors.Is(err, ErrClosed) {
		t.Fatalf("Rotate err = %v", err)
	}
	if err := l.Close(); err != nil {
		t.Fatalf("second Close = %v", err)
	}
}

func TestLargeRecord(t *testing.T) {
	l := open(t, t.TempDir(), Options{SegmentSize: 1 << 10})
	big := bytes.Repeat([]byte("0123456789"), 50000)
	if err := l.Append(big); err != nil {
		t.Fatal(err)
	}
	got := collect(t, l, 0)
	if len(got) != 1 || !bytes.Equal(got[0], big) {
		t.Fatal("large record mismatch")
	}
	_ = l.Close()
}

func TestSyncEveryWrite(t *testing.T) {
	l := open(t, t.TempDir(), Options{SyncEveryWrite: true})
	if err := l.Append([]byte("durable")); err != nil {
		t.Fatal(err)
	}
	_ = l.Close()
}

func TestIgnoresForeignFiles(t *testing.T) {
	dir := t.TempDir()
	_ = os.WriteFile(filepath.Join(dir, "notes.txt"), []byte("hi"), 0o644)
	_ = os.WriteFile(filepath.Join(dir, "abc.wal"), []byte("hi"), 0o644)
	l := open(t, dir, Options{})
	_ = l.Append([]byte("x"))
	if got := collect(t, l, 0); len(got) != 1 {
		t.Fatalf("got %q", got)
	}
	_ = l.Close()
}

func TestConcurrentAppend(t *testing.T) {
	l := open(t, t.TempDir(), Options{SegmentSize: 4 << 10})
	var wg sync.WaitGroup
	const workers, per = 8, 200
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < per; i++ {
				if err := l.Append([]byte(fmt.Sprintf("w%d-%d", w, i))); err != nil {
					t.Error(err)
					return
				}
			}
		}(w)
	}
	wg.Wait()
	if got := collect(t, l, 0); len(got) != workers*per {
		t.Fatalf("got %d records, want %d", len(got), workers*per)
	}
	_ = l.Close()
}
