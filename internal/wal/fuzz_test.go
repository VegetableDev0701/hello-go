package wal

import (
	"os"
	"path/filepath"
	"testing"
)

// FuzzRecovery plants arbitrary bytes as the newest segment. Open must recover
// without panicking, drop whatever is not a valid record, and leave a log that
// accepts and replays new appends.
func FuzzRecovery(f *testing.F) {
	f.Add([]byte{})
	f.Add(appendFrame(nil, []byte("good")))
	f.Add(append(appendFrame(nil, []byte("good")), 0xde, 0xad, 0xbe, 0xef, 9, 0, 0, 0))
	f.Add([]byte{0, 0, 0, 0, 0xff, 0xff, 0xff, 0x7f})
	f.Fuzz(func(t *testing.T, data []byte) {
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, segmentName(1)), data, 0o600); err != nil {
			t.Fatal(err)
		}
		l, err := Open(dir, Options{})
		if err != nil {
			t.Fatalf("Open failed on arbitrary tail bytes: %v", err)
		}
		before := 0
		if err := l.Replay(0, func([]byte) error { before++; return nil }); err != nil {
			t.Fatalf("Replay after recovery: %v", err)
		}
		if err := l.Append([]byte("fresh")); err != nil {
			t.Fatal(err)
		}
		after := 0
		var last string
		if err := l.Replay(0, func(p []byte) error { after++; last = string(p); return nil }); err != nil {
			t.Fatal(err)
		}
		if after != before+1 || last != "fresh" {
			t.Fatalf("append after recovery: %d records before, %d after, last %q", before, after, last)
		}
		_ = l.Close()
	})
}
