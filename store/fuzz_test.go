package store

import (
	"reflect"
	"testing"
)

// FuzzDecodeCommand: decoding never panics and is stable under re-encoding.
func FuzzDecodeCommand(f *testing.F) {
	f.Add(sampleCommand().Encode())
	f.Add((&Command{Kind: CmdSweep, Now: 5}).Encode())
	f.Add([]byte{})
	f.Add([]byte{1, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0xff, 0xff, 0x7f})
	f.Fuzz(func(t *testing.T, data []byte) {
		c, err := DecodeCommand(data)
		if err != nil {
			return
		}
		again, err := DecodeCommand(c.Encode())
		if err != nil {
			t.Fatalf("a decoded command did not re-decode: %v", err)
		}
		if !reflect.DeepEqual(c, again) {
			t.Fatalf("command changed across a cycle:\n%+v\n%+v", c, again)
		}
		_ = c.Validate()
	})
}

func FuzzDecodeResponse(f *testing.F) {
	f.Add((&Response{Succeeded: true, Revision: 5, Results: []MutationResult{{Kind: MutPut, HadPrev: true, Prev: []byte("p")}}}).Encode())
	f.Add([]byte{})
	f.Fuzz(func(t *testing.T, data []byte) { _, _ = DecodeResponse(data) })
}

// FuzzApply gives the state machine arbitrary committed bytes, as a corrupted
// or hostile log entry would. It must never panic, must always answer with a
// decodable response, and must advance the applied index.
func FuzzApply(f *testing.F) {
	f.Add(sampleCommand().Encode())
	f.Add(Put([]byte("k"), []byte("v"), 0).Encode())
	f.Add(DeleteRange([]byte("a"), nil).Encode())
	f.Add([]byte("garbage"))
	f.Add([]byte{})
	dir := f.TempDir()
	s, err := Open(dir, Options{LSM: smallLSM()})
	if err != nil {
		f.Fatal(err)
	}
	f.Cleanup(func() { s.Close() })
	idx := uint64(0)
	f.Fuzz(func(t *testing.T, data []byte) {
		idx++
		raw := s.Apply(idx, data)
		if _, err := DecodeResponse(raw); err != nil {
			t.Fatalf("Apply returned an undecodable response: %v", err)
		}
		if s.Applied() != idx {
			t.Fatalf("applied = %d, want %d", s.Applied(), idx)
		}
	})
}

func FuzzParseSnapshot(f *testing.F) {
	s := f.TempDir()
	st, err := Open(s, Options{LSM: smallLSM()})
	if err != nil {
		f.Fatal(err)
	}
	st.Apply(1, Put([]byte("k"), []byte("v"), 0).Encode())
	snap, _ := st.Snapshot()
	st.Close()
	f.Add(snap)
	f.Add([]byte(snapMagic))
	f.Add([]byte{})
	f.Fuzz(func(t *testing.T, data []byte) { _, _ = parseSnapshot(data) })
}
