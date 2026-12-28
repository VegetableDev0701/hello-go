package raft

import (
	"reflect"
	"testing"
)

// FuzzDecodeMessage: arbitrary network bytes never crash the decoder, and a
// message that decodes is stable under re-encoding.
func FuzzDecodeMessage(f *testing.F) {
	f.Add((&Message{Type: MsgApp, From: 1, To: 2, Term: 3, Entries: []Entry{{Term: 3, Index: 1, Data: []byte("x")}}}).Encode())
	f.Add((&Message{Type: MsgSnap, From: 1, To: 2, Term: 3, Snapshot: &Snapshot{Index: 5, Term: 2, Peers: []uint64{1, 2}, Data: []byte("d")}}).Encode())
	f.Add((&Message{Type: MsgVote, From: 2, To: 1, Term: 9, LogTerm: 8, Index: 7}).Encode())
	f.Add([]byte{})
	f.Add([]byte{byte(MsgApp), 1, 2, 3, 0, 0, 0, 0, 0, 0xff, 0xff, 0xff, 0xff, 0x0f})
	f.Fuzz(func(t *testing.T, data []byte) {
		m, err := DecodeMessage(data)
		if err != nil {
			return
		}
		again, err := DecodeMessage(m.Encode())
		if err != nil {
			t.Fatalf("a decoded message did not re-decode: %v", err)
		}
		if !reflect.DeepEqual(m, again) {
			t.Fatalf("message changed across an encode/decode cycle:\n%+v\n%+v", m, again)
		}
	})
}

func FuzzDecodeConfChange(f *testing.F) {
	f.Add(ConfChange{Type: ConfAddNode, NodeID: 4, Context: []byte("10.0.0.4:7000")}.Encode())
	f.Add([]byte{1})
	f.Fuzz(func(t *testing.T, data []byte) {
		cc, err := DecodeConfChange(data)
		if err != nil {
			return
		}
		if again, err := DecodeConfChange(cc.Encode()); err != nil || !reflect.DeepEqual(cc, again) {
			t.Fatalf("unstable: %+v vs %+v (%v)", cc, again, err)
		}
	})
}

func FuzzDecodeEntriesAndSnapshot(f *testing.F) {
	f.Add(EncodeEntries([]Entry{{Term: 1, Index: 1, Data: []byte("a")}}))
	f.Add(EncodeSnapshot(Snapshot{Index: 3, Term: 1, Peers: []uint64{1}, Data: []byte("s")}))
	f.Add([]byte{0xff, 0xff, 0xff, 0xff, 0x0f})
	f.Fuzz(func(t *testing.T, data []byte) {
		_, _ = DecodeEntries(data)
		_, _ = DecodeSnapshot(data)
	})
}
