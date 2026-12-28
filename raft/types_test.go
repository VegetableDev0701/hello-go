package raft

import (
	"bytes"
	"reflect"
	"testing"
)

func TestMessageRoundTrip(t *testing.T) {
	snap := &Snapshot{Index: 40, Term: 3, Peers: []uint64{1, 2, 3}, Data: []byte("state")}
	msgs := []Message{
		{Type: MsgApp, From: 1, To: 2, Term: 5, LogTerm: 4, Index: 9, Commit: 7,
			Entries: []Entry{{Term: 5, Index: 10, Data: []byte("a")}, {Term: 5, Index: 11, Type: EntryConfChange, Data: ConfChange{Type: ConfAddNode, NodeID: 4}.Encode()}}},
		{Type: MsgAppResp, From: 2, To: 1, Term: 5, Index: 9, Reject: true, RejectHint: 4},
		{Type: MsgVote, From: 3, To: 1, Term: 6, LogTerm: 5, Index: 11},
		{Type: MsgSnap, From: 1, To: 4, Term: 5, Snapshot: snap},
		{Type: MsgHeartbeat, From: 1, To: 2, Term: 5, Commit: 3, Context: []byte("ctx")},
		{Type: MsgReadIndexResp, From: 1, To: 2, Term: 5, Index: 8, Context: []byte("req-1")},
	}
	for _, m := range msgs {
		got, err := DecodeMessage(m.Encode())
		if err != nil {
			t.Fatalf("%v: %v", m.Type, err)
		}
		if !reflect.DeepEqual(m, got) {
			t.Fatalf("%v round trip:\n got  %+v\n want %+v", m.Type, got, m)
		}
	}
}

func TestDecodeMessageRejectsDamage(t *testing.T) {
	m := Message{Type: MsgApp, From: 1, To: 2, Term: 3, Entries: []Entry{{Term: 3, Index: 1, Data: []byte("x")}}}
	enc := m.Encode()
	for i := 0; i < len(enc); i++ {
		if _, err := DecodeMessage(enc[:i]); err == nil {
			t.Fatalf("truncated at %d accepted", i)
		}
	}
	if _, err := DecodeMessage(append(enc, 1)); err == nil {
		t.Fatal("trailing byte accepted")
	}
	if _, err := DecodeMessage([]byte{byte(MsgHup), 0, 0, 0, 0, 0, 0, 0, 0, 0, 0}); err == nil {
		t.Fatal("local message type accepted off the wire")
	}
	if _, err := DecodeMessage([]byte{200}); err == nil {
		t.Fatal("unknown type accepted")
	}
	huge := []byte{byte(MsgApp), 1, 2, 3, 0, 0, 0, 0, 0, 0xff, 0xff, 0xff, 0xff, 0x0f}
	if _, err := DecodeMessage(huge); err == nil {
		t.Fatal("absurd entry count accepted")
	}
}

func TestEntriesAndSnapshotCodecs(t *testing.T) {
	es := []Entry{{Term: 1, Index: 1}, {Term: 2, Index: 2, Data: bytes.Repeat([]byte("z"), 300)}}
	got, err := DecodeEntries(EncodeEntries(es))
	if err != nil || len(got) != 2 || !bytes.Equal(got[1].Data, es[1].Data) {
		t.Fatalf("entries: %+v %v", got, err)
	}
	s := Snapshot{Index: 9, Term: 2, Peers: []uint64{1, 5}, Data: []byte("d")}
	gs, err := DecodeSnapshot(EncodeSnapshot(s))
	if err != nil || !reflect.DeepEqual(s, gs) {
		t.Fatalf("snapshot: %+v %v", gs, err)
	}
	if _, err := DecodeSnapshot([]byte{1}); err == nil {
		t.Fatal("short snapshot accepted")
	}
}

func TestConfChange(t *testing.T) {
	for _, c := range []ConfChange{
		{Type: ConfAddNode, NodeID: 7},
		{Type: ConfRemoveNode, NodeID: 300},
		{Type: ConfAddNode, NodeID: 9, Context: []byte("10.0.0.9:7000")},
	} {
		got, err := DecodeConfChange(c.Encode())
		if err != nil || !reflect.DeepEqual(got, c) {
			t.Fatalf("%+v -> %+v, %v", c, got, err)
		}
	}
	for _, bad := range [][]byte{nil, {9, 1, 0}, {1, 0, 0}, {1}, {1, 1}, {1, 1, 0, 7}, {1, 1, 5, 'a'}} {
		if _, err := DecodeConfChange(bad); err == nil {
			t.Fatalf("%v accepted", bad)
		}
	}
}

func TestMessageTypeStrings(t *testing.T) {
	if MsgAppResp.String() != "AppResp" || MessageType(99).String() != "Msg(99)" {
		t.Fatal("unexpected names")
	}
	if !MsgHup.isLocal() || MsgApp.isLocal() || !isResponse(MsgVoteResp) || isResponse(MsgVote) {
		t.Fatal("classification wrong")
	}
}
