// Package raft implements the Raft consensus algorithm as a deterministic,
// single-threaded state machine. The caller drives it with Tick, Step and
// Propose, collects work with Ready, and acknowledges it with Advance. All
// persistence goes through the Storage interface and happens before messages
// are released, so the usual "persist before reply" rule holds.
package raft

import (
	"errors"
	"fmt"

	"github.com/VegetableDev0701/hello-go/internal/codec"
)

// None is the zero node id, meaning "no node".
const None uint64 = 0

// EntryType distinguishes ordinary commands from membership changes.
type EntryType byte

// Entry types.
const (
	EntryNormal     EntryType = 0
	EntryConfChange EntryType = 1
)

// Entry is one slot in the replicated log.
type Entry struct {
	Term  uint64
	Index uint64
	Type  EntryType
	Data  []byte
}

// HardState is the part of the node state that must survive a restart.
type HardState struct {
	Term uint64
	Vote uint64
}

// Snapshot is a point-in-time image of the state machine up to Index.
type Snapshot struct {
	Index uint64
	Term  uint64
	Peers []uint64 // voting members as of Index
	Data  []byte
}

// IsEmpty reports whether the snapshot carries no state.
func (s Snapshot) IsEmpty() bool { return s.Index == 0 }

// MessageType enumerates the RPCs exchanged between nodes, plus a few local
// pseudo-messages used to drive the state machine.
type MessageType byte

// Message types.
const (
	MsgHup MessageType = iota + 1
	MsgBeat
	MsgProp
	MsgApp
	MsgAppResp
	MsgVote
	MsgVoteResp
	MsgPreVote
	MsgPreVoteResp
	MsgSnap
	MsgHeartbeat
	MsgHeartbeatResp
	MsgCheckQuorum
	MsgTransferLeader
	MsgTimeoutNow
	MsgReadIndex
	MsgReadIndexResp
)

var msgNames = map[MessageType]string{
	MsgHup: "Hup", MsgBeat: "Beat", MsgProp: "Prop", MsgApp: "App", MsgAppResp: "AppResp",
	MsgVote: "Vote", MsgVoteResp: "VoteResp", MsgPreVote: "PreVote", MsgPreVoteResp: "PreVoteResp",
	MsgSnap: "Snap", MsgHeartbeat: "Heartbeat", MsgHeartbeatResp: "HeartbeatResp",
	MsgCheckQuorum: "CheckQuorum", MsgTransferLeader: "TransferLeader", MsgTimeoutNow: "TimeoutNow",
	MsgReadIndex: "ReadIndex", MsgReadIndexResp: "ReadIndexResp",
}

func (t MessageType) String() string {
	if s, ok := msgNames[t]; ok {
		return s
	}
	return fmt.Sprintf("Msg(%d)", byte(t))
}

// isLocal reports whether the message type never crosses the network.
func (t MessageType) isLocal() bool {
	switch t {
	case MsgHup, MsgBeat, MsgCheckQuorum:
		return true
	}
	return false
}

func isResponse(t MessageType) bool {
	switch t {
	case MsgAppResp, MsgVoteResp, MsgPreVoteResp, MsgHeartbeatResp, MsgReadIndexResp:
		return true
	}
	return false
}

// Message is the single wire and local message shape.
type Message struct {
	Type       MessageType
	From, To   uint64
	Term       uint64
	LogTerm    uint64
	Index      uint64
	Commit     uint64
	Reject     bool
	RejectHint uint64
	Context    []byte
	Entries    []Entry
	Snapshot   *Snapshot
}

// ConfChangeType is a membership operation.
type ConfChangeType byte

// Membership operations.
const (
	ConfAddNode ConfChangeType = iota + 1
	ConfRemoveNode
)

// ConfChange is the payload of an EntryConfChange entry. Context is opaque to
// Raft; the server layer uses it to carry the new member's network address.
type ConfChange struct {
	Type    ConfChangeType
	NodeID  uint64
	Context []byte
}

// Encode serialises the change.
func (c ConfChange) Encode() []byte {
	b := codec.AppendUvarint([]byte{byte(c.Type)}, c.NodeID)
	return codec.AppendBytes(b, c.Context)
}

// DecodeConfChange parses the output of ConfChange.Encode.
func DecodeConfChange(b []byte) (ConfChange, error) {
	r := codec.NewReader(b)
	c := ConfChange{Type: ConfChangeType(r.Byte()), NodeID: r.Uvarint()}
	if ctx := r.Bytes(); len(ctx) > 0 {
		c.Context = append([]byte(nil), ctx...)
	}
	if r.Err() != nil || r.Len() != 0 || (c.Type != ConfAddNode && c.Type != ConfRemoveNode) || c.NodeID == None {
		return ConfChange{}, errors.New("raft: malformed conf change")
	}
	return c, nil
}

// ---- wire encoding ----

func appendEntry(dst []byte, e Entry) []byte {
	dst = codec.AppendUvarint(dst, e.Term)
	dst = codec.AppendUvarint(dst, e.Index)
	dst = append(dst, byte(e.Type))
	return codec.AppendBytes(dst, e.Data)
}

func readEntry(r *codec.Reader) Entry {
	e := Entry{Term: r.Uvarint(), Index: r.Uvarint(), Type: EntryType(r.Byte())}
	e.Data = append([]byte(nil), r.Bytes()...)
	return e
}

// EncodeEntries serialises a slice of entries.
func EncodeEntries(es []Entry) []byte {
	b := codec.AppendUvarint(nil, uint64(len(es)))
	for _, e := range es {
		b = appendEntry(b, e)
	}
	return b
}

// DecodeEntries parses the output of EncodeEntries.
func DecodeEntries(b []byte) ([]Entry, error) {
	r := codec.NewReader(b)
	es := readEntries(r)
	if r.Err() != nil {
		return nil, r.Err()
	}
	return es, nil
}

func readEntries(r *codec.Reader) []Entry {
	n := r.Uvarint()
	if r.Err() != nil || n > uint64(r.Len()) {
		if r.Err() == nil {
			// a count larger than the bytes left can only be corrupt
			_ = r.Bytes()
		}
		return nil
	}
	es := make([]Entry, 0, n)
	for i := uint64(0); i < n && r.Err() == nil; i++ {
		es = append(es, readEntry(r))
	}
	return es
}

func appendSnapshot(dst []byte, s Snapshot) []byte {
	dst = codec.AppendUvarint(dst, s.Index)
	dst = codec.AppendUvarint(dst, s.Term)
	dst = codec.AppendUvarint(dst, uint64(len(s.Peers)))
	for _, p := range s.Peers {
		dst = codec.AppendUvarint(dst, p)
	}
	return codec.AppendBytes(dst, s.Data)
}

func readSnapshot(r *codec.Reader) Snapshot {
	s := Snapshot{Index: r.Uvarint(), Term: r.Uvarint()}
	n := r.Uvarint()
	if r.Err() == nil && n > uint64(r.Len()) {
		_ = r.Bytes()
		return Snapshot{}
	}
	for i := uint64(0); i < n && r.Err() == nil; i++ {
		s.Peers = append(s.Peers, r.Uvarint())
	}
	s.Data = append([]byte(nil), r.Bytes()...)
	return s
}

// EncodeSnapshot serialises a snapshot.
func EncodeSnapshot(s Snapshot) []byte { return appendSnapshot(nil, s) }

// DecodeSnapshot parses the output of EncodeSnapshot.
func DecodeSnapshot(b []byte) (Snapshot, error) {
	r := codec.NewReader(b)
	s := readSnapshot(r)
	if r.Err() != nil {
		return Snapshot{}, r.Err()
	}
	return s, nil
}

// Encode serialises the message for the network.
func (m *Message) Encode() []byte {
	b := []byte{byte(m.Type)}
	for _, v := range []uint64{m.From, m.To, m.Term, m.LogTerm, m.Index, m.Commit, m.RejectHint} {
		b = codec.AppendUvarint(b, v)
	}
	flags := byte(0)
	if m.Reject {
		flags |= 1
	}
	if m.Snapshot != nil {
		flags |= 2
	}
	b = append(b, flags)
	b = codec.AppendBytes(b, m.Context)
	b = codec.AppendUvarint(b, uint64(len(m.Entries)))
	for _, e := range m.Entries {
		b = appendEntry(b, e)
	}
	if m.Snapshot != nil {
		b = appendSnapshot(b, *m.Snapshot)
	}
	return b
}

// DecodeMessage parses the output of Message.Encode.
func DecodeMessage(b []byte) (Message, error) {
	r := codec.NewReader(b)
	m := Message{Type: MessageType(r.Byte())}
	m.From, m.To, m.Term = r.Uvarint(), r.Uvarint(), r.Uvarint()
	m.LogTerm, m.Index, m.Commit, m.RejectHint = r.Uvarint(), r.Uvarint(), r.Uvarint(), r.Uvarint()
	flags := r.Byte()
	m.Reject = flags&1 != 0
	if ctx := r.Bytes(); len(ctx) > 0 {
		m.Context = append([]byte(nil), ctx...)
	}
	n := r.Uvarint()
	if r.Err() == nil && n > uint64(r.Len()) {
		return Message{}, errors.New("raft: entry count exceeds message size")
	}
	for i := uint64(0); i < n && r.Err() == nil; i++ {
		m.Entries = append(m.Entries, readEntry(r))
	}
	if flags&2 != 0 {
		s := readSnapshot(r)
		m.Snapshot = &s
	}
	if r.Err() != nil {
		return Message{}, r.Err()
	}
	if r.Len() != 0 {
		return Message{}, errors.New("raft: trailing bytes in message")
	}
	if _, ok := msgNames[m.Type]; !ok || m.Type.isLocal() {
		return Message{}, fmt.Errorf("raft: bad message type %d", byte(m.Type))
	}
	return m, nil
}
