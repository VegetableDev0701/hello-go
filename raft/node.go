package raft

import (
	"fmt"
	"sort"
)

// SoftState is the volatile leadership view; it is not persisted.
type SoftState struct {
	Lead  uint64
	State StateType
}

// Ready is a batch of work for the application, produced by Node.Ready.
// Everything the node needed to persist before sending Messages has already
// been written to Storage, so Messages can be sent immediately.
type Ready struct {
	// SoftState is non-nil when leader or role changed since the last Ready.
	SoftState *SoftState
	// Messages must be delivered to their destinations (loss is tolerated).
	Messages []Message
	// CommittedEntries must be applied to the state machine, in order.
	CommittedEntries []Entry
	// Snapshot, when non-nil, must be restored into the state machine before
	// anything else; it replaces all earlier state.
	Snapshot *Snapshot
	// ReadStates answer earlier ReadIndex calls.
	ReadStates []ReadState
}

// Status is a read-only summary for diagnostics and tests.
type Status struct {
	ID       uint64
	Term     uint64
	Vote     uint64
	Lead     uint64
	State    StateType
	Commit   uint64
	Applied  uint64
	LastIdx  uint64
	Peers    []uint64
	Progress map[uint64]ProgressStatus
}

// ProgressStatus is the leader's view of one follower.
type ProgressStatus struct {
	Match uint64
	Next  uint64
	State string
}

// Node is a single Raft participant. It is not safe for concurrent use:
// serialise calls from one goroutine.
type Node struct {
	r         *raft
	prevSoft  SoftState
	sentFirst bool
}

// NewNode creates a node from cfg, restoring state from cfg.Storage.
func NewNode(cfg Config) (*Node, error) {
	r, err := newRaft(cfg)
	if err != nil {
		return nil, err
	}
	return &Node{r: r}, nil
}

func (n *Node) soft() SoftState { return SoftState{Lead: n.r.lead, State: n.r.state} }

// Tick advances the logical clock by one tick.
func (n *Node) Tick() {
	n.r.tick()
	n.r.flushHardState()
}

// Campaign makes the node start an election now.
func (n *Node) Campaign() {
	_ = n.r.Step(Message{From: n.r.id, Type: MsgHup})
	n.r.flushHardState()
}

// Propose appends data to the log. It only works on the leader and returns
// the index and term the entry was given; it commits later and is delivered
// through Ready.CommittedEntries.
func (n *Node) Propose(data []byte) (index, term uint64, err error) {
	return n.propose(Entry{Type: EntryNormal, Data: data})
}

// ProposeBatch appends several commands as one replication round. It returns
// the index of the first entry; the rest follow contiguously.
func (n *Node) ProposeBatch(data [][]byte) (firstIndex, term uint64, err error) {
	if n.r.state != Leader {
		return 0, 0, ErrNotLeader
	}
	if len(data) == 0 {
		return 0, 0, ErrProposalDropped
	}
	entries := make([]Entry, len(data))
	for i, d := range data {
		entries[i] = Entry{Type: EntryNormal, Data: d}
	}
	firstIndex = n.r.log.lastIndex() + 1
	if err := n.r.Step(Message{From: n.r.id, Type: MsgProp, Entries: entries}); err != nil {
		return 0, 0, err
	}
	n.r.flushHardState()
	if n.r.state != Leader {
		return 0, 0, ErrNotLeader
	}
	return firstIndex, n.r.term, nil
}

// ProposeConfChange proposes a membership change. Only one may be in flight;
// a second one is silently turned into a no-op.
func (n *Node) ProposeConfChange(cc ConfChange) (index, term uint64, err error) {
	return n.propose(Entry{Type: EntryConfChange, Data: cc.Encode()})
}

func (n *Node) propose(e Entry) (uint64, uint64, error) {
	if n.r.state != Leader {
		return 0, 0, ErrNotLeader
	}
	index := n.r.log.lastIndex() + 1
	if err := n.r.Step(Message{From: n.r.id, Type: MsgProp, Entries: []Entry{e}}); err != nil {
		return 0, 0, err
	}
	n.r.flushHardState()
	if n.r.state != Leader {
		return 0, 0, ErrNotLeader
	}
	return index, n.r.term, nil
}

// ReadIndex starts a linearizable read. When the leader has confirmed it is
// still the leader, a ReadState carrying ctx appears in a later Ready.
func (n *Node) ReadIndex(ctx []byte) error {
	if n.r.state != Leader {
		return ErrNotLeader
	}
	err := n.r.Step(Message{From: n.r.id, Type: MsgReadIndex, Context: ctx})
	n.r.flushHardState()
	return err
}

// TransferLeadership asks the leader to hand leadership to another member.
func (n *Node) TransferLeadership(to uint64) error {
	if n.r.state != Leader {
		return ErrNotLeader
	}
	_ = n.r.Step(Message{From: to, Type: MsgTransferLeader})
	return nil
}

// Step delivers a message received from another node.
func (n *Node) Step(m Message) error {
	if m.Type.isLocal() {
		return ErrStepLocal
	}
	err := n.r.Step(m)
	n.r.flushHardState()
	return err
}

// ApplyConfChange must be called by the application when it applies an
// EntryConfChange entry, so the node starts using the new membership.
func (n *Node) ApplyConfChange(cc ConfChange) {
	n.r.applyConf(cc)
	n.r.flushHardState()
}

// HasReady reports whether Ready would return anything.
func (n *Node) HasReady() bool {
	r := n.r
	return len(r.msgs) > 0 || len(r.readStates) > 0 || r.pendingSnap != nil ||
		r.log.hasNextEnts() || n.soft() != n.prevSoft || !n.sentFirst
}

// Ready returns pending work. Call Advance with the result once handled.
func (n *Node) Ready() Ready {
	r := n.r
	rd := Ready{Messages: r.msgs, ReadStates: r.readStates}
	r.msgs, r.readStates = nil, nil
	if ss := n.soft(); ss != n.prevSoft || !n.sentFirst {
		rd.SoftState = &ss
	}
	if r.pendingSnap != nil {
		rd.Snapshot = r.pendingSnap
	} else {
		rd.CommittedEntries = r.log.nextEnts()
	}
	return rd
}

// Advance tells the node a Ready was fully handled.
func (n *Node) Advance(rd Ready) {
	r := n.r
	if rd.SoftState != nil {
		n.prevSoft = *rd.SoftState
		n.sentFirst = true
	}
	if rd.Snapshot != nil {
		r.log.applied = rd.Snapshot.Index
		r.pendingSnap = nil
		return
	}
	if k := len(rd.CommittedEntries); k > 0 {
		r.log.appliedTo(rd.CommittedEntries[k-1].Index)
	}
}

// Term returns the current term without the cost of a full Status.
func (n *Node) Term() uint64 { return n.r.term }

// Status returns a snapshot of the node's state.
func (n *Node) Status() Status {
	r := n.r
	s := Status{
		ID: r.id, Term: r.term, Vote: r.vote, Lead: r.lead, State: r.state,
		Commit: r.log.committed, Applied: r.log.applied, LastIdx: r.log.lastIndex(),
		Peers: append([]uint64(nil), r.peers...),
	}
	if r.state == Leader {
		s.Progress = map[uint64]ProgressStatus{}
		ids := make([]uint64, 0, len(r.prs))
		for id := range r.prs {
			ids = append(ids, id)
		}
		sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
		for _, id := range ids {
			p := r.prs[id]
			s.Progress[id] = ProgressStatus{Match: p.match, Next: p.next, State: p.state.String()}
		}
	}
	return s
}

func (s Status) String() string {
	return fmt.Sprintf("node %d %v term=%d lead=%d commit=%d applied=%d last=%d peers=%v",
		s.ID, s.State, s.Term, s.Lead, s.Commit, s.Applied, s.LastIdx, s.Peers)
}
