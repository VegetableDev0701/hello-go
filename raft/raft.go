package raft

import (
	"errors"
	"fmt"
	"math/rand"
	"sort"
)

// StateType is a node's role.
type StateType byte

// Roles.
const (
	Follower StateType = iota
	PreCandidate
	Candidate
	Leader
)

func (s StateType) String() string {
	return [...]string{"Follower", "PreCandidate", "Candidate", "Leader"}[s]
}

// Errors reported to callers.
var (
	ErrNotLeader       = errors.New("raft: not the leader")
	ErrProposalDropped = errors.New("raft: proposal dropped")
	ErrReadNotReady    = errors.New("raft: leader has not committed an entry in its term yet")
	ErrStepLocal       = errors.New("raft: cannot step a local message from the network")
)

// Config configures a node.
type Config struct {
	ID uint64
	// Peers are the voting members when the node starts without a snapshot,
	// including this node.
	Peers []uint64
	// ElectionTick is the number of ticks without hearing from a leader before
	// a follower campaigns. The actual timeout is randomised in [n, 2n).
	ElectionTick int
	// HeartbeatTick is the number of ticks between leader heartbeats; it must
	// be smaller than ElectionTick.
	HeartbeatTick int
	Storage       Storage
	// Applied is the last log index the application already applied, so
	// committed entries up to it are not delivered again. Zero for a fresh node.
	Applied uint64
	// PreVote makes candidates test the water before bumping their term.
	PreVote bool
	// CheckQuorum makes a leader step down when it loses contact with a quorum.
	CheckQuorum bool
	// MaxEntriesPerMsg bounds the entries in one append. Default 64.
	MaxEntriesPerMsg int
	// Seed seeds the election timeout randomisation. Default: the node id.
	Seed int64
}

func (c *Config) validate() error {
	switch {
	case c.ID == None:
		return errors.New("raft: node id must not be zero")
	case c.Storage == nil:
		return errors.New("raft: storage is required")
	case c.HeartbeatTick <= 0 || c.ElectionTick <= c.HeartbeatTick:
		return errors.New("raft: need 0 < HeartbeatTick < ElectionTick")
	}
	return nil
}

const campaignTransfer = "transfer"

// snapRetryRounds is how many heartbeat rounds a leader waits for a snapshot
// acknowledgement before sending it again.
const snapRetryRounds = 3

type readReq struct {
	index uint64
	ctx   []byte
	acks  map[uint64]bool
}

// ReadState is the result of a ReadIndex request: a read is linearizable once
// the application has applied entries up to Index.
type ReadState struct {
	Index   uint64
	Context []byte
}

type raft struct {
	id    uint64
	term  uint64
	vote  uint64
	lead  uint64
	state StateType

	log   *raftLog
	peers []uint64 // sorted voting members, self included when a member
	prs   map[uint64]*progress
	votes map[uint64]bool

	msgs        []Message
	readStates  []ReadState
	pending     []*readReq
	pendingSnap *Snapshot

	electionElapsed  int
	heartbeatElapsed int
	electionTimeout  int
	heartbeatTimeout int
	randomTimeout    int

	leadTransferee   uint64
	pendingConfIndex uint64

	preVote     bool
	checkQuorum bool
	maxMsgEnts  int
	rnd         *rand.Rand
	st          Storage
	persisted   HardState
}

func newRaft(c Config) (*raft, error) {
	if err := c.validate(); err != nil {
		return nil, err
	}
	if c.MaxEntriesPerMsg <= 0 {
		c.MaxEntriesPerMsg = 64
	}
	seed := c.Seed
	if seed == 0 {
		seed = int64(c.ID)
	}
	r := &raft{
		id:               c.ID,
		log:              newLog(c.Storage),
		prs:              map[uint64]*progress{},
		electionTimeout:  c.ElectionTick,
		heartbeatTimeout: c.HeartbeatTick,
		preVote:          c.PreVote,
		checkQuorum:      c.CheckQuorum,
		maxMsgEnts:       c.MaxEntriesPerMsg,
		rnd:              rand.New(rand.NewSource(seed)),
		st:               c.Storage,
	}
	hs, err := c.Storage.InitialState()
	if err != nil {
		return nil, err
	}
	r.term, r.vote, r.persisted = hs.Term, hs.Vote, hs

	peers := c.Peers
	if snap := c.Storage.Snapshot(); !snap.IsEmpty() {
		peers = snap.Peers
	}
	r.setPeers(peers)

	if c.Applied > 0 {
		if c.Applied < r.log.applied || c.Applied > r.log.lastIndex() {
			return nil, fmt.Errorf("raft: applied index %d is outside the log [%d, %d]", c.Applied, r.log.applied, r.log.lastIndex())
		}
		// Committed membership changes the application already saw must be
		// reflected in the voting set.
		for i := r.log.applied + 1; i <= c.Applied; i++ {
			ents, err := r.log.st.Entries(i, i+1)
			if err != nil {
				return nil, err
			}
			if ents[0].Type == EntryConfChange {
				cc, err := DecodeConfChange(ents[0].Data)
				if err != nil {
					return nil, err
				}
				r.applyConf(cc)
			}
		}
		r.log.commitTo(c.Applied)
		r.log.appliedTo(c.Applied)
	}
	r.becomeFollower(r.term, None)
	return r, nil
}

func (r *raft) setPeers(ids []uint64) {
	seen := map[uint64]bool{}
	r.peers = r.peers[:0]
	for _, id := range ids {
		if id != None && !seen[id] {
			seen[id] = true
			r.peers = append(r.peers, id)
		}
	}
	sort.Slice(r.peers, func(i, j int) bool { return r.peers[i] < r.peers[j] })
}

func (r *raft) quorum() int { return len(r.peers)/2 + 1 }

func (r *raft) promotable() bool {
	for _, p := range r.peers {
		if p == r.id {
			return true
		}
	}
	return false
}

func (r *raft) resetRandomTimeout() {
	r.randomTimeout = r.electionTimeout + r.rnd.Intn(r.electionTimeout)
}

// flushHardState persists term and vote if they changed. Called before
// messages are released so a reply never outruns the state backing it.
func (r *raft) flushHardState() {
	hs := HardState{Term: r.term, Vote: r.vote}
	if hs != r.persisted {
		if err := r.st.SetHardState(hs); err != nil {
			panic(fmt.Sprintf("raft: persisting hard state: %v", err))
		}
		r.persisted = hs
	}
}

// ---- role transitions ----

func (r *raft) reset(term uint64) {
	if r.term != term {
		r.term = term
		r.vote = None
	}
	r.lead = None
	r.electionElapsed, r.heartbeatElapsed = 0, 0
	r.resetRandomTimeout()
	r.leadTransferee = None
	r.votes = map[uint64]bool{}
	r.pendingConfIndex = 0
	r.pending = nil
	r.prs = map[uint64]*progress{}
	last := r.log.lastIndex()
	for _, id := range r.peers {
		r.prs[id] = &progress{next: last + 1}
		if id == r.id {
			r.prs[id].match = last
		}
	}
}

func (r *raft) becomeFollower(term, lead uint64) {
	r.reset(term)
	r.lead = lead
	r.state = Follower
}

func (r *raft) becomePreCandidate() {
	if r.state == Leader {
		panic("raft: invalid transition leader -> pre-candidate")
	}
	r.votes = map[uint64]bool{}
	r.lead = None
	r.state = PreCandidate
}

func (r *raft) becomeCandidate() {
	if r.state == Leader {
		panic("raft: invalid transition leader -> candidate")
	}
	r.reset(r.term + 1)
	r.vote = r.id
	r.state = Candidate
}

func (r *raft) becomeLeader() {
	if r.state == Follower {
		panic("raft: invalid transition follower -> leader")
	}
	r.reset(r.term)
	r.lead = r.id
	r.state = Leader
	r.prs[r.id].becomeReplicate()
	r.pendingConfIndex = r.log.lastIndex()
	// A leader may only commit entries of its own term, so it appends a no-op
	// to commit everything before it.
	r.appendEntries(Entry{Type: EntryNormal})
}

// ---- messaging ----

func (r *raft) send(m Message) {
	m.From = r.id
	switch m.Type {
	case MsgVote, MsgVoteResp, MsgPreVote, MsgPreVoteResp:
		if m.Term == 0 {
			panic(fmt.Sprintf("raft: term must be set on %v", m.Type))
		}
	default:
		if m.Term != 0 {
			panic(fmt.Sprintf("raft: term must not be set on %v", m.Type))
		}
		m.Term = r.term
	}
	r.msgs = append(r.msgs, m)
}

func (r *raft) sendAppend(to uint64) {
	pr := r.prs[to]
	if pr == nil || pr.isPaused() {
		return
	}
	prevIndex := pr.next - 1
	prevTerm, errt := r.log.term(prevIndex)
	ents, erre := r.log.entries(pr.next, r.maxMsgEnts)
	if errt != nil || erre != nil {
		// The entries the follower needs were compacted away.
		if !pr.recentActive {
			return
		}
		snap := r.st.Snapshot()
		if snap.IsEmpty() {
			return
		}
		pr.becomeSnapshot(snap.Index)
		r.send(Message{To: to, Type: MsgSnap, Snapshot: &snap})
		return
	}
	r.send(Message{To: to, Type: MsgApp, Index: prevIndex, LogTerm: prevTerm, Entries: ents, Commit: r.log.committed})
	switch pr.state {
	case stateReplicate:
		if n := len(ents); n > 0 {
			pr.optimisticUpdate(ents[n-1].Index)
		}
	case stateProbe:
		pr.probeSent = true
	}
}

func (r *raft) sendHeartbeat(to uint64, ctx []byte) {
	commit := min(r.prs[to].match, r.log.committed)
	r.send(Message{To: to, Type: MsgHeartbeat, Commit: commit, Context: ctx})
}

func (r *raft) bcastAppend() {
	for _, id := range r.peers {
		if id != r.id {
			r.sendAppend(id)
		}
	}
}

func (r *raft) bcastHeartbeat(ctx []byte) {
	for _, id := range r.peers {
		if id == r.id {
			continue
		}
		if pr := r.prs[id]; pr.state == stateSnapshot {
			pr.snapAge++
		}
		r.sendHeartbeat(id, ctx)
	}
}

// appendEntries stamps entries with the current term and the next indexes,
// stores them and updates the leader's own progress.
func (r *raft) appendEntries(es ...Entry) {
	last := r.log.lastIndex()
	for i := range es {
		es[i].Term = r.term
		es[i].Index = last + 1 + uint64(i)
	}
	if err := r.log.append(es...); err != nil {
		panic(fmt.Sprintf("raft: appending to log: %v", err))
	}
	r.prs[r.id].maybeUpdate(r.log.lastIndex())
	r.maybeCommit()
}

func (r *raft) maybeCommit() bool {
	matches := make([]uint64, 0, len(r.peers))
	for _, id := range r.peers {
		matches = append(matches, r.prs[id].match)
	}
	sort.Slice(matches, func(i, j int) bool { return matches[i] > matches[j] })
	return r.log.maybeCommit(matches[r.quorum()-1], r.term)
}

// ---- time ----

func (r *raft) tick() {
	if r.state == Leader {
		r.tickHeartbeat()
	} else {
		r.tickElection()
	}
}

func (r *raft) tickElection() {
	r.electionElapsed++
	if r.promotable() && r.electionElapsed >= r.randomTimeout {
		r.electionElapsed = 0
		_ = r.Step(Message{From: r.id, Type: MsgHup})
	}
}

func (r *raft) tickHeartbeat() {
	r.heartbeatElapsed++
	r.electionElapsed++
	if r.electionElapsed >= r.electionTimeout {
		r.electionElapsed = 0
		if r.checkQuorum {
			_ = r.Step(Message{From: r.id, Type: MsgCheckQuorum})
		}
		if r.state == Leader && r.leadTransferee != None {
			r.leadTransferee = None // transfer timed out
		}
	}
	if r.state != Leader {
		return
	}
	if r.heartbeatElapsed >= r.heartbeatTimeout {
		r.heartbeatElapsed = 0
		_ = r.Step(Message{From: r.id, Type: MsgBeat})
	}
}

// ---- elections ----

func voteRespType(t MessageType) MessageType {
	if t == MsgVote {
		return MsgVoteResp
	}
	return MsgPreVoteResp
}

func (r *raft) hup(transfer bool) {
	if r.state == Leader || !r.promotable() {
		return
	}
	// A committed but unapplied membership change would be missed by the new
	// leader's quorum arithmetic; wait until it is applied.
	if r.hasUnappliedConfChange() {
		return
	}
	if r.preVote && !transfer {
		r.campaign(true, false)
	} else {
		r.campaign(false, transfer)
	}
}

func (r *raft) hasUnappliedConfChange() bool {
	if r.log.committed <= r.log.applied {
		return false
	}
	lo := max(r.log.applied+1, r.log.firstIndex())
	ents, err := r.log.st.Entries(lo, r.log.committed+1)
	if err != nil {
		return false
	}
	for _, e := range ents {
		if e.Type == EntryConfChange {
			return true
		}
	}
	return false
}

func (r *raft) campaign(pre, transfer bool) {
	var voteMsg MessageType
	var term uint64
	if pre {
		r.becomePreCandidate()
		voteMsg, term = MsgPreVote, r.term+1
	} else {
		r.becomeCandidate()
		voteMsg, term = MsgVote, r.term
	}
	if r.poll(r.id, true) >= r.quorum() {
		// A single-member cluster wins immediately.
		if pre {
			r.campaign(false, transfer)
		} else {
			r.becomeLeader()
		}
		return
	}
	var ctx []byte
	if transfer {
		ctx = []byte(campaignTransfer)
	}
	for _, id := range r.peers {
		if id == r.id {
			continue
		}
		r.send(Message{To: id, Term: term, Type: voteMsg, Index: r.log.lastIndex(), LogTerm: r.log.lastTerm(), Context: ctx})
	}
}

// poll records a vote and returns the number of grants so far.
func (r *raft) poll(id uint64, granted bool) int {
	if _, seen := r.votes[id]; !seen {
		r.votes[id] = granted
	}
	n := 0
	for _, g := range r.votes {
		if g {
			n++
		}
	}
	return n
}

func (r *raft) rejections() int {
	n := 0
	for _, g := range r.votes {
		if !g {
			n++
		}
	}
	return n
}

// ---- the message pump ----

// Step feeds one message to the state machine.
func (r *raft) Step(m Message) error {
	switch {
	case m.Term == 0:
		// local message
	case m.Term > r.term:
		if m.Type == MsgVote || m.Type == MsgPreVote {
			force := string(m.Context) == campaignTransfer
			inLease := r.checkQuorum && r.lead != None && r.electionElapsed < r.electionTimeout
			if !force && inLease {
				return nil // a leader is alive; ignore the disruptive candidate
			}
		}
		switch {
		case m.Type == MsgPreVote:
			// A pre-vote never changes our term.
		case m.Type == MsgPreVoteResp && !m.Reject:
			// The term in a granted pre-vote is the candidate's future term.
		default:
			if m.Type == MsgApp || m.Type == MsgHeartbeat || m.Type == MsgSnap {
				r.becomeFollower(m.Term, m.From)
			} else {
				r.becomeFollower(m.Term, None)
			}
		}
	case m.Term < r.term:
		if (r.checkQuorum || r.preVote) && (m.Type == MsgHeartbeat || m.Type == MsgApp) {
			// Tell a stale leader about the newer term so it steps down.
			r.send(Message{To: m.From, Type: MsgAppResp})
		} else if m.Type == MsgPreVote {
			r.send(Message{To: m.From, Term: r.term, Type: MsgPreVoteResp, Reject: true})
		}
		return nil
	}

	switch m.Type {
	case MsgHup:
		r.hup(false)
	case MsgVote, MsgPreVote:
		r.handleVoteRequest(m)
	default:
		switch r.state {
		case Leader:
			return r.stepLeader(m)
		case Candidate, PreCandidate:
			r.stepCandidate(m)
		default:
			r.stepFollower(m)
		}
	}
	return nil
}

func (r *raft) handleVoteRequest(m Message) {
	canVote := r.vote == m.From ||
		(r.vote == None && r.lead == None) ||
		(m.Type == MsgPreVote && m.Term > r.term)
	if canVote && r.log.isUpToDate(m.Index, m.LogTerm) {
		r.send(Message{To: m.From, Term: m.Term, Type: voteRespType(m.Type)})
		if m.Type == MsgVote {
			r.electionElapsed = 0
			r.vote = m.From
		}
		return
	}
	r.send(Message{To: m.From, Term: r.term, Type: voteRespType(m.Type), Reject: true})
}

func (r *raft) stepCandidate(m Message) {
	myVoteResp := MsgVoteResp
	if r.state == PreCandidate {
		myVoteResp = MsgPreVoteResp
	}
	switch m.Type {
	case MsgApp:
		r.becomeFollower(m.Term, m.From)
		r.handleAppendEntries(m)
	case MsgHeartbeat:
		r.becomeFollower(m.Term, m.From)
		r.handleHeartbeat(m)
	case MsgSnap:
		r.becomeFollower(m.Term, m.From)
		r.handleSnapshot(m)
	case myVoteResp:
		granted := r.poll(m.From, !m.Reject)
		switch {
		case granted >= r.quorum():
			if r.state == PreCandidate {
				r.campaign(false, false)
			} else {
				r.becomeLeader()
				r.bcastAppend()
			}
		case r.rejections() >= r.quorum():
			r.becomeFollower(r.term, None)
		}
	}
}

func (r *raft) stepFollower(m Message) {
	switch m.Type {
	case MsgApp:
		r.electionElapsed = 0
		r.lead = m.From
		r.handleAppendEntries(m)
	case MsgHeartbeat:
		r.electionElapsed = 0
		r.lead = m.From
		r.handleHeartbeat(m)
	case MsgSnap:
		r.electionElapsed = 0
		r.lead = m.From
		r.handleSnapshot(m)
	case MsgTimeoutNow:
		// The leader asked us to take over: campaign immediately.
		r.hup(true)
	}
}

func (r *raft) handleAppendEntries(m Message) {
	if m.Index < r.log.committed {
		r.send(Message{To: m.From, Type: MsgAppResp, Index: r.log.committed})
		return
	}
	if lastNew, ok := r.log.maybeAppend(m.Index, m.LogTerm, m.Commit, m.Entries); ok {
		r.send(Message{To: m.From, Type: MsgAppResp, Index: lastNew})
		return
	}
	r.send(Message{To: m.From, Type: MsgAppResp, Index: m.Index, Reject: true,
		RejectHint: min(m.Index, r.log.lastIndex())})
}

func (r *raft) handleHeartbeat(m Message) {
	r.log.commitTo(m.Commit)
	r.send(Message{To: m.From, Type: MsgHeartbeatResp, Context: m.Context})
}

func (r *raft) handleSnapshot(m Message) {
	snap := *m.Snapshot
	if r.restore(snap) {
		r.send(Message{To: m.From, Type: MsgAppResp, Index: r.log.lastIndex()})
	} else {
		r.send(Message{To: m.From, Type: MsgAppResp, Index: r.log.committed})
	}
}

// restore installs a snapshot unless we already have everything in it.
func (r *raft) restore(s Snapshot) bool {
	if s.Index <= r.log.committed {
		return false
	}
	if r.log.matchTerm(s.Index, s.Term) {
		// We hold these entries already; the snapshot only fast-forwards commit.
		r.log.commitTo(s.Index)
		return false
	}
	if err := r.st.ApplySnapshot(s); err != nil {
		panic(fmt.Sprintf("raft: applying snapshot: %v", err))
	}
	r.log.restore(s)
	r.setPeers(s.Peers)
	r.prs = map[uint64]*progress{}
	for _, id := range r.peers {
		r.prs[id] = &progress{next: r.log.lastIndex() + 1}
	}
	r.pendingSnap = &s
	return true
}

// ---- leader ----

func (r *raft) stepLeader(m Message) error {
	switch m.Type {
	case MsgBeat:
		r.bcastHeartbeat(nil)
		return nil
	case MsgCheckQuorum:
		active := 0
		for _, id := range r.peers {
			pr := r.prs[id]
			if id == r.id || pr.recentActive {
				active++
			}
			if id != r.id {
				pr.recentActive = false
			}
		}
		if active < r.quorum() {
			r.becomeFollower(r.term, None)
		}
		return nil
	case MsgProp:
		return r.leaderPropose(m)
	case MsgReadIndex:
		return r.leaderReadIndex(m)
	case MsgTransferLeader:
		r.leaderTransfer(m.From)
		return nil
	}

	pr := r.prs[m.From]
	if pr == nil {
		return nil // not a member (any more)
	}
	switch m.Type {
	case MsgAppResp:
		pr.recentActive = true
		if m.Reject {
			if pr.maybeDecrTo(m.Index, m.RejectHint) {
				if pr.state == stateReplicate {
					pr.becomeProbe()
				}
				r.sendAppend(m.From)
			}
			return nil
		}
		if pr.maybeUpdate(m.Index) {
			switch {
			case pr.state == stateProbe:
				pr.becomeReplicate()
			case pr.state == stateSnapshot && pr.match >= pr.pendingSnapshot:
				pr.becomeProbe()
				pr.becomeReplicate()
			}
			if r.maybeCommit() {
				r.bcastAppend()
			} else {
				r.sendAppend(m.From)
			}
			if m.From == r.leadTransferee && pr.match == r.log.lastIndex() {
				r.send(Message{To: m.From, Type: MsgTimeoutNow})
			}
		} else if pr.state == stateSnapshot && m.Index >= pr.pendingSnapshot {
			pr.becomeProbe()
			r.sendAppend(m.From)
		}
	case MsgHeartbeatResp:
		pr.recentActive = true
		pr.probeSent = false
		if pr.state == stateSnapshot && pr.snapAge >= snapRetryRounds {
			pr.becomeProbe() // the snapshot may have been lost; try again
		}
		if pr.match < r.log.lastIndex() || pr.state == stateProbe {
			r.sendAppend(m.From)
		}
		r.ackRead(m.From, m.Context)
	}
	return nil
}

func (r *raft) leaderPropose(m Message) error {
	if len(m.Entries) == 0 {
		return ErrProposalDropped
	}
	if !r.promotable() || r.leadTransferee != None {
		return ErrProposalDropped
	}
	for i := range m.Entries {
		if m.Entries[i].Type != EntryConfChange {
			continue
		}
		if r.pendingConfIndex > r.log.applied {
			// Only one membership change may be in flight.
			m.Entries[i] = Entry{Type: EntryNormal}
			continue
		}
		r.pendingConfIndex = r.log.lastIndex() + uint64(i) + 1
	}
	r.appendEntries(m.Entries...)
	r.bcastAppend()
	return nil
}

func (r *raft) leaderTransfer(to uint64) {
	pr := r.prs[to]
	if pr == nil || to == r.id || r.leadTransferee == to {
		return
	}
	r.electionElapsed = 0
	r.leadTransferee = to
	if pr.match == r.log.lastIndex() {
		r.send(Message{To: to, Type: MsgTimeoutNow})
	} else {
		r.sendAppend(to)
	}
}

func (r *raft) committedInCurrentTerm() bool {
	return r.log.zeroTermOnErr(r.log.committed) == r.term
}

func (r *raft) leaderReadIndex(m Message) error {
	if !r.committedInCurrentTerm() {
		return ErrReadNotReady
	}
	if len(r.peers) == 1 {
		r.readStates = append(r.readStates, ReadState{Index: r.log.committed, Context: m.Context})
		return nil
	}
	r.pending = append(r.pending, &readReq{
		index: r.log.committed,
		ctx:   m.Context,
		acks:  map[uint64]bool{r.id: true},
	})
	r.bcastHeartbeat(m.Context)
	return nil
}

// ackRead counts a heartbeat acknowledgement toward pending reads; reads whose
// leadership is confirmed by a quorum are released, along with earlier ones.
func (r *raft) ackRead(from uint64, ctx []byte) {
	if len(ctx) == 0 {
		return
	}
	for i, req := range r.pending {
		if string(req.ctx) != string(ctx) {
			continue
		}
		req.acks[from] = true
		if len(req.acks) >= r.quorum() {
			for _, done := range r.pending[:i+1] {
				r.readStates = append(r.readStates, ReadState{Index: done.index, Context: done.ctx})
			}
			r.pending = append([]*readReq(nil), r.pending[i+1:]...)
		}
		return
	}
}

// applyConf changes the voting set. The application calls it (through Node)
// when a membership entry is applied.
func (r *raft) applyConf(cc ConfChange) {
	ids := append([]uint64(nil), r.peers...)
	switch cc.Type {
	case ConfAddNode:
		ids = append(ids, cc.NodeID)
	case ConfRemoveNode:
		out := ids[:0]
		for _, id := range ids {
			if id != cc.NodeID {
				out = append(out, id)
			}
		}
		ids = out
	}
	r.setPeers(ids)
	if r.state != Leader {
		return
	}
	switch cc.Type {
	case ConfAddNode:
		if r.prs[cc.NodeID] == nil {
			r.prs[cc.NodeID] = &progress{next: r.log.lastIndex() + 1, recentActive: true}
		}
	case ConfRemoveNode:
		delete(r.prs, cc.NodeID)
		if cc.NodeID == r.leadTransferee {
			r.leadTransferee = None
		}
	}
	if !r.promotable() {
		r.becomeFollower(r.term, None) // we removed ourselves
		return
	}
	if r.maybeCommit() {
		r.bcastAppend()
	}
}
