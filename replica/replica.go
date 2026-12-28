// Package replica runs one member of a Raft group as a service. A single
// goroutine owns the Raft node: it feeds it ticks and network messages, sends
// what it produces, applies committed commands to a StateMachine, and resolves
// the proposals and reads that callers are waiting on.
package replica

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/VegetableDev0701/hello-go/raft"
	"github.com/VegetableDev0701/hello-go/transport"
)

// Member is the addresses of one group member: where peers reach it for Raft
// traffic and where clients reach its API.
type Member struct {
	RaftAddr   string `json:"raft"`
	ClientAddr string `json:"client"`
}

func (m Member) encode() []byte {
	b, _ := json.Marshal(m)
	return b
}

// decodeMember accepts the JSON form, or a bare string for the Raft address.
func decodeMember(b []byte) Member {
	var m Member
	if len(b) > 0 && b[0] == '{' && json.Unmarshal(b, &m) == nil {
		return m
	}
	return Member{RaftAddr: string(b)}
}

// StateMachine is the replicated application. All calls come from the
// replica's single apply goroutine, never concurrently.
type StateMachine interface {
	// Applied returns the highest log index whose effects are durable in the
	// state machine. The replica resumes delivery after it on restart.
	Applied() uint64
	// Apply executes the command stored at index and returns the result for
	// the proposer. It is only called with index > Applied().
	Apply(index uint64, cmd []byte) []byte
	// Snapshot serialises the state as of the last Apply.
	Snapshot() ([]byte, error)
	// Restore replaces the state with a snapshot taken at the given log index.
	Restore(index uint64, data []byte) error
}

// Errors returned to callers.
var (
	ErrStopped = errors.New("replica: stopped")
	// ErrDropped means the proposal was overwritten by a new leader and did
	// not commit; retrying is safe only for idempotent commands.
	ErrDropped = errors.New("replica: proposal did not commit")
)

// NotLeaderError reports where the leader is, when known.
type NotLeaderError struct {
	LeaderID uint64
	// LeaderAddr is the leader's client API address.
	LeaderAddr string
}

func (e *NotLeaderError) Error() string {
	if e.LeaderID == raft.None {
		return "replica: not the leader (leader unknown)"
	}
	return fmt.Sprintf("replica: not the leader (leader is node %d at %s)", e.LeaderID, e.LeaderAddr)
}

// Config configures a replica.
type Config struct {
	ID uint64
	// Dir holds the Raft journal, snapshots and the membership file.
	Dir string
	// Peers maps node id to addresses for the initial members, self included.
	// Ignored once the node has persisted its own membership.
	Peers map[uint64]Member
	// Transport carries Raft messages. The replica installs its handler.
	Transport transport.Transport
	SM        StateMachine

	TickInterval   time.Duration // default 100ms
	ElectionTicks  int           // default 10
	HeartbeatTicks int           // default 1
	// DisablePreVote and DisableCheckQuorum turn off the defaults.
	DisablePreVote     bool
	DisableCheckQuorum bool
	// SnapshotEvery is the number of applied entries between snapshots.
	// Default 10000; negative disables snapshots.
	SnapshotEvery int64
	// MaxBatch bounds how many proposals share one replication round. Default 128.
	MaxBatch int
	Logger   *slog.Logger
}

func (c *Config) fill() {
	if c.TickInterval <= 0 {
		c.TickInterval = 100 * time.Millisecond
	}
	if c.ElectionTicks <= 0 {
		c.ElectionTicks = 10
	}
	if c.HeartbeatTicks <= 0 {
		c.HeartbeatTicks = 1
	}
	if c.SnapshotEvery == 0 {
		c.SnapshotEvery = 10000
	}
	if c.MaxBatch <= 0 {
		c.MaxBatch = 128
	}
	if c.Logger == nil {
		c.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
}

type result struct {
	data []byte
	err  error
}

// proposal is a command waiting to commit.
type proposal struct {
	data []byte
	conf *raft.ConfChange
	done chan result // buffered, capacity 1
	term uint64
}

func (p *proposal) finish(data []byte, err error) {
	select {
	case p.done <- result{data, err}:
	default:
	}
}

type readReq struct {
	id        uint64
	index     uint64 // commit index the read must wait for
	confirmed bool   // the leader proved it still leads
	done      chan error
}

// Replica is one running Raft member.
type Replica struct {
	cfg  Config
	node *raft.Node
	st   *raft.FileStorage
	sm   StateMachine
	tr   transport.Transport
	log  *slog.Logger

	inbox   chan raft.Message
	propCh  chan *proposal
	readCh  chan *readReq
	adminCh chan func()
	stopCh  chan struct{}
	doneCh  chan struct{}
	removed chan struct{}

	// state owned by the run goroutine
	pending     map[uint64]*proposal
	reads       map[uint64]*readReq
	deferred    []*readReq
	nextReadID  uint64
	applied     uint64
	snapIndex   uint64
	addrs       map[uint64]Member
	addrMu      sync.RWMutex // guards addrs for readers outside the run loop
	removedOnce sync.Once

	// published for other goroutines
	lead     atomic.Uint64
	term     atomic.Uint64
	state    atomic.Uint32
	appliedA atomic.Uint64
	stopped  atomic.Bool
	failure  atomic.Pointer[error]

	startOnce sync.Once
	stopOnce  sync.Once
}

// New opens storage, restores the state machine if needed, and prepares the
// replica. Call Start to run it.
func New(cfg Config) (*Replica, error) {
	cfg.fill()
	if cfg.ID == raft.None || cfg.Transport == nil || cfg.SM == nil || cfg.Dir == "" {
		return nil, errors.New("replica: ID, Dir, Transport and SM are required")
	}
	if err := os.MkdirAll(cfg.Dir, 0o755); err != nil {
		return nil, err
	}
	st, err := raft.OpenFileStorage(filepath.Join(cfg.Dir, "raft"), raft.FileStorageOptions{})
	if err != nil {
		return nil, err
	}
	addrs, err := loadMembers(filepath.Join(cfg.Dir, "members.json"))
	if err != nil {
		st.Close()
		return nil, err
	}
	if len(addrs) == 0 {
		for id, m := range cfg.Peers {
			addrs[id] = m
		}
		addrs[cfg.ID] = cfg.Peers[cfg.ID]
	}

	// A snapshot received from the leader may not have reached the state
	// machine before a crash; replay it now.
	snap := st.Snapshot()
	if snap.Index > cfg.SM.Applied() {
		if err := cfg.SM.Restore(snap.Index, snap.Data); err != nil {
			st.Close()
			return nil, fmt.Errorf("replica: restoring state machine from snapshot: %w", err)
		}
	}
	applied := max(cfg.SM.Applied(), snap.Index)
	if last := st.LastIndex(); applied > last {
		st.Close()
		return nil, fmt.Errorf("replica: state machine is at %d but the log ends at %d", applied, last)
	}

	ids := make([]uint64, 0, len(addrs))
	for id := range addrs {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	node, err := raft.NewNode(raft.Config{
		ID: cfg.ID, Peers: ids, Storage: st,
		ElectionTick: cfg.ElectionTicks, HeartbeatTick: cfg.HeartbeatTicks,
		PreVote: !cfg.DisablePreVote, CheckQuorum: !cfg.DisableCheckQuorum,
		Applied: applied,
	})
	if err != nil {
		st.Close()
		return nil, err
	}

	r := &Replica{
		cfg: cfg, node: node, st: st, sm: cfg.SM, tr: cfg.Transport, log: cfg.Logger.With("node", cfg.ID),
		inbox:   make(chan raft.Message, 4096),
		propCh:  make(chan *proposal, 1024),
		readCh:  make(chan *readReq, 1024),
		adminCh: make(chan func(), 64),
		stopCh:  make(chan struct{}),
		doneCh:  make(chan struct{}),
		removed: make(chan struct{}),
		pending: map[uint64]*proposal{},
		reads:   map[uint64]*readReq{},
		applied: applied, snapIndex: snap.Index, addrs: addrs,
	}
	r.appliedA.Store(applied)
	for id, m := range addrs {
		if id != cfg.ID {
			r.tr.AddPeer(id, m.RaftAddr)
		}
	}
	r.tr.SetHandler(func(m raft.Message) {
		select {
		case r.inbox <- m:
		default: // overloaded: Raft will retransmit
		}
	})
	return r, nil
}

// Start launches the run loop.
func (r *Replica) Start() {
	r.startOnce.Do(func() { go r.run() })
}

// Stop shuts the replica down and releases its storage. It does not close the
// transport. It is safe to call more than once.
func (r *Replica) Stop() error {
	var err error
	r.stopOnce.Do(func() {
		close(r.stopCh)
		// If Start was never called there is no loop to wait for.
		r.startOnce.Do(func() { close(r.doneCh) })
		<-r.doneCh
		err = r.st.Close()
	})
	return err
}

// Failed returns the fatal error that stopped the run loop, if any.
func (r *Replica) Failed() error {
	if p := r.failure.Load(); p != nil {
		return *p
	}
	return nil
}

// Removed is closed once this node has applied its own removal from the group.
func (r *Replica) Removed() <-chan struct{} { return r.removed }

// ID returns this node's id.
func (r *Replica) ID() uint64 { return r.cfg.ID }

// Leader returns the id of the current leader as seen by this node, or 0.
func (r *Replica) Leader() uint64 { return r.lead.Load() }

// IsLeader reports whether this node currently leads.
func (r *Replica) IsLeader() bool { return raft.StateType(r.state.Load()) == raft.Leader }

// Term returns the current term.
func (r *Replica) Term() uint64 { return r.term.Load() }

// AppliedIndex returns the last log index applied by this node.
func (r *Replica) AppliedIndex() uint64 { return r.appliedA.Load() }

// ---- calls from other goroutines ----

func (r *Replica) notLeader() error {
	id := r.lead.Load()
	return &NotLeaderError{LeaderID: id, LeaderAddr: r.memberOf(id).ClientAddr}
}

func (r *Replica) memberOf(id uint64) Member {
	r.addrMu.RLock()
	defer r.addrMu.RUnlock()
	return r.addrs[id]
}

// Member returns the addresses recorded for a node.
func (r *Replica) Member(id uint64) (Member, bool) {
	r.addrMu.RLock()
	defer r.addrMu.RUnlock()
	m, ok := r.addrs[id]
	return m, ok
}

// Propose replicates cmd and returns the state machine's result once the
// command has been applied on this node. Only the leader accepts proposals.
func (r *Replica) Propose(ctx context.Context, cmd []byte) ([]byte, error) {
	p := &proposal{data: cmd, done: make(chan result, 1)}
	select {
	case r.propCh <- p:
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-r.stopCh:
		return nil, ErrStopped
	}
	return r.await(ctx, p)
}

func (r *Replica) await(ctx context.Context, p *proposal) ([]byte, error) {
	select {
	case res := <-p.done:
		return res.data, res.err
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-r.doneCh:
		return nil, ErrStopped
	}
}

// ReadBarrier blocks until a linearizable read is safe: the leader confirmed
// it still leads and this node applied everything committed before the call.
func (r *Replica) ReadBarrier(ctx context.Context) error {
	req := &readReq{done: make(chan error, 1)}
	select {
	case r.readCh <- req:
	case <-ctx.Done():
		return ctx.Err()
	case <-r.stopCh:
		return ErrStopped
	}
	select {
	case err := <-req.done:
		return err
	case <-ctx.Done():
		return ctx.Err()
	case <-r.doneCh:
		return ErrStopped
	}
}

func (r *Replica) callAdmin(ctx context.Context, f func() error) error {
	errc := make(chan error, 1)
	select {
	case r.adminCh <- func() { errc <- f() }:
	case <-ctx.Done():
		return ctx.Err()
	case <-r.stopCh:
		return ErrStopped
	}
	select {
	case err := <-errc:
		return err
	case <-ctx.Done():
		return ctx.Err()
	case <-r.doneCh:
		return ErrStopped
	}
}

// Status describes the replica for operators and tests.
type Status struct {
	raft.Status
	Addrs map[uint64]Member
}

// Status returns a consistent snapshot of the node.
func (r *Replica) Status(ctx context.Context) (Status, error) {
	var out Status
	err := r.callAdmin(ctx, func() error {
		out.Status = r.node.Status()
		out.Addrs = map[uint64]Member{}
		for id, m := range r.addrs {
			out.Addrs[id] = m
		}
		return nil
	})
	return out, err
}

// AddMember adds a voting member and waits for the change to be applied.
func (r *Replica) AddMember(ctx context.Context, id uint64, m Member) error {
	return r.changeMembers(ctx, raft.ConfChange{Type: raft.ConfAddNode, NodeID: id, Context: m.encode()})
}

// RemoveMember removes a voting member and waits for the change to be applied.
func (r *Replica) RemoveMember(ctx context.Context, id uint64) error {
	return r.changeMembers(ctx, raft.ConfChange{Type: raft.ConfRemoveNode, NodeID: id})
}

func (r *Replica) changeMembers(ctx context.Context, cc raft.ConfChange) error {
	p := &proposal{conf: &cc, done: make(chan result, 1)}
	select {
	case r.propCh <- p:
	case <-ctx.Done():
		return ctx.Err()
	case <-r.stopCh:
		return ErrStopped
	}
	_, err := r.await(ctx, p)
	return err
}

// TransferLeadership asks the leader to hand over to node id and waits until
// that node is leading (or the context ends).
func (r *Replica) TransferLeadership(ctx context.Context, id uint64) error {
	if err := r.callAdmin(ctx, func() error { return r.node.TransferLeadership(id) }); err != nil {
		if errors.Is(err, raft.ErrNotLeader) {
			return r.notLeader()
		}
		return err
	}
	for r.lead.Load() != id {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(5 * time.Millisecond):
		}
	}
	return nil
}

// ---- the run loop ----

func (r *Replica) fatal(err error) {
	r.log.Error("fatal replica error", "err", err)
	r.failure.Store(&err)
}

func (r *Replica) run() {
	defer close(r.doneCh)
	ticker := time.NewTicker(r.cfg.TickInterval)
	defer ticker.Stop()
	defer r.failAll(ErrStopped)

	for {
		if r.Failed() != nil {
			return
		}
		select {
		case <-r.stopCh:
			return
		case <-ticker.C:
			r.node.Tick()
			r.retryDeferred()
		case m := <-r.inbox:
			_ = r.node.Step(m)
		case p := <-r.propCh:
			r.propose(p)
		case q := <-r.readCh:
			r.startRead(q)
		case f := <-r.adminCh:
			f()
		}
		for r.node.HasReady() {
			if !r.handleReady() {
				return
			}
		}
	}
}

// propose gathers the waiting proposals into one replication round.
func (r *Replica) propose(first *proposal) {
	batch := []*proposal{first}
collect:
	for len(batch) < r.cfg.MaxBatch {
		select {
		case p := <-r.propCh:
			batch = append(batch, p)
		default:
			break collect
		}
	}
	var cmds []*proposal
	for _, p := range batch {
		if p.conf != nil {
			r.proposeConf(p)
		} else {
			cmds = append(cmds, p)
		}
	}
	if len(cmds) == 0 {
		return
	}
	data := make([][]byte, len(cmds))
	for i, p := range cmds {
		data[i] = p.data
	}
	idx, term, err := r.node.ProposeBatch(data)
	if err != nil {
		for _, p := range cmds {
			p.finish(nil, r.mapProposeErr(err))
		}
		return
	}
	for i, p := range cmds {
		p.term = term
		r.pending[idx+uint64(i)] = p
	}
}

func (r *Replica) proposeConf(p *proposal) {
	idx, term, err := r.node.ProposeConfChange(*p.conf)
	if err != nil {
		p.finish(nil, r.mapProposeErr(err))
		return
	}
	p.term = term
	r.pending[idx] = p
}

func (r *Replica) mapProposeErr(err error) error {
	if errors.Is(err, raft.ErrNotLeader) {
		lead := r.node.Status().Lead
		return &NotLeaderError{LeaderID: lead, LeaderAddr: r.addrs[lead].ClientAddr}
	}
	return err
}

// ---- linearizable reads ----

func (r *Replica) startRead(q *readReq) {
	r.nextReadID++
	q.id = r.nextReadID
	if err := r.node.ReadIndex(strconv.AppendUint(nil, q.id, 10)); err != nil {
		switch {
		case errors.Is(err, raft.ErrReadNotReady):
			r.deferred = append(r.deferred, q) // leader has no commit in its term yet
		case errors.Is(err, raft.ErrNotLeader):
			q.done <- r.mapProposeErr(err)
		default:
			q.done <- err
		}
		return
	}
	r.reads[q.id] = q
}

func (r *Replica) retryDeferred() {
	if len(r.deferred) == 0 {
		return
	}
	waiting := r.deferred
	r.deferred = nil
	for _, q := range waiting {
		r.startRead(q)
	}
}

func (r *Replica) releaseReads() {
	for id, q := range r.reads {
		if q.confirmed && q.index <= r.applied {
			q.done <- nil
			delete(r.reads, id)
		}
	}
}

// ---- ready handling ----

func (r *Replica) handleReady() bool {
	rd := r.node.Ready()
	if rd.SoftState != nil {
		r.lead.Store(rd.SoftState.Lead)
		r.state.Store(uint32(rd.SoftState.State))
		if rd.SoftState.State != raft.Leader {
			// Reads waiting on a leadership confirmation will never get one.
			for id, q := range r.reads {
				q.done <- r.mapProposeErr(raft.ErrNotLeader)
				delete(r.reads, id)
			}
		}
	}
	r.term.Store(r.node.Term())

	if rd.Snapshot != nil {
		if err := r.sm.Restore(rd.Snapshot.Index, rd.Snapshot.Data); err != nil {
			r.fatal(fmt.Errorf("restoring snapshot at %d: %w", rd.Snapshot.Index, err))
			return false
		}
		r.applied, r.snapIndex = rd.Snapshot.Index, rd.Snapshot.Index
		r.appliedA.Store(r.applied)
		r.syncMembers(rd.Snapshot.Peers)
		// Everything we were waiting on below the snapshot is settled.
		for idx, p := range r.pending {
			if idx <= r.applied {
				p.finish(nil, ErrDropped)
				delete(r.pending, idx)
			}
		}
	}
	if len(rd.Messages) > 0 {
		r.tr.Send(rd.Messages)
	}
	for _, e := range rd.CommittedEntries {
		r.applyEntry(e)
		if r.Failed() != nil {
			return false
		}
	}
	for _, rs := range rd.ReadStates {
		id, err := strconv.ParseUint(string(rs.Context), 10, 64)
		if err != nil {
			continue
		}
		if q := r.reads[id]; q != nil {
			q.index, q.confirmed = rs.Index, true
		}
	}
	r.node.Advance(rd)
	r.releaseReads()
	r.maybeSnapshot()
	return true
}

func (r *Replica) applyEntry(e raft.Entry) {
	var res []byte
	switch e.Type {
	case raft.EntryConfChange:
		cc, err := raft.DecodeConfChange(e.Data)
		if err != nil {
			r.fatal(fmt.Errorf("corrupt membership entry %d: %w", e.Index, err))
			return
		}
		r.node.ApplyConfChange(cc)
		r.applyMembership(cc)
	default:
		if len(e.Data) > 0 && e.Index > r.sm.Applied() {
			res = r.sm.Apply(e.Index, e.Data)
		}
	}
	r.applied = e.Index
	r.appliedA.Store(e.Index)
	if p := r.pending[e.Index]; p != nil {
		delete(r.pending, e.Index)
		if p.term == e.Term {
			p.finish(res, nil)
		} else {
			p.finish(nil, ErrDropped)
		}
	}
}

// ---- membership ----

func (r *Replica) applyMembership(cc raft.ConfChange) {
	r.addrMu.Lock()
	switch cc.Type {
	case raft.ConfAddNode:
		r.addrs[cc.NodeID] = decodeMember(cc.Context)
	case raft.ConfRemoveNode:
		delete(r.addrs, cc.NodeID)
	}
	r.addrMu.Unlock()
	switch cc.Type {
	case raft.ConfAddNode:
		if cc.NodeID != r.cfg.ID {
			r.tr.AddPeer(cc.NodeID, decodeMember(cc.Context).RaftAddr)
		}
	case raft.ConfRemoveNode:
		if cc.NodeID == r.cfg.ID {
			r.removedOnce.Do(func() { close(r.removed) })
		} else {
			r.tr.RemovePeer(cc.NodeID)
		}
	}
	if err := r.saveMembers(); err != nil {
		r.fatal(fmt.Errorf("persisting membership: %w", err))
	}
}

// syncMembers aligns the address book with the membership in a snapshot.
func (r *Replica) syncMembers(peers []uint64) {
	keep := map[uint64]bool{}
	for _, id := range peers {
		keep[id] = true
	}
	r.addrMu.Lock()
	for id := range r.addrs {
		if !keep[id] {
			delete(r.addrs, id)
			if id != r.cfg.ID {
				r.tr.RemovePeer(id)
			}
		}
	}
	r.addrMu.Unlock()
	_ = r.saveMembers()
}

func loadMembers(path string) (map[uint64]Member, error) {
	out := map[uint64]Member{}
	b, err := os.ReadFile(path)
	if os.IsNotExist(err) {
		return out, nil
	}
	if err != nil {
		return nil, err
	}
	raw := map[string]Member{}
	if err := json.Unmarshal(b, &raw); err != nil {
		return nil, fmt.Errorf("replica: members file: %w", err)
	}
	for k, v := range raw {
		id, err := strconv.ParseUint(k, 10, 64)
		if err != nil {
			return nil, fmt.Errorf("replica: members file: bad id %q", k)
		}
		out[id] = v
	}
	return out, nil
}

func (r *Replica) saveMembers() error {
	path := filepath.Join(r.cfg.Dir, "members.json")
	raw := map[string]Member{}
	r.addrMu.RLock()
	for id, m := range r.addrs {
		raw[strconv.FormatUint(id, 10)] = m
	}
	r.addrMu.RUnlock()
	b, err := json.MarshalIndent(raw, "", "  ")
	if err != nil {
		return err
	}
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	if _, err := f.Write(b); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

// ---- snapshots ----

func (r *Replica) maybeSnapshot() {
	if r.cfg.SnapshotEvery < 0 || int64(r.applied-r.snapIndex) < r.cfg.SnapshotEvery {
		return
	}
	if err := r.snapshotNow(); err != nil {
		r.log.Error("snapshot failed", "err", err)
	}
}

func (r *Replica) snapshotNow() error {
	data, err := r.sm.Snapshot()
	if err != nil {
		return err
	}
	snap := raft.Snapshot{Index: r.applied, Peers: r.node.Status().Peers, Data: data}
	if err := r.st.SaveSnapshot(snap); err != nil {
		return err
	}
	r.snapIndex = r.applied
	r.log.Info("snapshot taken", "index", r.applied, "bytes", len(data))
	return nil
}

// failAll resolves every waiting caller when the loop exits.
func (r *Replica) failAll(err error) {
	for idx, p := range r.pending {
		p.finish(nil, err)
		delete(r.pending, idx)
	}
	for id, q := range r.reads {
		q.done <- err
		delete(r.reads, id)
	}
	for _, q := range r.deferred {
		q.done <- err
	}
	r.deferred = nil
}
