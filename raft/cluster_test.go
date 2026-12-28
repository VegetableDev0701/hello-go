package raft

import (
	"bytes"
	"fmt"
	"math/rand"
	"sort"
	"testing"
)

// testNode is one simulated server: a raft Node plus a durable storage and a
// replicated state machine that survive crashes.
type testNode struct {
	id      uint64
	initial []uint64 // peers the node was first started with
	st      Storage
	n       *Node
	sm      []Entry // every applied entry, in order
	applied uint64  // state machine's applied index (durable)
	down    bool
	reads   []ReadState
}

type edge struct{ from, to uint64 }

// cluster simulates the network between nodes with a manual clock. Message
// delivery is deterministic for a given seed.
type cluster struct {
	t        testing.TB
	cfg      Config // template
	peers    []uint64
	nodes    map[uint64]*testNode
	queue    []Message
	blocked  map[edge]bool
	dropRate float64
	rnd      *rand.Rand
	leaders  map[uint64]uint64 // term -> leader id (election safety)

	// Storage hooks: by default nodes use MemoryStorage that survives crashes.
	// Tests can supply file-backed storage that is closed and reopened on restart.
	newStorage func(id uint64) Storage
	reopen     func(id uint64, old Storage) Storage
}

type clusterOpts struct {
	preVote, checkQuorum bool
	seed                 int64
	electionTick         int
}

func newCluster(t testing.TB, n int, o clusterOpts) *cluster {
	t.Helper()
	return newClusterWith(t, n, o, nil)
}

// newClusterWith lets setup adjust the cluster before any node is created.
func newClusterWith(t testing.TB, n int, o clusterOpts, setup func(*cluster)) *cluster {
	t.Helper()
	if o.seed == 0 {
		o.seed = 1
	}
	if o.electionTick == 0 {
		o.electionTick = 10
	}
	c := &cluster{
		t:       t,
		nodes:   map[uint64]*testNode{},
		blocked: map[edge]bool{},
		rnd:     rand.New(rand.NewSource(o.seed)),
		leaders: map[uint64]uint64{},
		cfg: Config{
			ElectionTick: o.electionTick, HeartbeatTick: 1,
			PreVote: o.preVote, CheckQuorum: o.checkQuorum,
		},
	}
	if setup != nil {
		setup(c)
	}
	for i := 1; i <= n; i++ {
		c.peers = append(c.peers, uint64(i))
	}
	for _, id := range c.peers {
		c.addNode(id, c.peers)
	}
	return c
}

func (c *cluster) nodeConfig(id uint64, peers []uint64, st Storage, applied uint64) Config {
	cfg := c.cfg
	cfg.ID, cfg.Peers, cfg.Storage, cfg.Applied = id, peers, st, applied
	cfg.Seed = int64(id)*7919 + c.rnd.Int63n(1000)
	return cfg
}

func (c *cluster) addNode(id uint64, peers []uint64) *testNode {
	var st Storage = NewMemoryStorage()
	if c.newStorage != nil {
		st = c.newStorage(id)
	}
	n, err := NewNode(c.nodeConfig(id, peers, st, 0))
	if err != nil {
		c.t.Fatalf("NewNode(%d): %v", id, err)
	}
	tn := &testNode{id: id, initial: peers, st: st, n: n}
	c.nodes[id] = tn
	return tn
}

func (c *cluster) crash(id uint64) { c.nodes[id].down = true }

// restart rebuilds the node from its durable storage and state machine.
func (c *cluster) restart(id uint64) {
	tn := c.nodes[id]
	if c.reopen != nil {
		tn.st = c.reopen(id, tn.st)
	}
	n, err := NewNode(c.nodeConfig(id, tn.initial, tn.st, tn.applied))
	if err != nil {
		c.t.Fatalf("restart %d: %v", id, err)
	}
	tn.n, tn.down = n, false
}

func (c *cluster) isolate(id uint64) {
	for _, o := range c.allIDs() {
		if o != id {
			c.blocked[edge{id, o}] = true
			c.blocked[edge{o, id}] = true
		}
	}
}

// partition splits the cluster: nodes in different groups cannot talk.
func (c *cluster) partition(groups ...[]uint64) {
	group := map[uint64]int{}
	for gi, g := range groups {
		for _, id := range g {
			group[id] = gi
		}
	}
	for _, a := range c.allIDs() {
		for _, b := range c.allIDs() {
			if a != b && group[a] != group[b] {
				c.blocked[edge{a, b}] = true
			}
		}
	}
}

func (c *cluster) heal() { c.blocked = map[edge]bool{} }

func (c *cluster) allIDs() []uint64 {
	ids := make([]uint64, 0, len(c.nodes))
	for id := range c.nodes {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids
}

// handleReady applies one Ready of a node and queues its messages.
func (c *cluster) handleReady(tn *testNode) {
	rd := tn.n.Ready()
	if rd.Snapshot != nil {
		es, err := DecodeEntries(rd.Snapshot.Data)
		if err != nil {
			c.t.Fatalf("node %d: bad snapshot data: %v", tn.id, err)
		}
		tn.sm, tn.applied = es, rd.Snapshot.Index
	}
	for _, e := range rd.CommittedEntries {
		if e.Index != tn.applied+1 {
			c.t.Fatalf("node %d: applied index jumped %d -> %d", tn.id, tn.applied, e.Index)
		}
		if e.Type == EntryConfChange {
			cc, err := DecodeConfChange(e.Data)
			if err != nil {
				c.t.Fatalf("node %d: bad conf change: %v", tn.id, err)
			}
			tn.n.ApplyConfChange(cc)
		}
		tn.sm = append(tn.sm, e)
		tn.applied = e.Index
	}
	tn.reads = append(tn.reads, rd.ReadStates...)
	c.queue = append(c.queue, rd.Messages...)
	tn.n.Advance(rd)
}

func (c *cluster) deliver() bool {
	batch := c.queue
	c.queue = nil
	delivered := false
	// Shuffle within a round: the network may reorder.
	c.rnd.Shuffle(len(batch), func(i, j int) { batch[i], batch[j] = batch[j], batch[i] })
	for _, m := range batch {
		dst := c.nodes[m.To]
		if dst == nil || dst.down || c.nodes[m.From] == nil {
			continue
		}
		if c.blocked[edge{m.From, m.To}] {
			continue
		}
		if c.dropRate > 0 && c.rnd.Float64() < c.dropRate {
			continue
		}
		// Round-trip through the wire format so encoding bugs surface here.
		dec, err := DecodeMessage(m.Encode())
		if err != nil {
			c.t.Fatalf("wire round trip of %v failed: %v", m.Type, err)
		}
		_ = dst.n.Step(dec)
		delivered = true
	}
	return delivered
}

// settle runs the network until nothing is pending.
func (c *cluster) settle() {
	for iter := 0; iter < 2000; iter++ {
		progressed := false
		for _, id := range c.allIDs() {
			tn := c.nodes[id]
			if tn.down {
				continue
			}
			for tn.n.HasReady() {
				c.handleReady(tn)
				progressed = true
			}
		}
		if len(c.queue) > 0 {
			c.deliver()
			progressed = true
		}
		if !progressed {
			break
		}
	}
	c.checkInvariants()
}

// tick advances every live node by one tick and settles the network.
func (c *cluster) tick(times int) {
	for i := 0; i < times; i++ {
		for _, id := range c.allIDs() {
			if tn := c.nodes[id]; !tn.down {
				tn.n.Tick()
			}
		}
		c.settle()
	}
}

// tickUntil ticks until cond holds, failing after limit ticks.
func (c *cluster) tickUntil(limit int, what string, cond func() bool) {
	c.t.Helper()
	for i := 0; i < limit; i++ {
		if cond() {
			return
		}
		c.tick(1)
	}
	if !cond() {
		c.t.Fatalf("condition %q not reached after %d ticks\n%s", what, limit, c.dump())
	}
}

func (c *cluster) dump() string {
	var b bytes.Buffer
	for _, id := range c.allIDs() {
		tn := c.nodes[id]
		fmt.Fprintf(&b, "  %v down=%v sm=%d\n", tn.n.Status(), tn.down, len(tn.sm))
	}
	return b.String()
}

// leader returns the live leader with the highest term, or nil.
func (c *cluster) leader() *testNode {
	var best *testNode
	for _, id := range c.allIDs() {
		tn := c.nodes[id]
		if tn.down || tn.n.Status().State != Leader {
			continue
		}
		if best == nil || tn.n.Status().Term > best.n.Status().Term {
			best = tn
		}
	}
	return best
}

func (c *cluster) waitLeader() *testNode {
	c.t.Helper()
	c.tickUntil(200, "a leader", func() bool { return c.leader() != nil })
	return c.leader()
}

// propose submits data at the current leader and returns its log position.
func (c *cluster) propose(data string) (uint64, uint64) {
	c.t.Helper()
	l := c.leader()
	if l == nil {
		c.t.Fatal("propose: no leader")
	}
	idx, term, err := l.n.Propose([]byte(data))
	if err != nil {
		c.t.Fatalf("propose %q: %v", data, err)
	}
	c.settle()
	return idx, term
}

// appliedEverywhere reports whether every live node applied index idx.
func (c *cluster) appliedEverywhere(idx uint64) bool {
	for _, id := range c.allIDs() {
		tn := c.nodes[id]
		if !tn.down && tn.applied < idx {
			return false
		}
	}
	return true
}

// takeSnapshot snapshots a node's state machine into its storage.
func (c *cluster) takeSnapshot(id uint64) Snapshot {
	tn := c.nodes[id]
	s := Snapshot{Index: tn.applied, Peers: tn.n.Status().Peers, Data: EncodeEntries(tn.sm)}
	if err := tn.st.SaveSnapshot(s); err != nil {
		c.t.Fatalf("snapshot node %d at %d: %v", id, s.Index, err)
	}
	return tn.st.Snapshot()
}

// checkInvariants verifies the Raft safety properties across all nodes.
func (c *cluster) checkInvariants() {
	c.t.Helper()
	// Election safety: at most one leader per term, ever.
	for _, id := range c.allIDs() {
		tn := c.nodes[id]
		if tn.down {
			continue
		}
		s := tn.n.Status()
		if s.State != Leader {
			continue
		}
		if prev, ok := c.leaders[s.Term]; ok && prev != id {
			c.t.Fatalf("election safety violated: nodes %d and %d both led term %d\n%s", prev, id, s.Term, c.dump())
		}
		c.leaders[s.Term] = id
	}
	// State machine safety: applied sequences agree wherever they overlap.
	byIndex := map[uint64]Entry{}
	for _, id := range c.allIDs() {
		for _, e := range c.nodes[id].sm {
			if prev, ok := byIndex[e.Index]; ok {
				if prev.Term != e.Term || prev.Type != e.Type || !bytes.Equal(prev.Data, e.Data) {
					c.t.Fatalf("state machine safety violated at index %d: %+v vs %+v (node %d)\n%s", e.Index, prev, e, id, c.dump())
				}
			} else {
				byIndex[e.Index] = e
			}
		}
	}
	// Log matching: entries with the same index and term hold the same data.
	type key struct{ idx, term uint64 }
	seen := map[key][]byte{}
	for _, id := range c.allIDs() {
		tn := c.nodes[id]
		first, last := tn.st.FirstIndex(), tn.st.LastIndex()
		if last < first {
			continue
		}
		es, err := tn.st.Entries(first, last+1)
		if err != nil {
			continue
		}
		for i, e := range es {
			if e.Index != first+uint64(i) {
				c.t.Fatalf("node %d: log index gap at %d", id, e.Index)
			}
			k := key{e.Index, e.Term}
			if d, ok := seen[k]; ok && !bytes.Equal(d, e.Data) {
				c.t.Fatalf("log matching violated at (%d,%d)", e.Index, e.Term)
			}
			seen[k] = e.Data
			if i > 0 && e.Term < es[i-1].Term {
				c.t.Fatalf("node %d: terms decrease at index %d", id, e.Index)
			}
		}
	}
}
