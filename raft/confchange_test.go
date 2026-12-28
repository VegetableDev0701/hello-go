package raft

import (
	"fmt"
	"testing"
)

func containsID(ids []uint64, id uint64) bool {
	for _, x := range ids {
		if x == id {
			return true
		}
	}
	return false
}

func TestAddNodeCatchesUpAndCounts(t *testing.T) {
	c := newCluster(t, 3, clusterOpts{preVote: true})
	l := c.waitLeader()
	var last uint64
	for i := 0; i < 15; i++ {
		last, _ = c.propose(fmt.Sprintf("pre-%d", i))
	}
	c.tickUntil(50, "applied", func() bool { return c.appliedEverywhere(last) })

	c.peers = append(c.peers, 4)
	c.addNode(4, c.peers)
	idx, _, err := l.n.ProposeConfChange(ConfChange{Type: ConfAddNode, NodeID: 4})
	if err != nil {
		t.Fatal(err)
	}
	c.settle()
	c.tickUntil(100, "new node caught up", func() bool { return c.nodes[4].applied >= idx })
	for _, id := range c.allIDs() {
		if st := c.nodes[id].n.Status(); !containsID(st.Peers, 4) || len(st.Peers) != 4 {
			t.Fatalf("node %d peers = %v", id, st.Peers)
		}
	}
	// With four members the quorum is three. Keep the leader and node 4 alive,
	// stop the other two: two of four must not be able to commit.
	for _, id := range c.allIDs() {
		if id != l.id && id != 4 {
			c.crash(id)
		}
	}
	before := l.n.Status().Commit
	if _, _, err := l.n.Propose([]byte("needs-three")); err != nil {
		t.Fatal(err)
	}
	c.settle()
	c.tick(3)
	if got := l.n.Status().Commit; got != before {
		t.Fatalf("committed %d -> %d with only 2 of 4 members alive", before, got)
	}
}

func TestRemoveNodeShrinksQuorum(t *testing.T) {
	c := newCluster(t, 3, clusterOpts{})
	l := c.waitLeader()
	var victim uint64
	for _, id := range c.allIDs() {
		if id != l.id {
			victim = id
			break
		}
	}
	idx, _, err := l.n.ProposeConfChange(ConfChange{Type: ConfRemoveNode, NodeID: victim})
	if err != nil {
		t.Fatal(err)
	}
	c.settle()
	c.tickUntil(50, "removal applied on leader", func() bool { return l.applied >= idx })
	c.crash(victim)
	// Two members left: both are needed, and both are alive.
	after, _ := c.propose("after-removal")
	c.tickUntil(50, "commit with two members", func() bool { return l.applied >= after })
	if st := l.n.Status(); containsID(st.Peers, victim) || len(st.Peers) != 2 {
		t.Fatalf("peers = %v", st.Peers)
	}
}

func TestRemovedLeaderStepsDown(t *testing.T) {
	c := newCluster(t, 3, clusterOpts{})
	l := c.waitLeader()
	idx, _, err := l.n.ProposeConfChange(ConfChange{Type: ConfRemoveNode, NodeID: l.id})
	if err != nil {
		t.Fatal(err)
	}
	c.settle()
	c.tickUntil(50, "removal applied", func() bool { return l.applied >= idx })
	if l.n.Status().State == Leader {
		t.Fatal("removed leader still leads")
	}
	c.tickUntil(200, "remaining members elect a leader", func() bool {
		cur := c.leader()
		return cur != nil && cur.id != l.id
	})
}

func TestOnlyOneConfChangeInFlight(t *testing.T) {
	c := newCluster(t, 3, clusterOpts{})
	l := c.waitLeader()
	c.tick(3)
	c.peers = append(c.peers, 4, 5)
	_, _, err1 := l.n.ProposeConfChange(ConfChange{Type: ConfAddNode, NodeID: 4})
	_, _, err2 := l.n.ProposeConfChange(ConfChange{Type: ConfAddNode, NodeID: 5})
	if err1 != nil || err2 != nil {
		t.Fatalf("errs: %v %v", err1, err2)
	}
	c.settle()
	c.tick(10)
	confs := 0
	for _, e := range c.nodes[l.id].sm {
		if e.Type == EntryConfChange {
			confs++
		}
	}
	if confs != 1 {
		t.Fatalf("%d membership entries were accepted, want exactly 1", confs)
	}
}

func TestRestartRestoresMembershipFromLog(t *testing.T) {
	c := newCluster(t, 3, clusterOpts{})
	l := c.waitLeader()
	c.peers = append(c.peers, 4)
	c.addNode(4, c.peers)
	idx, _, _ := l.n.ProposeConfChange(ConfChange{Type: ConfAddNode, NodeID: 4})
	c.settle()
	c.tickUntil(100, "applied", func() bool { return c.appliedEverywhere(idx) })
	follower := c.allIDs()[0]
	if follower == l.id {
		follower = c.allIDs()[1]
	}
	c.crash(follower)
	c.restart(follower)
	if st := c.nodes[follower].n.Status(); len(st.Peers) != 4 || !containsID(st.Peers, 4) {
		t.Fatalf("membership lost on restart: %v", st.Peers)
	}
}

func TestSnapshotCarriesMembership(t *testing.T) {
	c := newCluster(t, 3, clusterOpts{})
	l := c.waitLeader()
	c.peers = append(c.peers, 4)
	c.addNode(4, c.peers)
	idx, _, _ := l.n.ProposeConfChange(ConfChange{Type: ConfAddNode, NodeID: 4})
	c.settle()
	c.tickUntil(100, "applied", func() bool { return c.appliedEverywhere(idx) })
	var last uint64
	for i := 0; i < 10; i++ {
		last, _ = c.propose(fmt.Sprintf("e%d", i))
	}
	c.tickUntil(50, "applied", func() bool { return c.appliedEverywhere(last) })
	snap := c.takeSnapshot(l.id)
	if len(snap.Peers) != 4 {
		t.Fatalf("snapshot peers = %v", snap.Peers)
	}
	c.crash(l.id)
	c.restart(l.id)
	if st := c.nodes[l.id].n.Status(); len(st.Peers) != 4 {
		t.Fatalf("peers after restart from snapshot = %v", st.Peers)
	}
}

func TestRemovedNodeCannotDisruptCluster(t *testing.T) {
	c := newCluster(t, 3, clusterOpts{preVote: true, checkQuorum: true})
	l := c.waitLeader()
	var victim uint64
	for _, id := range c.allIDs() {
		if id != l.id {
			victim = id
			break
		}
	}
	idx, _, _ := l.n.ProposeConfChange(ConfChange{Type: ConfRemoveNode, NodeID: victim})
	c.settle()
	c.tickUntil(50, "removal applied", func() bool { return l.applied >= idx })
	term := l.n.Status().Term
	c.isolate(victim)
	c.tick(150)
	c.heal()
	c.tick(50)
	if cur := c.leader(); cur == nil || cur.id != l.id || cur.n.Status().Term != term {
		t.Fatalf("removed node disturbed the cluster:\n%s", c.dump())
	}
}
