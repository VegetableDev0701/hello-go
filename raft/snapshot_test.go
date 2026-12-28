package raft

import (
	"fmt"
	"testing"
)

func TestLaggingFollowerReceivesSnapshot(t *testing.T) {
	c := newCluster(t, 3, clusterOpts{})
	l := c.waitLeader()
	var victim uint64
	for _, id := range c.allIDs() {
		if id != l.id {
			victim = id
			break
		}
	}
	c.crash(victim)
	var last uint64
	for i := 0; i < 40; i++ {
		last, _ = c.propose(fmt.Sprintf("entry-%d", i))
	}
	c.tickUntil(50, "live nodes applied", func() bool { return c.appliedEverywhere(last) })
	snap := c.takeSnapshot(l.id) // compacts the leader's log
	if snap.Index < last {
		t.Fatalf("snapshot at %d, wanted at least %d", snap.Index, last)
	}
	// The other live follower snapshots too, so only the snapshot can help.
	for _, id := range c.allIDs() {
		if id != l.id && id != victim {
			c.takeSnapshot(id)
		}
	}

	c.restart(victim)
	c.tickUntil(100, "victim restored from snapshot", func() bool { return c.nodes[victim].applied >= last })
	if got := len(c.nodes[victim].sm); got != int(last) {
		t.Fatalf("victim state machine has %d entries, want %d", got, last)
	}
	// And it keeps following normally afterwards.
	idx, _ := c.propose("after-snapshot")
	c.tickUntil(50, "post-snapshot entry", func() bool { return c.appliedEverywhere(idx) })
}

func TestSnapshotNotSentToNodeThatIsAlreadyCurrent(t *testing.T) {
	c := newCluster(t, 3, clusterOpts{})
	l := c.waitLeader()
	var last uint64
	for i := 0; i < 10; i++ {
		last, _ = c.propose(fmt.Sprintf("e%d", i))
	}
	c.tickUntil(50, "applied", func() bool { return c.appliedEverywhere(last) })
	c.takeSnapshot(l.id)
	c.tick(20)
	for _, id := range c.allIDs() {
		if tn := c.nodes[id]; tn.n.Status().Applied != tn.applied {
			t.Fatalf("node %d: raft applied %d vs state machine %d", id, tn.n.Status().Applied, tn.applied)
		}
	}
}

func TestRestartFromOwnSnapshot(t *testing.T) {
	c := newCluster(t, 3, clusterOpts{})
	c.waitLeader()
	var last uint64
	for i := 0; i < 30; i++ {
		last, _ = c.propose(fmt.Sprintf("e%d", i))
	}
	c.tickUntil(50, "applied", func() bool { return c.appliedEverywhere(last) })
	id := c.allIDs()[1]
	c.takeSnapshot(id)
	c.crash(id)
	c.restart(id)
	st := c.nodes[id].n.Status()
	if st.Applied != last {
		t.Fatalf("applied after restart = %d, want %d", st.Applied, last)
	}
	idx, _ := c.propose("post-restart")
	c.tickUntil(50, "applied", func() bool { return c.appliedEverywhere(idx) })
}

func TestSnapshotRestoreIgnoredWhenLogAlreadyHasIt(t *testing.T) {
	st := NewMemoryStorage()
	_ = st.Append(ents(1, 1, 10))
	n, _ := NewNode(Config{ID: 2, Peers: []uint64{1, 2, 3}, ElectionTick: 10, HeartbeatTick: 1, Storage: st})
	snap := Snapshot{Index: 6, Term: 1, Peers: []uint64{1, 2, 3}, Data: []byte("d")}
	_ = n.Step(Message{Type: MsgSnap, From: 1, To: 2, Term: 1, Snapshot: &snap})
	rd := n.Ready()
	if rd.Snapshot != nil {
		t.Fatal("snapshot for entries already in the log was installed")
	}
	if n.Status().Commit != 6 {
		t.Fatalf("commit = %d, want fast-forward to 6", n.Status().Commit)
	}
	if st.LastIndex() != 10 {
		t.Fatal("log was truncated")
	}
}

func TestSnapshotOlderThanCommitIsIgnored(t *testing.T) {
	st := NewMemoryStorage()
	_ = st.Append(ents(1, 1, 10))
	n, _ := NewNode(Config{ID: 2, Peers: []uint64{1, 2, 3}, ElectionTick: 10, HeartbeatTick: 1, Storage: st, Applied: 8})
	snap := Snapshot{Index: 5, Term: 1, Peers: []uint64{1, 2, 3}}
	_ = n.Step(Message{Type: MsgSnap, From: 1, To: 2, Term: 1, Snapshot: &snap})
	var resp *Message
	for _, m := range n.Ready().Messages {
		m := m
		if m.Type == MsgAppResp {
			resp = &m
		}
	}
	if resp == nil || resp.Index != 8 {
		t.Fatalf("reply = %+v, want ack of the commit index 8", resp)
	}
}

func TestLeaderRetriesLostSnapshot(t *testing.T) {
	c := newCluster(t, 3, clusterOpts{})
	l := c.waitLeader()
	var victim uint64
	for _, id := range c.allIDs() {
		if id != l.id {
			victim = id
			break
		}
	}
	c.crash(victim)
	var last uint64
	for i := 0; i < 20; i++ {
		last, _ = c.propose(fmt.Sprintf("e%d", i))
	}
	c.tickUntil(50, "applied", func() bool { return c.appliedEverywhere(last) })
	c.takeSnapshot(l.id)
	for _, id := range c.allIDs() {
		if id != l.id && id != victim {
			c.takeSnapshot(id)
		}
	}
	c.restart(victim)
	// Drop everything for a while: the first snapshot is lost.
	c.dropRate = 1
	c.tick(8)
	c.dropRate = 0
	c.tickUntil(150, "snapshot retried", func() bool { return c.nodes[victim].applied >= last })
}
