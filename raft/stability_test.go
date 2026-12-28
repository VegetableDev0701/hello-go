package raft

import "testing"

func TestPreVotePreventsTermInflation(t *testing.T) {
	c := newCluster(t, 3, clusterOpts{preVote: true})
	l := c.waitLeader()
	c.tick(10)
	termBefore := l.n.Status().Term

	var lone uint64
	for _, id := range c.allIDs() {
		if id != l.id {
			lone = id
			break
		}
	}
	c.isolate(lone)
	c.tick(200) // many election timeouts while cut off
	if got := c.nodes[lone].n.Status().Term; got != termBefore {
		t.Fatalf("isolated node inflated its term %d -> %d despite pre-vote", termBefore, got)
	}
	c.heal()
	c.tick(30)
	if cur := c.leader(); cur == nil || cur.id != l.id || cur.n.Status().Term != termBefore {
		t.Fatalf("rejoining node disrupted the leader:\n%s", c.dump())
	}
}

func TestWithoutPreVoteIsolatedNodeInflatesTerm(t *testing.T) {
	c := newCluster(t, 3, clusterOpts{})
	l := c.waitLeader()
	c.tick(10)
	termBefore := l.n.Status().Term
	var lone uint64
	for _, id := range c.allIDs() {
		if id != l.id {
			lone = id
			break
		}
	}
	c.isolate(lone)
	c.tick(200)
	if c.nodes[lone].n.Status().Term <= termBefore {
		t.Fatal("expected term inflation without pre-vote")
	}
}

func TestCheckQuorumDeposesIsolatedLeader(t *testing.T) {
	c := newCluster(t, 3, clusterOpts{checkQuorum: true, preVote: true})
	l := c.waitLeader()
	c.tick(5)
	c.isolate(l.id)
	c.tickUntil(100, "isolated leader steps down", func() bool {
		return l.n.Status().State != Leader
	})
	c.tickUntil(200, "majority elects another", func() bool {
		cur := c.leader()
		return cur != nil && cur.id != l.id
	})
}

func TestLeaseBlocksDisruptiveVoteRequests(t *testing.T) {
	c := newCluster(t, 3, clusterOpts{checkQuorum: true})
	l := c.waitLeader()
	c.tick(5)
	var follower uint64
	for _, id := range c.allIDs() {
		if id != l.id {
			follower = id
			break
		}
	}
	fn := c.nodes[follower].n
	// A vote request from a node that cannot hear the leader arrives while the
	// follower still has a live leader: it must be ignored, not adopted.
	termBefore := fn.Status().Term
	_ = fn.Step(Message{Type: MsgVote, From: 99, To: follower, Term: termBefore + 5, Index: 1000, LogTerm: termBefore})
	if got := fn.Status().Term; got != termBefore {
		t.Fatalf("follower adopted term %d from a disruptive candidate", got)
	}
	for _, m := range fn.Ready().Messages {
		if m.Type == MsgVoteResp {
			t.Fatalf("follower answered a vote request inside the leader lease: %+v", m)
		}
	}
}

func TestStaleLeaderStepsDownOnNewerTerm(t *testing.T) {
	c := newCluster(t, 3, clusterOpts{preVote: true, checkQuorum: true})
	old := c.waitLeader()
	c.isolate(old.id)
	c.tickUntil(200, "new leader elected", func() bool {
		l := c.leader()
		return l != nil && l.id != old.id && l.n.Status().Term > old.n.Status().Term
	})
	c.heal()
	c.tickUntil(100, "old leader demoted", func() bool { return old.n.Status().State == Follower })
}

func TestLeaderTransfer(t *testing.T) {
	c := newCluster(t, 3, clusterOpts{preVote: true, checkQuorum: true})
	l := c.waitLeader()
	idx, _ := c.propose("before")
	c.tickUntil(50, "applied", func() bool { return c.appliedEverywhere(idx) })
	var target uint64
	for _, id := range c.allIDs() {
		if id != l.id {
			target = id
			break
		}
	}
	if err := l.n.TransferLeadership(target); err != nil {
		t.Fatal(err)
	}
	c.settle()
	c.tickUntil(50, "target leads", func() bool {
		cur := c.leader()
		return cur != nil && cur.id == target
	})
	if l.n.Status().State == Leader {
		t.Fatal("old leader still leads")
	}
	idx2, _ := c.propose("after")
	c.tickUntil(50, "applied again", func() bool { return c.appliedEverywhere(idx2) })
}

func TestLeaderTransferToLaggingFollowerCatchesUpFirst(t *testing.T) {
	c := newCluster(t, 3, clusterOpts{})
	l := c.waitLeader()
	var target uint64
	for _, id := range c.allIDs() {
		if id != l.id {
			target = id
			break
		}
	}
	c.crash(target)
	var last uint64
	for i := 0; i < 5; i++ {
		last, _ = c.propose("x")
	}
	c.restart(target)
	_ = l.n.TransferLeadership(target)
	c.settle()
	c.tickUntil(100, "target leads", func() bool {
		cur := c.leader()
		return cur != nil && cur.id == target
	})
	if c.nodes[target].n.Status().LastIdx < last {
		t.Fatal("new leader is missing committed entries")
	}
}

func TestProposalsDroppedDuringTransfer(t *testing.T) {
	c := newCluster(t, 3, clusterOpts{})
	l := c.waitLeader()
	c.tick(5)
	var target uint64
	for _, id := range c.allIDs() {
		if id != l.id {
			target = id
			break
		}
	}
	c.isolate(target) // transfer cannot complete
	_ = l.n.TransferLeadership(target)
	if _, _, err := l.n.Propose([]byte("x")); err != ErrProposalDropped {
		t.Fatalf("err = %v, want ErrProposalDropped", err)
	}
}

func TestTransferFromFollowerRejected(t *testing.T) {
	c := newCluster(t, 3, clusterOpts{})
	l := c.waitLeader()
	for _, id := range c.allIDs() {
		if id != l.id {
			if err := c.nodes[id].n.TransferLeadership(l.id); err != ErrNotLeader {
				t.Fatalf("err = %v", err)
			}
		}
	}
}
