package raft

import (
	"fmt"
	"testing"
)

func TestProposalReplicatesToAll(t *testing.T) {
	c := newCluster(t, 3, clusterOpts{})
	c.waitLeader()
	var last uint64
	for i := 0; i < 10; i++ {
		last, _ = c.propose(fmt.Sprintf("cmd-%d", i))
	}
	c.tickUntil(50, "all applied", func() bool { return c.appliedEverywhere(last) })
	for _, id := range c.allIDs() {
		tn := c.nodes[id]
		if len(tn.sm) != int(last) {
			t.Fatalf("node %d applied %d entries, want %d", id, len(tn.sm), last)
		}
	}
}

func TestProposeOnFollowerFails(t *testing.T) {
	c := newCluster(t, 3, clusterOpts{})
	l := c.waitLeader()
	for _, id := range c.allIDs() {
		if id == l.id {
			continue
		}
		if _, _, err := c.nodes[id].n.Propose([]byte("x")); err != ErrNotLeader {
			t.Fatalf("follower %d: err = %v", id, err)
		}
	}
}

func TestMinorityCannotCommit(t *testing.T) {
	c := newCluster(t, 5, clusterOpts{})
	l := c.waitLeader()
	c.tick(5)
	var minority, majority []uint64
	minority = append(minority, l.id)
	for _, id := range c.allIDs() {
		if id == l.id {
			continue
		}
		if len(minority) < 2 {
			minority = append(minority, id)
		} else {
			majority = append(majority, id)
		}
	}
	c.partition(minority, majority)
	before := l.n.Status().Commit
	_, _, err := l.n.Propose([]byte("lost"))
	if err != nil {
		t.Fatal(err)
	}
	c.settle()
	c.tick(4) // not long enough for the minority leader to be replaced yet
	if got := l.n.Status().Commit; got != before {
		t.Fatalf("minority leader advanced commit %d -> %d", before, got)
	}
}

func TestDivergentLogIsRepaired(t *testing.T) {
	c := newCluster(t, 5, clusterOpts{seed: 3})
	old := c.waitLeader()
	idx, _ := c.propose("base")
	c.tickUntil(50, "base applied", func() bool { return c.appliedEverywhere(idx) })

	// Cut the leader off together with one follower; it keeps accepting
	// proposals that can never commit.
	var buddy uint64
	for _, id := range c.allIDs() {
		if id != old.id {
			buddy = id
			break
		}
	}
	var rest []uint64
	for _, id := range c.allIDs() {
		if id != old.id && id != buddy {
			rest = append(rest, id)
		}
	}
	c.partition([]uint64{old.id, buddy}, rest)
	for i := 0; i < 3; i++ {
		if _, _, err := old.n.Propose([]byte(fmt.Sprintf("doomed-%d", i))); err != nil {
			t.Fatal(err)
		}
	}
	c.settle()

	// The majority side elects a new leader and commits different entries.
	c.tickUntil(200, "majority leader", func() bool {
		l := c.leader()
		return l != nil && l.id != old.id && l.id != buddy
	})
	var final uint64
	for i := 0; i < 4; i++ {
		final, _ = c.propose(fmt.Sprintf("kept-%d", i))
	}
	c.tickUntil(100, "majority applied", func() bool {
		for _, id := range rest {
			if c.nodes[id].applied < final {
				return false
			}
		}
		return true
	})

	c.heal()
	c.tickUntil(200, "everyone converged", func() bool { return c.appliedEverywhere(final) })
	for _, id := range c.allIDs() {
		for _, e := range c.nodes[id].sm {
			if len(e.Data) >= 6 && string(e.Data[:6]) == "doomed" {
				t.Fatalf("node %d applied an entry that was never committed: %q", id, e.Data)
			}
		}
	}
}

func TestFollowerCatchesUpAfterCrash(t *testing.T) {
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
	for i := 0; i < 25; i++ {
		last, _ = c.propose(fmt.Sprintf("while-down-%d", i))
	}
	c.restart(victim)
	c.tickUntil(100, "victim caught up", func() bool { return c.nodes[victim].applied >= last })
}

func TestRestartedNodeKeepsVoteAndTerm(t *testing.T) {
	c := newCluster(t, 3, clusterOpts{})
	c.waitLeader()
	c.tick(10)
	id := c.allIDs()[0]
	before := c.nodes[id].n.Status()
	c.crash(id)
	c.restart(id)
	after := c.nodes[id].n.Status()
	if after.Term != before.Term || after.Vote != before.Vote {
		t.Fatalf("term/vote lost across restart: %v -> %v", before, after)
	}
}

func TestLeaderRestartRejoinsAsFollower(t *testing.T) {
	c := newCluster(t, 3, clusterOpts{})
	old := c.waitLeader()
	idx, _ := c.propose("one")
	c.tickUntil(50, "applied", func() bool { return c.appliedEverywhere(idx) })
	c.crash(old.id)
	c.tickUntil(200, "new leader", func() bool { l := c.leader(); return l != nil && l.id != old.id })
	idx2, _ := c.propose("two")
	c.restart(old.id)
	c.tickUntil(100, "old leader caught up", func() bool { return c.appliedEverywhere(idx2) })
	if c.nodes[old.id].n.Status().State == Leader {
		t.Fatal("restarted node still thinks it leads")
	}
}

func TestMessageLossStillConverges(t *testing.T) {
	c := newCluster(t, 3, clusterOpts{seed: 11})
	c.dropRate = 0.3
	c.waitLeader()
	var last uint64
	for i := 0; i < 20; i++ {
		l := c.leader()
		for l == nil {
			c.tick(5)
			l = c.leader()
		}
		if idx, _, err := l.n.Propose([]byte(fmt.Sprintf("lossy-%d", i))); err == nil {
			last = idx
		}
		c.settle()
		c.tick(2)
	}
	c.dropRate = 0
	c.tickUntil(300, "converged after loss stops", func() bool { return c.appliedEverywhere(last) })
}

func TestEntriesCommittedInOrder(t *testing.T) {
	c := newCluster(t, 3, clusterOpts{})
	c.waitLeader()
	var last uint64
	for i := 0; i < 60; i++ {
		last, _ = c.propose(fmt.Sprintf("%03d", i))
	}
	c.tickUntil(100, "applied", func() bool { return c.appliedEverywhere(last) })
	for _, id := range c.allIDs() {
		prev := ""
		for _, e := range c.nodes[id].sm {
			if len(e.Data) == 0 {
				continue
			}
			if string(e.Data) <= prev {
				t.Fatalf("node %d applied %q after %q", id, e.Data, prev)
			}
			prev = string(e.Data)
		}
	}
}

func TestLargeBacklogIsBatched(t *testing.T) {
	c := newCluster(t, 3, clusterOpts{})
	c.cfg.MaxEntriesPerMsg = 8
	for _, tn := range c.nodes {
		tn.n.r.maxMsgEnts = 8
	}
	l := c.waitLeader()
	for _, id := range c.allIDs() {
		if id != l.id {
			c.crash(id)
			defer c.restart(id)
			break
		}
	}
	var last uint64
	for i := 0; i < 100; i++ {
		last, _ = c.propose(fmt.Sprintf("batch-%d", i))
	}
	c.tickUntil(100, "leader+one applied", func() bool { return l.applied >= last })
}

func TestProposeBatch(t *testing.T) {
	c := newCluster(t, 3, clusterOpts{})
	l := c.waitLeader()
	first, term, err := l.n.ProposeBatch([][]byte{[]byte("a"), []byte("b"), []byte("c")})
	if err != nil {
		t.Fatal(err)
	}
	c.settle()
	c.tickUntil(50, "batch applied", func() bool { return c.appliedEverywhere(first + 2) })
	for _, id := range c.allIDs() {
		sm := c.nodes[id].sm
		for i, want := range []string{"a", "b", "c"} {
			e := sm[first-1+uint64(i)]
			if string(e.Data) != want || e.Term != term || e.Index != first+uint64(i) {
				t.Fatalf("node %d entry %d = %+v", id, i, e)
			}
		}
	}
	if _, _, err := l.n.ProposeBatch(nil); err != ErrProposalDropped {
		t.Fatalf("empty batch err = %v", err)
	}
	for _, id := range c.allIDs() {
		if id != l.id {
			if _, _, err := c.nodes[id].n.ProposeBatch([][]byte{[]byte("x")}); err != ErrNotLeader {
				t.Fatalf("follower batch err = %v", err)
			}
		}
	}
}
