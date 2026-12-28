package raft

import "testing"

func TestReadIndexConfirmedByQuorum(t *testing.T) {
	c := newCluster(t, 3, clusterOpts{})
	l := c.waitLeader()
	idx, _ := c.propose("w")
	c.tickUntil(50, "applied", func() bool { return c.appliedEverywhere(idx) })
	if err := l.n.ReadIndex([]byte("r1")); err != nil {
		t.Fatal(err)
	}
	c.settle()
	if len(l.reads) != 1 || string(l.reads[0].Context) != "r1" {
		t.Fatalf("reads = %+v", l.reads)
	}
	if l.reads[0].Index < idx {
		t.Fatalf("read index %d is behind the last write %d", l.reads[0].Index, idx)
	}
}

func TestReadIndexRefusedBeforeFirstCommitInTerm(t *testing.T) {
	n, _ := NewNode(Config{ID: 1, Peers: []uint64{1, 2, 3}, ElectionTick: 10, HeartbeatTick: 1, Storage: NewMemoryStorage()})
	n.Campaign()
	_ = n.Step(Message{Type: MsgVoteResp, From: 2, To: 1, Term: 1})
	if n.Status().State != Leader {
		t.Fatal("expected leadership")
	}
	if err := n.ReadIndex([]byte("early")); err != ErrReadNotReady {
		t.Fatalf("err = %v, want ErrReadNotReady", err)
	}
}

func TestReadIndexNeedsQuorumNotJustLeader(t *testing.T) {
	c := newCluster(t, 3, clusterOpts{})
	l := c.waitLeader()
	idx, _ := c.propose("w")
	c.tickUntil(50, "applied", func() bool { return c.appliedEverywhere(idx) })
	c.isolate(l.id)
	if err := l.n.ReadIndex([]byte("stale")); err != nil {
		t.Fatal(err)
	}
	c.settle()
	if len(l.reads) != 0 {
		t.Fatalf("isolated leader served a read: %+v", l.reads)
	}
}

func TestReadIndexOnFollowerFails(t *testing.T) {
	c := newCluster(t, 3, clusterOpts{})
	l := c.waitLeader()
	for _, id := range c.allIDs() {
		if id != l.id {
			if err := c.nodes[id].n.ReadIndex(nil); err != ErrNotLeader {
				t.Fatalf("err = %v", err)
			}
		}
	}
}

func TestReadIndexSingleNode(t *testing.T) {
	c := newCluster(t, 1, clusterOpts{})
	l := c.waitLeader()
	c.tick(2)
	if err := l.n.ReadIndex([]byte("solo")); err != nil {
		t.Fatal(err)
	}
	c.settle()
	if len(l.reads) != 1 {
		t.Fatalf("reads = %+v", l.reads)
	}
}

func TestConcurrentReadsAreAllReleased(t *testing.T) {
	c := newCluster(t, 5, clusterOpts{})
	l := c.waitLeader()
	idx, _ := c.propose("w")
	c.tickUntil(50, "applied", func() bool { return c.appliedEverywhere(idx) })
	for i := 0; i < 5; i++ {
		if err := l.n.ReadIndex([]byte{byte('a' + i)}); err != nil {
			t.Fatal(err)
		}
	}
	c.settle()
	if len(l.reads) != 5 {
		t.Fatalf("released %d of 5 reads", len(l.reads))
	}
}
