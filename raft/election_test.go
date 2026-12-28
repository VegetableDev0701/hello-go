package raft

import "testing"

func TestSingleNodeElectsItself(t *testing.T) {
	c := newCluster(t, 1, clusterOpts{})
	l := c.waitLeader()
	if l.id != 1 {
		t.Fatalf("leader = %d", l.id)
	}
	idx, _ := c.propose("solo")
	c.tickUntil(10, "commit", func() bool { return c.appliedEverywhere(idx) })
}

func TestThreeNodesElectOneLeader(t *testing.T) {
	c := newCluster(t, 3, clusterOpts{})
	l := c.waitLeader()
	c.tick(30)
	leaders := 0
	for _, id := range c.allIDs() {
		s := c.nodes[id].n.Status()
		if s.State == Leader {
			leaders++
		} else if s.Lead != l.id || s.Term != l.n.Status().Term {
			t.Fatalf("follower %d does not follow leader %d: %v", id, l.id, s)
		}
	}
	if leaders != 1 {
		t.Fatalf("%d leaders", leaders)
	}
}

func TestLeaderCrashTriggersReelection(t *testing.T) {
	c := newCluster(t, 3, clusterOpts{})
	old := c.waitLeader()
	oldTerm := old.n.Status().Term
	c.crash(old.id)
	c.tickUntil(200, "new leader", func() bool {
		l := c.leader()
		return l != nil && l.id != old.id
	})
	if c.leader().n.Status().Term <= oldTerm {
		t.Fatal("new leader did not advance the term")
	}
}

func TestNoLeaderWithoutQuorum(t *testing.T) {
	c := newCluster(t, 3, clusterOpts{})
	l := c.waitLeader()
	for _, id := range c.allIDs() {
		if id != l.id {
			c.crash(id)
		}
	}
	c.tick(100)
	if _, _, err := l.n.Propose([]byte("x")); err != nil && err != ErrNotLeader {
		t.Fatal(err)
	}
	c.tick(50)
	for _, tn := range c.nodes {
		if tn.applied > 1 {
			t.Fatalf("node %d applied %d entries without a quorum", tn.id, tn.applied)
		}
	}
}

func TestVoteGrantedOncePerTerm(t *testing.T) {
	st := NewMemoryStorage()
	n, _ := NewNode(Config{ID: 1, Peers: []uint64{1, 2, 3}, ElectionTick: 10, HeartbeatTick: 1, Storage: st})
	vote := func(from uint64) Message {
		return Message{Type: MsgVote, From: from, To: 1, Term: 5}
	}
	_ = n.Step(vote(2))
	_ = n.Step(vote(3))
	rd := n.Ready()
	var grants, rejects int
	for _, m := range rd.Messages {
		if m.Type != MsgVoteResp {
			continue
		}
		if m.Reject {
			rejects++
		} else {
			grants++
		}
	}
	if grants != 1 || rejects != 1 {
		t.Fatalf("grants=%d rejects=%d", grants, rejects)
	}
	hs, _ := st.InitialState()
	if hs.Term != 5 || hs.Vote != 2 {
		t.Fatalf("hard state not persisted: %+v", hs)
	}
}

func TestVoteRepeatedForSameCandidate(t *testing.T) {
	n, _ := NewNode(Config{ID: 1, Peers: []uint64{1, 2, 3}, ElectionTick: 10, HeartbeatTick: 1, Storage: NewMemoryStorage()})
	req := Message{Type: MsgVote, From: 2, To: 1, Term: 3}
	_ = n.Step(req)
	_ = n.Step(req) // a retransmitted request must get the same answer
	grants := 0
	for _, m := range n.Ready().Messages {
		if m.Type == MsgVoteResp && !m.Reject {
			grants++
		}
	}
	if grants != 2 {
		t.Fatalf("grants = %d, want 2", grants)
	}
}

func TestVoteDeniedToStaleLog(t *testing.T) {
	st := NewMemoryStorage()
	_ = st.Append(ents(2, 1, 3))
	n, _ := NewNode(Config{ID: 1, Peers: []uint64{1, 2, 3}, ElectionTick: 10, HeartbeatTick: 1, Storage: st})
	cases := []struct {
		name           string
		index, logTerm uint64
		grant          bool
	}{
		{"shorter log same term", 2, 2, false},
		{"older last term", 9, 1, false},
		{"same log", 3, 2, true},
	}
	for i, tc := range cases {
		term := uint64(10 + i)
		_ = n.Step(Message{Type: MsgVote, From: 2, To: 1, Term: term, Index: tc.index, LogTerm: tc.logTerm})
		var got *Message
		for _, m := range n.Ready().Messages {
			m := m
			if m.Type == MsgVoteResp {
				got = &m
			}
		}
		if got == nil || got.Reject == tc.grant {
			t.Errorf("%s: reply %+v, want grant=%v", tc.name, got, tc.grant)
		}
	}
}

func TestCandidateStepsDownOnHigherTerm(t *testing.T) {
	n, _ := NewNode(Config{ID: 1, Peers: []uint64{1, 2, 3}, ElectionTick: 10, HeartbeatTick: 1, Storage: NewMemoryStorage()})
	n.Campaign()
	if s := n.Status(); s.State != Candidate || s.Term != 1 {
		t.Fatalf("after campaign: %v", s)
	}
	_ = n.Step(Message{Type: MsgHeartbeat, From: 2, To: 1, Term: 4})
	if s := n.Status(); s.State != Follower || s.Term != 4 || s.Lead != 2 {
		t.Fatalf("after higher-term heartbeat: %v", s)
	}
}

func TestCandidateWithMajorityRejectsReturnsToFollower(t *testing.T) {
	n, _ := NewNode(Config{ID: 1, Peers: []uint64{1, 2, 3}, ElectionTick: 10, HeartbeatTick: 1, Storage: NewMemoryStorage()})
	n.Campaign()
	_ = n.Step(Message{Type: MsgVoteResp, From: 2, To: 1, Term: 1, Reject: true})
	_ = n.Step(Message{Type: MsgVoteResp, From: 3, To: 1, Term: 1, Reject: true})
	if s := n.Status(); s.State != Follower {
		t.Fatalf("state = %v", s.State)
	}
}

func TestElectionTimeoutsAreRandomised(t *testing.T) {
	seen := map[int]bool{}
	for seed := int64(1); seed <= 20; seed++ {
		r, _ := newRaft(Config{ID: 1, Peers: []uint64{1, 2, 3}, ElectionTick: 10, HeartbeatTick: 1, Storage: NewMemoryStorage(), Seed: seed})
		if r.randomTimeout < 10 || r.randomTimeout >= 20 {
			t.Fatalf("timeout %d outside [10,20)", r.randomTimeout)
		}
		seen[r.randomTimeout] = true
	}
	if len(seen) < 4 {
		t.Fatalf("only %d distinct timeouts over 20 seeds", len(seen))
	}
}

func TestStepRejectsLocalMessages(t *testing.T) {
	n, _ := NewNode(Config{ID: 1, Peers: []uint64{1}, ElectionTick: 10, HeartbeatTick: 1, Storage: NewMemoryStorage()})
	if err := n.Step(Message{Type: MsgHup}); err != ErrStepLocal {
		t.Fatalf("err = %v", err)
	}
}

func TestConfigValidation(t *testing.T) {
	bad := []Config{
		{ID: 0, Storage: NewMemoryStorage(), ElectionTick: 10, HeartbeatTick: 1},
		{ID: 1, ElectionTick: 10, HeartbeatTick: 1},
		{ID: 1, Storage: NewMemoryStorage(), ElectionTick: 1, HeartbeatTick: 1},
		{ID: 1, Storage: NewMemoryStorage(), ElectionTick: 10, HeartbeatTick: 0},
	}
	for i, cfg := range bad {
		if _, err := NewNode(cfg); err == nil {
			t.Errorf("config %d accepted", i)
		}
	}
}
