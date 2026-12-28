package replica

import (
	"context"
	"fmt"
	"testing"
	"time"
)

func TestAddMemberJoinsAndCatchesUp(t *testing.T) {
	g := newGroup(t, 3, func(c *Config) { c.SnapshotEvery = 15 })
	l := g.waitLeader()
	for i := 0; i < 40; i++ {
		g.propose(fmt.Sprintf("pre%d=1", i))
	}
	// Node 4 knows the existing members and itself.
	g.peers[4] = memberOf(4)
	g.sms[4] = newSM()
	g.start(4)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := g.leader().AddMember(ctx, 4, memberOf(4)); err != nil {
		t.Fatal(err)
	}
	_ = l
	g.propose("post=1")
	g.converged(41)
	st, _ := g.leader().Status(ctx)
	if len(st.Peers) != 4 || st.Addrs[4] != memberOf(4) {
		t.Fatalf("membership after add: %+v %+v", st.Peers, st.Addrs)
	}
}

func TestRemoveMember(t *testing.T) {
	g := newGroup(t, 3, nil)
	l := g.waitLeader()
	g.propose("x=1")
	var victim uint64
	for _, id := range g.ids() {
		if id != l.ID() {
			victim = id
			break
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := l.RemoveMember(ctx, victim); err != nil {
		t.Fatal(err)
	}
	select {
	case <-g.replica(victim).Removed():
	case <-time.After(5 * time.Second):
		t.Fatal("removed node never noticed")
	}
	g.stop(victim)
	// The remaining two are the whole group now.
	g.propose("y=2")
	st, _ := g.leader().Status(ctx)
	if len(st.Peers) != 2 {
		t.Fatalf("peers = %v", st.Peers)
	}
}

func TestMembershipSurvivesRestart(t *testing.T) {
	g := newGroup(t, 3, nil)
	g.waitLeader()
	g.peers[4] = memberOf(4)
	g.sms[4] = newSM()
	g.start(4)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := g.leader().AddMember(ctx, 4, memberOf(4)); err != nil {
		t.Fatal(err)
	}
	g.propose("x=1")
	g.converged(1)
	for _, id := range g.ids() {
		g.stop(id)
	}
	// Restart with a stale peer list: the persisted membership must win.
	g.peers = map[uint64]Member{1: memberOf(1)}
	for _, id := range g.ids() {
		g.start(id)
	}
	g.waitLeader()
	g.propose("y=1")
	st, err := g.leader().Status(ctx)
	if err != nil || len(st.Peers) != 4 {
		t.Fatalf("peers after restart = %v, %v", st.Peers, err)
	}
	g.converged(2)
}

func TestMemberRemovedLeaderHandsOver(t *testing.T) {
	g := newGroup(t, 3, nil)
	l := g.waitLeader()
	g.propose("x=1")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := l.RemoveMember(ctx, l.ID()); err != nil {
		t.Fatal(err)
	}
	eventually(t, 10*time.Second, "another leader", func() bool {
		nl := g.leader()
		return nl != nil && nl.ID() != l.ID()
	})
	g.propose("y=1")
}
