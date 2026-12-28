package replica

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/VegetableDev0701/hello-go/transport"
)

func TestGroupElectsAndReplicates(t *testing.T) {
	g := newGroup(t, 3, nil)
	g.waitLeader()
	prev := uint64(0)
	for i := 0; i < 40; i++ {
		res := g.propose(fmt.Sprintf("k%d=v%d", i, i))
		var idx uint64
		if _, err := fmt.Sscanf(res, "ok:%d", &idx); err != nil || idx <= prev {
			t.Fatalf("result %q after index %d", res, prev)
		}
		prev = idx
	}
	g.converged(40)
	for _, id := range g.ids() {
		if v, ok := g.sms[id].get("k39"); !ok || v != "v39" {
			t.Fatalf("node %d: k39 = %q, %v", id, v, ok)
		}
	}
}

func TestProposeOnFollowerReturnsLeaderHint(t *testing.T) {
	g := newGroup(t, 3, nil)
	l := g.waitLeader()
	// Followers learn the leader through heartbeats.
	for _, id := range g.ids() {
		if id == l.ID() {
			continue
		}
		f := g.replica(id)
		eventually(t, 5*time.Second, "follower learns the leader", func() bool { return f.Leader() == l.ID() })
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		_, err := f.Propose(ctx, []byte("x=1"))
		cancel()
		var nl *NotLeaderError
		if !errors.As(err, &nl) || nl.LeaderID != l.ID() || nl.LeaderAddr != g.peers[l.ID()].ClientAddr {
			t.Fatalf("follower %d: err = %v", id, err)
		}
	}
}

func TestConcurrentProposersKeepPerClientOrder(t *testing.T) {
	g := newGroup(t, 3, nil)
	g.waitLeader()
	const clients, per = 8, 40
	var wg sync.WaitGroup
	for c := 0; c < clients; c++ {
		wg.Add(1)
		go func(c int) {
			defer wg.Done()
			for i := 0; i < per; i++ {
				g.propose(fmt.Sprintf("c%d-%03d", c, i))
			}
		}(c)
	}
	wg.Wait()
	g.converged(clients * per)
	order := g.sms[1].snapshotOrder()
	last := map[string]string{}
	seen := map[string]bool{}
	for _, cmd := range order {
		if seen[cmd] {
			t.Fatalf("command %q applied twice", cmd)
		}
		seen[cmd] = true
		client, seq, _ := strings.Cut(cmd, "-")
		if prev, ok := last[client]; ok && seq <= prev {
			t.Fatalf("client %s: %s applied after %s", client, seq, prev)
		}
		last[client] = seq
	}
	if len(order) != clients*per {
		t.Fatalf("applied %d commands, want %d", len(order), clients*per)
	}
}

func TestLeaderFailover(t *testing.T) {
	g := newGroup(t, 3, nil)
	old := g.waitLeader()
	for i := 0; i < 10; i++ {
		g.propose(fmt.Sprintf("before-%d", i))
	}
	g.stop(old.ID())
	eventually(t, 10*time.Second, "a new leader", func() bool {
		l := g.leader()
		return l != nil && l.ID() != old.ID()
	})
	for i := 0; i < 10; i++ {
		g.propose(fmt.Sprintf("after-%d", i))
	}
	g.start(old.ID())
	g.converged(20)
}

func TestRestartDoesNotReapplyCommands(t *testing.T) {
	g := newGroup(t, 3, nil)
	g.waitLeader()
	for i := 0; i < 25; i++ {
		g.propose(fmt.Sprintf("a%d=1", i))
	}
	g.converged(25)
	for _, id := range g.ids() {
		g.stop(id)
	}
	for _, id := range g.ids() {
		g.start(id)
	}
	g.waitLeader()
	for i := 0; i < 5; i++ {
		g.propose(fmt.Sprintf("b%d=1", i))
	}
	g.converged(30)
	for _, id := range g.ids() {
		if n := g.sms[id].maxApplyCount(); n != 1 {
			t.Fatalf("node %d applied some index %d times", id, n)
		}
	}
}

func TestLaggingReplicaCatchesUpThroughSnapshot(t *testing.T) {
	g := newGroup(t, 3, func(c *Config) { c.SnapshotEvery = 10 })
	l := g.waitLeader()
	var victim uint64
	for _, id := range g.ids() {
		if id != l.ID() {
			victim = id
			break
		}
	}
	g.stop(victim)
	for i := 0; i < 80; i++ {
		g.propose(fmt.Sprintf("s%d=%d", i, i))
	}
	// Both live replicas have compacted well past the victim's position.
	eventually(t, 10*time.Second, "live replicas snapshot", func() bool {
		for _, id := range g.running() {
			st, err := g.replica(id).Status(context.Background())
			if err != nil || st.Applied < 80 {
				return false
			}
		}
		return true
	})
	g.start(victim)
	g.converged(80)
	if g.sms[victim].restores == 0 {
		t.Fatal("the lagging replica was never restored from a snapshot")
	}
}

func TestReadBarrier(t *testing.T) {
	g := newGroup(t, 3, nil)
	l := g.waitLeader()
	g.propose("x=42")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := l.ReadBarrier(ctx); err != nil {
		t.Fatal(err)
	}
	if v, ok := g.sms[l.ID()].get("x"); !ok || v != "42" {
		t.Fatalf("read after barrier saw %q, %v", v, ok)
	}
	for _, id := range g.ids() {
		if id == l.ID() {
			continue
		}
		var nl *NotLeaderError
		if err := g.replica(id).ReadBarrier(ctx); !errors.As(err, &nl) {
			t.Fatalf("follower %d barrier err = %v", id, err)
		}
	}
}

func TestReadBarrierFailsOnIsolatedLeader(t *testing.T) {
	g := newGroup(t, 3, func(c *Config) { c.DisableCheckQuorum = true })
	l := g.waitLeader()
	g.propose("x=1")
	g.net.Isolate(l.ID())
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	if err := l.ReadBarrier(ctx); err == nil {
		t.Fatal("an isolated leader confirmed a linearizable read")
	}
}

func TestProposeAfterContextCancel(t *testing.T) {
	g := newGroup(t, 3, func(c *Config) { c.DisableCheckQuorum = true })
	l := g.waitLeader()
	g.propose("x=1")
	g.net.Isolate(l.ID())
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	if _, err := l.Propose(ctx, []byte("never=commits")); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v", err)
	}
}

func TestStopFailsPendingProposals(t *testing.T) {
	g := newGroup(t, 3, func(c *Config) { c.DisableCheckQuorum = true })
	l := g.waitLeader()
	g.propose("x=1")
	g.net.Isolate(l.ID())
	errc := make(chan error, 1)
	go func() {
		_, err := l.Propose(context.Background(), []byte("stuck=1"))
		errc <- err
	}()
	time.Sleep(50 * time.Millisecond)
	_ = l.Stop()
	select {
	case err := <-errc:
		if !errors.Is(err, ErrStopped) {
			t.Fatalf("err = %v, want ErrStopped", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("pending proposal was not released by Stop")
	}
	if err := l.Stop(); err != nil {
		t.Fatalf("second Stop: %v", err)
	}
}

func TestDeposedLeaderDropsUncommittedProposal(t *testing.T) {
	g := newGroup(t, 3, func(c *Config) { c.DisableCheckQuorum = true })
	l := g.waitLeader()
	g.propose("base=1")
	g.net.Isolate(l.ID())
	errc := make(chan error, 1)
	go func() {
		_, err := l.Propose(context.Background(), []byte("lost=1"))
		errc <- err
	}()
	time.Sleep(50 * time.Millisecond)
	// The majority elects a new leader and commits its own entries.
	eventually(t, 10*time.Second, "new leader among the others", func() bool {
		nl := g.leader()
		return nl != nil && nl.ID() != l.ID()
	})
	for i := 0; i < 3; i++ {
		g.propose(fmt.Sprintf("kept%d=1", i))
	}
	g.net.Heal()
	select {
	case err := <-errc:
		if !errors.Is(err, ErrDropped) {
			t.Fatalf("err = %v, want ErrDropped", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("overwritten proposal never resolved")
	}
	g.converged(4)
	for _, id := range g.ids() {
		if _, ok := g.sms[id].get("lost"); ok {
			t.Fatalf("node %d applied the overwritten command", id)
		}
	}
}

func TestTransferLeadership(t *testing.T) {
	g := newGroup(t, 3, nil)
	l := g.waitLeader()
	g.propose("x=1")
	var target uint64
	for _, id := range g.ids() {
		if id != l.ID() {
			target = id
			break
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := l.TransferLeadership(ctx, target); err != nil {
		t.Fatal(err)
	}
	eventually(t, 5*time.Second, "target leads", func() bool { return g.replica(target).IsLeader() })
	g.propose("y=2")
	g.converged(2)
	var nl *NotLeaderError
	if err := l.TransferLeadership(ctx, target); !errors.As(err, &nl) {
		t.Fatalf("transfer from a non-leader: %v", err)
	}
}

func TestStatus(t *testing.T) {
	g := newGroup(t, 3, nil)
	l := g.waitLeader()
	g.propose("x=1")
	st, err := l.Status(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if st.ID != l.ID() || len(st.Peers) != 3 || len(st.Addrs) != 3 || st.Progress == nil {
		t.Fatalf("status = %+v", st)
	}
}

func TestNewValidatesConfig(t *testing.T) {
	net := transport.NewNetwork(1)
	for name, cfg := range map[string]Config{
		"no id":        {Dir: t.TempDir(), Transport: net.Endpoint(1), SM: newSM()},
		"no dir":       {ID: 1, Transport: net.Endpoint(1), SM: newSM()},
		"no transport": {ID: 1, Dir: t.TempDir(), SM: newSM()},
		"no sm":        {ID: 1, Dir: t.TempDir(), Transport: net.Endpoint(1)},
	} {
		if _, err := New(cfg); err == nil {
			t.Errorf("%s: New succeeded", name)
		}
	}
}

func TestStateMachineAheadOfLogIsRejected(t *testing.T) {
	net := transport.NewNetwork(1)
	sm := newSM()
	sm.applied = 99 // claims to be far ahead of an empty log
	_, err := New(Config{ID: 1, Dir: t.TempDir(), Transport: net.Endpoint(1), SM: sm, Peers: map[uint64]Member{1: {RaftAddr: "a"}}})
	if err == nil {
		t.Fatal("a state machine ahead of the log was accepted")
	}
}

func TestStopBeforeStart(t *testing.T) {
	net := transport.NewNetwork(1)
	r, err := New(Config{ID: 1, Dir: t.TempDir(), Transport: net.Endpoint(1), SM: newSM(), Peers: map[uint64]Member{1: {RaftAddr: "a"}}})
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() { _ = r.Stop(); close(done) }()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Stop hung on a replica that never started")
	}
	r.Start() // must be harmless after Stop
}

func TestMemberEncoding(t *testing.T) {
	m := Member{RaftAddr: "10.0.0.1:7000", ClientAddr: "10.0.0.1:8000"}
	if got := decodeMember(m.encode()); got != m {
		t.Fatalf("round trip: %+v", got)
	}
	// A bare string is taken as the Raft address.
	if got := decodeMember([]byte("host:7000")); got.RaftAddr != "host:7000" || got.ClientAddr != "" {
		t.Fatalf("bare form: %+v", got)
	}
	if got := decodeMember([]byte("{not json")); got.RaftAddr != "{not json" {
		t.Fatalf("garbage form: %+v", got)
	}
	if got := decodeMember(nil); got != (Member{}) {
		t.Fatalf("empty form: %+v", got)
	}
}
