package replica

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// TestChaosAckedWritesSurvive hammers a five-node group with concurrent
// clients while partitions, crashes and restarts happen at random. Afterwards
// every acknowledged write must be applied exactly once, and all replicas must
// hold the same ordered history.
func TestChaosAckedWritesSurvive(t *testing.T) {
	for seed := int64(1); seed <= 3; seed++ {
		seed := seed
		t.Run(fmt.Sprintf("seed%d", seed), func(t *testing.T) {
			runReplicaChaos(t, seed)
		})
	}
}

func runReplicaChaos(t *testing.T, seed int64) {
	g := newGroup(t, 5, func(c *Config) { c.SnapshotEvery = 40 })
	g.waitLeader()

	var (
		stop    atomic.Bool
		ackedMu sync.Mutex
		acked   = map[string]bool{}
		tried   atomic.Int64
		wg      sync.WaitGroup
	)
	for c := 0; c < 6; c++ {
		wg.Add(1)
		go func(c int) {
			defer wg.Done()
			for n := 0; !stop.Load(); n++ {
				cmd := fmt.Sprintf("s%d-c%d-%05d", seed, c, n)
				l := g.leader()
				if l == nil {
					time.Sleep(5 * time.Millisecond)
					continue
				}
				tried.Add(1)
				ctx, cancel := context.WithTimeout(context.Background(), 600*time.Millisecond)
				_, err := l.Propose(ctx, []byte(cmd))
				cancel()
				if err == nil {
					ackedMu.Lock()
					acked[cmd] = true
					ackedMu.Unlock()
				} else if !errors.Is(err, ErrDropped) && !errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, ErrStopped) {
					var nl *NotLeaderError
					if !errors.As(err, &nl) {
						t.Errorf("unexpected propose error: %v", err)
						return
					}
				}
			}
		}(c)
	}

	rnd := rand.New(rand.NewSource(seed))
	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		time.Sleep(time.Duration(40+rnd.Intn(120)) * time.Millisecond)
		up := g.running()
		switch rnd.Intn(6) {
		case 0:
			g.net.Heal()
		case 1:
			g.net.Isolate(up[rnd.Intn(len(up))])
		case 2:
			ids := g.ids()
			rnd.Shuffle(len(ids), func(i, j int) { ids[i], ids[j] = ids[j], ids[i] })
			g.net.Heal()
			g.net.Partition(ids[:2], ids[2:])
		case 3:
			if len(up) > 3 { // keep a quorum alive most of the time
				g.stop(up[rnd.Intn(len(up))])
			}
		case 4:
			for _, id := range g.ids() {
				if g.replica(id) == nil {
					g.start(id)
					break
				}
			}
		case 5:
			g.net.SetDropRate(float64(rnd.Intn(3)) * 0.1)
		}
	}

	// Remove every fault and let the clients finish against a healthy group.
	g.net.Heal()
	g.net.SetDropRate(0)
	for _, id := range g.ids() {
		if g.replica(id) == nil {
			g.start(id)
		}
	}
	g.waitLeader()
	time.Sleep(300 * time.Millisecond)
	stop.Store(true)
	wg.Wait()
	g.propose(fmt.Sprintf("s%d-final", seed))

	ackedMu.Lock()
	want := len(acked)
	ackedMu.Unlock()
	if want == 0 {
		t.Fatalf("no write was acknowledged (%d attempts)", tried.Load())
	}
	eventually(t, 30*time.Second, "all replicas converge", func() bool {
		ref := len(g.sms[1].snapshotOrder())
		for _, id := range g.ids() {
			if len(g.sms[id].snapshotOrder()) != ref {
				return false
			}
		}
		return true
	})
	ref := g.sms[1].snapshotOrder()
	for _, id := range g.ids() {
		if got := g.sms[id].snapshotOrder(); strings.Join(got, "|") != strings.Join(ref, "|") {
			t.Fatalf("node %d diverged from node 1", id)
		}
		if n := g.sms[id].maxApplyCount(); n != 1 {
			t.Fatalf("node %d applied a log index %d times", id, n)
		}
	}
	applied := map[string]int{}
	for _, cmd := range ref {
		applied[cmd]++
	}
	for cmd := range acked {
		if applied[cmd] != 1 {
			t.Fatalf("acknowledged command %s applied %d times", cmd, applied[cmd])
		}
	}
	for cmd, n := range applied {
		if n > 1 {
			t.Fatalf("command %s applied %d times", cmd, n)
		}
	}
	t.Logf("seed %d: %d attempts, %d acknowledged, %d applied", seed, tried.Load(), want, len(ref))
}
