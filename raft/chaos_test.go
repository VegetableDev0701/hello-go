package raft

import (
	"fmt"
	"os"
	"strconv"
	"testing"
)

// runChaos drives a cluster through random faults. Safety (election safety,
// log matching, state machine safety) is checked by the simulator after every
// settle; at the end the faults are removed and the cluster must recover.
func runChaos(t *testing.T, seed int64, nodes, steps int, o clusterOpts) {
	runChaosWith(t, seed, nodes, steps, o, nil)
}

// runChaosWith is runChaos with a hook to customise the cluster (for example
// to swap in file-backed storage) before the nodes are created.
func runChaosWith(t *testing.T, seed int64, nodes, steps int, o clusterOpts, setup func(*cluster)) {
	o.seed = seed
	c := newClusterWith(t, nodes, o, setup)
	rnd := c.rnd
	proposals := 0

	downCount := func() int {
		n := 0
		for _, tn := range c.nodes {
			if tn.down {
				n++
			}
		}
		return n
	}
	maxDown := (nodes - 1) / 2

	for step := 0; step < steps; step++ {
		switch r := rnd.Intn(100); {
		case r < 45:
			c.tick(1 + rnd.Intn(3))
		case r < 70:
			if l := c.leader(); l != nil {
				proposals++
				_, _, _ = l.n.Propose([]byte(fmt.Sprintf("s%d-p%d", seed, proposals)))
				c.settle()
			}
		case r < 78:
			ids := c.allIDs()
			if id := ids[rnd.Intn(len(ids))]; !c.nodes[id].down && downCount() < maxDown {
				c.crash(id)
			}
		case r < 86:
			for _, id := range c.allIDs() {
				if c.nodes[id].down {
					c.restart(id)
					break
				}
			}
		case r < 91:
			ids := c.allIDs()
			rnd.Shuffle(len(ids), func(i, j int) { ids[i], ids[j] = ids[j], ids[i] })
			cut := 1 + rnd.Intn(len(ids)-1)
			c.heal()
			c.partition(ids[:cut], ids[cut:])
		case r < 95:
			c.heal()
		case r < 97:
			c.dropRate = float64(rnd.Intn(4)) * 0.1
		default:
			ids := c.allIDs()
			id := ids[rnd.Intn(len(ids))]
			if tn := c.nodes[id]; !tn.down && tn.applied > tn.st.Snapshot().Index+5 {
				c.takeSnapshot(id)
			}
		}
		c.settle()
	}

	// Remove all faults and demand recovery.
	c.heal()
	c.dropRate = 0
	for _, id := range c.allIDs() {
		if c.nodes[id].down {
			c.restart(id)
		}
	}
	c.tickUntil(400, "leader after chaos", func() bool { return c.leader() != nil })
	final := c.commitEventually(fmt.Sprintf("s%d-final", seed), 600)
	c.tickUntil(600, "convergence after chaos", func() bool { return c.appliedEverywhere(final) })
	c.settle()
	ref := c.nodes[c.allIDs()[0]]
	for _, id := range c.allIDs() {
		tn := c.nodes[id]
		if len(tn.sm) != len(ref.sm) {
			t.Fatalf("seed %d: node %d has %d entries, node %d has %d\n%s", seed, id, len(tn.sm), ref.id, len(ref.sm), c.dump())
		}
	}
}

func TestChaosFiveNodes(t *testing.T) {
	for seed := int64(1); seed <= 25; seed++ {
		seed := seed
		t.Run(fmt.Sprintf("seed%d", seed), func(t *testing.T) {
			runChaos(t, seed, 5, 250, clusterOpts{})
		})
	}
}

func TestChaosThreeNodesPreVoteCheckQuorum(t *testing.T) {
	for seed := int64(100); seed < 118; seed++ {
		seed := seed
		t.Run(fmt.Sprintf("seed%d", seed), func(t *testing.T) {
			runChaos(t, seed, 3, 250, clusterOpts{preVote: true, checkQuorum: true})
		})
	}
}

func TestChaosSevenNodes(t *testing.T) {
	if testing.Short() {
		t.Skip("long")
	}
	for seed := int64(200); seed < 208; seed++ {
		seed := seed
		t.Run(fmt.Sprintf("seed%d", seed), func(t *testing.T) {
			runChaos(t, seed, 7, 200, clusterOpts{preVote: true})
		})
	}
}

// commitEventually proposes data, retrying across leader changes (a proposal
// can legitimately be overwritten when its leader is deposed), until an entry
// carrying data is committed. It returns that entry's index.
func (c *cluster) commitEventually(data string, limit int) uint64 {
	c.t.Helper()
	for spent := 0; spent < limit; {
		l := c.leader()
		if l == nil {
			c.tick(1)
			spent++
			continue
		}
		if _, _, err := l.n.Propose([]byte(data)); err != nil {
			c.tick(1)
			spent++
			continue
		}
		c.settle()
		for wait := 0; wait < 40 && spent < limit; wait++ {
			for _, id := range c.allIDs() {
				for _, e := range c.nodes[id].sm {
					if string(e.Data) == data {
						return e.Index
					}
				}
			}
			c.tick(1)
			spent++
		}
	}
	c.t.Fatalf("entry %q never committed within %d ticks\n%s", data, limit, c.dump())
	return 0
}

// TestChaosSoak runs many extra seeds when KV_CHAOS_SEEDS is set, e.g.
//
//	KV_CHAOS_SEEDS=500 go test ./raft -run ChaosSoak
func TestChaosSoak(t *testing.T) {
	n, _ := strconv.Atoi(os.Getenv("KV_CHAOS_SEEDS"))
	if n == 0 {
		t.Skip("set KV_CHAOS_SEEDS to run")
	}
	for i := 0; i < n; i++ {
		seed := int64(1000 + i)
		opts := clusterOpts{preVote: i%2 == 0, checkQuorum: i%3 == 0}
		size := []int{3, 5, 5, 7}[i%4]
		runChaos(t, seed, size, 300, opts)
	}
}
