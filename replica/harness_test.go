package replica

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/VegetableDev0701/hello-go/transport"
)

// memSM is a durable-by-construction state machine: tests keep the same
// instance across replica restarts, like an on-disk store would persist.
type memSM struct {
	mu       sync.Mutex
	applied  uint64
	kv       map[string]string
	order    []string // commands in apply order
	counts   map[uint64]int
	restores int
}

func newSM() *memSM { return &memSM{kv: map[string]string{}, counts: map[uint64]int{}} }

func (s *memSM) Applied() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.applied
}

func (s *memSM) Apply(index uint64, cmd []byte) []byte {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.counts[index]++
	s.applied = index
	c := string(cmd)
	s.order = append(s.order, c)
	if k, v, ok := strings.Cut(c, "="); ok {
		s.kv[k] = v
	}
	return []byte(fmt.Sprintf("ok:%d", index))
}

type smImage struct {
	Applied uint64
	KV      map[string]string
	Order   []string
}

func (s *memSM) Snapshot() ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return json.Marshal(smImage{s.applied, s.kv, s.order})
}

func (s *memSM) Restore(index uint64, data []byte) error {
	var img smImage
	if err := json.Unmarshal(data, &img); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.applied, s.kv, s.order = index, img.KV, img.Order
	if s.kv == nil {
		s.kv = map[string]string{}
	}
	s.restores++
	return nil
}

func (s *memSM) snapshotOrder() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.order...)
}

func (s *memSM) get(k string) (string, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	v, ok := s.kv[k]
	return v, ok
}

func (s *memSM) maxApplyCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	m := 0
	for _, c := range s.counts {
		if c > m {
			m = c
		}
	}
	return m
}

// group is a set of replicas over an in-memory network.
type group struct {
	mu    sync.Mutex // guards reps
	t     *testing.T
	net   *transport.Network
	root  string
	peers map[uint64]Member
	sms   map[uint64]*memSM
	reps  map[uint64]*Replica
	opts  func(*Config)
}

func newGroup(t *testing.T, n int, opts func(*Config)) *group {
	t.Helper()
	g := &group{
		t: t, net: transport.NewNetwork(1), root: t.TempDir(),
		peers: map[uint64]Member{}, sms: map[uint64]*memSM{}, reps: map[uint64]*Replica{}, opts: opts,
	}
	for i := 1; i <= n; i++ {
		g.peers[uint64(i)] = memberOf(i)
	}
	for id := range g.peers {
		g.sms[id] = newSM()
		g.start(id)
	}
	t.Cleanup(g.stopAll)
	return g
}

func (g *group) config(id uint64) Config {
	cfg := Config{
		ID: id, Dir: filepath.Join(g.root, fmt.Sprint(id)), Peers: g.peers,
		Transport: g.net.Endpoint(id), SM: g.sms[id],
		TickInterval: 4 * time.Millisecond, ElectionTicks: 12, HeartbeatTicks: 1,
		SnapshotEvery: -1,
	}
	if g.opts != nil {
		g.opts(&cfg)
	}
	return cfg
}

func (g *group) start(id uint64) *Replica {
	g.t.Helper()
	r, err := New(g.config(id))
	if err != nil {
		g.t.Fatalf("New(%d): %v", id, err)
	}
	r.Start()
	g.mu.Lock()
	g.reps[id] = r
	g.mu.Unlock()
	return r
}

// stop shuts a replica down but keeps its directory and state machine.
func (g *group) stop(id uint64) {
	g.mu.Lock()
	r := g.reps[id]
	delete(g.reps, id)
	g.mu.Unlock()
	if r != nil {
		_ = r.Stop()
		_ = g.net.Endpoint(id).Close()
	}
}

func (g *group) stopAll() {
	for _, id := range g.running() {
		g.stop(id)
	}
}

// running returns the ids of the replicas that are currently up.
func (g *group) running() []uint64 {
	g.mu.Lock()
	defer g.mu.Unlock()
	out := make([]uint64, 0, len(g.reps))
	for id := range g.reps {
		out = append(out, id)
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

func (g *group) replica(id uint64) *Replica {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.reps[id]
}

func (g *group) ids() []uint64 {
	out := make([]uint64, 0, len(g.sms))
	for id := range g.sms {
		out = append(out, id)
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

func eventually(t *testing.T, d time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(3 * time.Millisecond)
	}
	t.Fatalf("timed out after %v waiting for %s", d, what)
}

func (g *group) leader() *Replica {
	g.mu.Lock()
	reps := make([]*Replica, 0, len(g.reps))
	for _, r := range g.reps {
		reps = append(reps, r)
	}
	g.mu.Unlock()
	var best *Replica
	for _, r := range reps {
		if r.IsLeader() && (best == nil || r.Term() > best.Term()) {
			best = r
		}
	}
	return best
}

func (g *group) waitLeader() *Replica {
	g.t.Helper()
	eventually(g.t, 10*time.Second, "a leader", func() bool { return g.leader() != nil })
	return g.leader()
}

// propose submits cmd, following leader changes, until it commits. It returns
// the apply result.
func (g *group) propose(cmd string) string {
	g.t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		l := g.leader()
		if l == nil {
			time.Sleep(5 * time.Millisecond)
			continue
		}
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		res, err := l.Propose(ctx, []byte(cmd))
		cancel()
		if err == nil {
			return string(res)
		}
		var nl *NotLeaderError
		if errors.Is(err, ErrDropped) || errors.As(err, &nl) || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, ErrStopped) {
			time.Sleep(5 * time.Millisecond)
			continue
		}
		g.t.Fatalf("propose %q: %v", cmd, err)
	}
	g.t.Fatalf("propose %q: gave up", cmd)
	return ""
}

// converged waits until every running replica applied the same number of
// commands and holds the same ordered log.
func (g *group) converged(want int) {
	g.t.Helper()
	eventually(g.t, 15*time.Second, fmt.Sprintf("%d commands applied everywhere", want), func() bool {
		for _, id := range g.running() {
			if len(g.sms[id].snapshotOrder()) < want {
				return false
			}
		}
		return true
	})
	var ref []string
	var refID uint64
	for _, id := range g.running() {
		got := g.sms[id].snapshotOrder()
		if ref == nil {
			ref, refID = got, id
			continue
		}
		if strings.Join(got, "|") != strings.Join(ref, "|") {
			g.t.Fatalf("node %d and node %d applied different command sequences:\n%v\n%v", id, refID, got, ref)
		}
	}
}

func memberOf(i int) Member {
	return Member{RaftAddr: fmt.Sprintf("node-%d", i), ClientAddr: fmt.Sprintf("client-%d", i)}
}
