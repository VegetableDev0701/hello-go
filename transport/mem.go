package transport

import (
	"errors"
	"math/rand"
	"sync"
	"sync/atomic"

	"github.com/VegetableDev0701/hello-go/raft"
)

type edge struct{ from, to uint64 }

// Network is an in-process network for tests. It can partition nodes, drop
// messages at random, and every message goes through the wire encoding so
// serialisation bugs show up.
type Network struct {
	mu      sync.Mutex
	eps     map[uint64]*MemTransport
	blocked map[edge]bool
	drop    float64
	rnd     *rand.Rand
}

// NewNetwork returns an empty network. seed fixes the random drops.
func NewNetwork(seed int64) *Network {
	return &Network{
		eps:     map[uint64]*MemTransport{},
		blocked: map[edge]bool{},
		rnd:     rand.New(rand.NewSource(seed)),
	}
}

// Endpoint returns the transport for node id, creating it on first use.
func (n *Network) Endpoint(id uint64) *MemTransport {
	n.mu.Lock()
	defer n.mu.Unlock()
	if ep, ok := n.eps[id]; ok && !ep.closed.Load() {
		return ep
	}
	ep := &MemTransport{net: n, id: id, inbox: make(chan raft.Message, 8192), done: make(chan struct{})}
	n.eps[id] = ep
	go ep.pump()
	return ep
}

// Isolate cuts node id off from everyone.
func (n *Network) Isolate(id uint64) {
	n.mu.Lock()
	defer n.mu.Unlock()
	for other := range n.eps {
		if other != id {
			n.blocked[edge{id, other}] = true
			n.blocked[edge{other, id}] = true
		}
	}
}

// Partition splits the listed nodes into groups that cannot talk to each other.
func (n *Network) Partition(groups ...[]uint64) {
	n.mu.Lock()
	defer n.mu.Unlock()
	group := map[uint64]int{}
	for gi, g := range groups {
		for _, id := range g {
			group[id] = gi
		}
	}
	for a, ga := range group {
		for b, gb := range group {
			if a != b && ga != gb {
				n.blocked[edge{a, b}] = true
			}
		}
	}
}

// Heal removes every partition.
func (n *Network) Heal() {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.blocked = map[edge]bool{}
}

// SetDropRate makes the network lose that fraction of messages.
func (n *Network) SetDropRate(p float64) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.drop = p
}

// route decides the fate of one message.
func (n *Network) route(m raft.Message) (*MemTransport, bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	dst := n.eps[m.To]
	if dst == nil || dst.closed.Load() || n.blocked[edge{m.From, m.To}] {
		return nil, false
	}
	if n.drop > 0 && n.rnd.Float64() < n.drop {
		return nil, false
	}
	return dst, true
}

// MemTransport is one node's endpoint on a Network.
type MemTransport struct {
	net     *Network
	id      uint64
	inbox   chan raft.Message
	done    chan struct{}
	handler atomic.Pointer[Handler]
	closed  atomic.Bool

	sent, received, dropped atomic.Uint64
}

var errClosed = errors.New("transport: closed")

func (t *MemTransport) pump() {
	for {
		select {
		case m := <-t.inbox:
			if h := t.handler.Load(); h != nil {
				t.received.Add(1)
				(*h)(m)
			}
		case <-t.done:
			return
		}
	}
}

// Send implements Transport.
func (t *MemTransport) Send(msgs []raft.Message) {
	if t.closed.Load() {
		return
	}
	for _, m := range msgs {
		dst, ok := t.net.route(m)
		if !ok {
			t.dropped.Add(1)
			continue
		}
		dec, err := raft.DecodeMessage(m.Encode())
		if err != nil {
			panic("transport: wire round trip failed: " + err.Error())
		}
		select {
		case dst.inbox <- dec:
			t.sent.Add(1)
		default:
			t.dropped.Add(1)
		}
	}
}

// SetHandler implements Transport.
func (t *MemTransport) SetHandler(h Handler) { t.handler.Store(&h) }

// AddPeer implements Transport; addresses are meaningless in memory.
func (t *MemTransport) AddPeer(uint64, string) {}

// RemovePeer implements Transport.
func (t *MemTransport) RemovePeer(uint64) {}

// Stats returns the cumulative counters.
func (t *MemTransport) Stats() Stats {
	return Stats{Sent: t.sent.Load(), Received: t.received.Load(), Dropped: t.dropped.Load()}
}

// Close implements Transport.
func (t *MemTransport) Close() error {
	if t.closed.Swap(true) {
		return errClosed
	}
	close(t.done)
	return nil
}
