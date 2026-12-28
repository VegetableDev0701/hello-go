// Package testcluster runs a whole cluster inside one process for tests: real
// stores, Raft replicas and HTTP servers connected by an in-memory network.
// Nodes can be killed and restarted (keeping their disks) and the network can
// be partitioned, so client behaviour under failure can be tested end to end.
package testcluster

import (
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/VegetableDev0701/hello-go/lsm"
	"github.com/VegetableDev0701/hello-go/replica"
	"github.com/VegetableDev0701/hello-go/server"
	"github.com/VegetableDev0701/hello-go/store"
	"github.com/VegetableDev0701/hello-go/transport"
)

// Options tune a test cluster.
type Options struct {
	Nodes int
	// Tokens enables authentication on every node.
	Tokens map[string]server.Role
	// SnapshotEvery sets the Raft snapshot interval; 0 disables snapshots.
	SnapshotEvery int64
	// Tune can adjust each server's config before it starts.
	Tune func(*server.Config)
}

// Node is one running (or killed) member.
type Node struct {
	ID      uint64
	Addr    string // client API address, stable across restarts
	dir     string
	rep     *replica.Replica
	st      *store.Store
	srv     *server.Server
	httpSrv *httptest.Server
	ln      net.Listener
	up      bool
}

// Cluster is a set of nodes.
type Cluster struct {
	t       testing.TB
	opts    Options
	mu      sync.Mutex
	Net     *transport.Network
	Nodes   map[uint64]*Node
	members map[uint64]replica.Member
}

// New starts a cluster and waits until every node agrees on a leader.
func New(t testing.TB, opts Options) *Cluster {
	t.Helper()
	if opts.Nodes == 0 {
		opts.Nodes = 3
	}
	c := &Cluster{t: t, opts: opts, Net: transport.NewNetwork(1), Nodes: map[uint64]*Node{}, members: map[uint64]replica.Member{}}
	root := t.TempDir()
	for i := 1; i <= opts.Nodes; i++ {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		id := uint64(i)
		c.Nodes[id] = &Node{ID: id, Addr: ln.Addr().String(), dir: filepath.Join(root, fmt.Sprint(id)), ln: ln}
		c.members[id] = replica.Member{RaftAddr: fmt.Sprintf("raft-%d", id), ClientAddr: ln.Addr().String()}
	}
	for _, n := range c.Nodes {
		c.start(n)
	}
	t.Cleanup(c.Close)
	c.WaitLeader()
	return c
}

func (c *Cluster) start(n *Node) {
	c.t.Helper()
	st, err := store.Open(filepath.Join(n.dir, "store"), store.Options{LSM: lsm.Options{MemtableSize: 256 << 10}})
	if err != nil {
		c.t.Fatalf("node %d: opening store: %v", n.ID, err)
	}
	snap := c.opts.SnapshotEvery
	if snap == 0 {
		snap = -1
	}
	rep, err := replica.New(replica.Config{
		ID: n.ID, Dir: filepath.Join(n.dir, "raft"), Peers: c.members,
		Transport: c.Net.Endpoint(n.ID), SM: st,
		TickInterval: 4 * time.Millisecond, ElectionTicks: 12, SnapshotEvery: snap,
	})
	if err != nil {
		c.t.Fatalf("node %d: creating replica: %v", n.ID, err)
	}
	cfg := server.Config{
		Replica: rep, Store: st, Tokens: c.opts.Tokens,
		SweepInterval: 40 * time.Millisecond, Heartbeat: 100 * time.Millisecond,
	}
	if c.opts.Tune != nil {
		c.opts.Tune(&cfg)
	}
	srv, err := server.New(cfg)
	if err != nil {
		c.t.Fatalf("node %d: creating server: %v", n.ID, err)
	}
	hs := httptest.NewUnstartedServer(srv.Handler())
	hs.Listener.Close()
	hs.Listener = n.ln
	hs.Start()
	rep.Start()
	n.rep, n.st, n.srv, n.httpSrv, n.up = rep, st, srv, hs, true
}

// Endpoints returns the client addresses of all nodes, in id order.
func (c *Cluster) Endpoints() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]string, 0, len(c.Nodes))
	for i := 1; i <= len(c.Nodes); i++ {
		out = append(out, c.Nodes[uint64(i)].Addr)
	}
	return out
}

// URLs returns the endpoints as http URLs.
func (c *Cluster) URLs() []string {
	var out []string
	for _, e := range c.Endpoints() {
		out = append(out, "http://"+e)
	}
	return out
}

// Leader returns the node that currently leads, or nil.
func (c *Cluster) Leader() *Node {
	c.mu.Lock()
	defer c.mu.Unlock()
	var best *Node
	for _, n := range c.Nodes {
		if n.up && n.rep.IsLeader() && (best == nil || n.rep.Term() > best.rep.Term()) {
			best = n
		}
	}
	return best
}

// WaitLeader blocks until every running node agrees on a leader.
func (c *Cluster) WaitLeader() *Node {
	c.t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		if l := c.Leader(); l != nil {
			agreed := true
			c.mu.Lock()
			for _, n := range c.Nodes {
				if n.up && n.rep.Leader() != l.ID {
					agreed = false
				}
			}
			c.mu.Unlock()
			if agreed {
				return l
			}
		}
		time.Sleep(5 * time.Millisecond)
	}
	c.t.Fatal("testcluster: no leader elected")
	return nil
}

// Follower returns some running node that is not the leader.
func (c *Cluster) Follower() *Node {
	l := c.WaitLeader()
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, n := range c.Nodes {
		if n.up && n.ID != l.ID {
			return n
		}
	}
	return nil
}

// Kill stops a node but keeps its data, like a crash.
func (c *Cluster) Kill(id uint64) {
	c.mu.Lock()
	n := c.Nodes[id]
	if !n.up {
		c.mu.Unlock()
		return
	}
	n.up = false
	c.mu.Unlock()
	c.stopNode(n)
}

func (c *Cluster) stopNode(n *Node) {
	n.httpSrv.CloseClientConnections()
	n.srv.Close()
	_ = n.rep.Stop()
	_ = n.st.Close()
	_ = c.Net.Endpoint(n.ID).Close()
	// Closing the http.Server closes its listener, so the dead node refuses
	// connections like a crashed process would. The address is bound again on
	// Restart.
	_ = n.httpSrv.Config.Close()
	n.ln = nil
}

// Restart brings a killed node back with its old data.
func (c *Cluster) Restart(id uint64) {
	c.t.Helper()
	c.mu.Lock()
	n := c.Nodes[id]
	if n.up {
		c.mu.Unlock()
		return
	}
	c.mu.Unlock()
	ln, err := net.Listen("tcp", n.Addr)
	for i := 0; err != nil && i < 100; i++ {
		time.Sleep(20 * time.Millisecond)
		ln, err = net.Listen("tcp", n.Addr)
	}
	if err != nil {
		c.t.Fatalf("testcluster: cannot rebind %s: %v", n.Addr, err)
	}
	n.ln = ln
	c.start(n)
}

// Close shuts every node down.
func (c *Cluster) Close() {
	for _, n := range c.Nodes {
		if n.up {
			n.up = false
			n.httpSrv.CloseClientConnections()
			n.srv.Close()
			_ = n.rep.Stop()
			_ = n.st.Close()
			_ = n.httpSrv.Config.Close()
		}
		if n.ln != nil {
			_ = n.ln.Close()
		}
	}
}

// Store gives a test direct access to a node's state machine.
func (n *Node) Store() *store.Store { return n.st }

// Replica gives a test direct access to a node's Raft replica.
func (n *Node) Replica() *replica.Replica { return n.rep }

// HTTP returns a client that does not follow redirects, for raw API tests.
func HTTP() *http.Client {
	return &http.Client{Timeout: 10 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
}
