package bench

import (
	"context"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"time"

	"github.com/VegetableDev0701/hello-go/client"
	"github.com/VegetableDev0701/hello-go/internal/config"
	"github.com/VegetableDev0701/hello-go/internal/daemon"
)

// Local is a throwaway cluster running inside the current process, for
// benchmarks and demos that should not need a deployment.
type Local struct {
	Endpoints []string
	dir       string
	nodes     []*daemon.Daemon
}

// StartLocal boots n nodes on free loopback ports with data under a temporary
// directory, and waits until the cluster accepts writes.
func StartLocal(n int) (*Local, error) {
	if n < 1 {
		return nil, fmt.Errorf("a cluster needs at least one node")
	}
	dir, err := os.MkdirTemp("", "kvbench-")
	if err != nil {
		return nil, err
	}
	l := &Local{dir: dir}
	ok := false
	defer func() {
		if !ok {
			l.Stop()
		}
	}()

	type addrs struct{ raft, client string }
	var as []addrs
	for i := 0; i < n; i++ {
		a, err1 := net.Listen("tcp", "127.0.0.1:0")
		b, err2 := net.Listen("tcp", "127.0.0.1:0")
		if err1 != nil || err2 != nil {
			return nil, fmt.Errorf("finding free ports: %v %v", err1, err2)
		}
		as = append(as, addrs{a.Addr().String(), b.Addr().String()})
		a.Close()
		b.Close()
	}
	for i := 0; i < n; i++ {
		cfg := config.Default()
		cfg.NodeID = uint64(i + 1)
		cfg.DataDir = filepath.Join(dir, fmt.Sprintf("node%d", i+1))
		cfg.RaftListen, cfg.ClientListen = as[i].raft, as[i].client
		cfg.TickMillis, cfg.ElectionTicks = 20, 10
		cfg.LogLevel = "error"
		for j, a := range as {
			cfg.Peers = append(cfg.Peers, config.Peer{ID: uint64(j + 1), RaftAddr: a.raft, ClientAddr: a.client})
		}
		d, err := daemon.Start(cfg, nil)
		if err != nil {
			return nil, err
		}
		l.nodes = append(l.nodes, d)
		l.Endpoints = append(l.Endpoints, as[i].client)
	}

	cl, err := client.New(client.Config{Endpoints: l.Endpoints, Backoff: 20 * time.Millisecond})
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	for {
		if _, err := cl.Put(ctx, []byte("bench/ready"), []byte("1")); err == nil {
			break
		}
		if ctx.Err() != nil {
			return nil, fmt.Errorf("the local cluster never became writable")
		}
		time.Sleep(50 * time.Millisecond)
	}
	ok = true
	return l, nil
}

// Stop shuts every node down and removes the data.
func (l *Local) Stop() {
	for _, d := range l.nodes {
		d.Stop(context.Background())
	}
	l.nodes = nil
	if l.dir != "" {
		_ = os.RemoveAll(l.dir)
	}
}
