package server

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/VegetableDev0701/hello-go/api"
	"github.com/VegetableDev0701/hello-go/lsm"
	"github.com/VegetableDev0701/hello-go/replica"
	"github.com/VegetableDev0701/hello-go/store"
	"github.com/VegetableDev0701/hello-go/transport"
)

type node struct {
	id  uint64
	rep *replica.Replica
	st  *store.Store
	srv *Server
	ts  *httptest.Server
}

type testCluster struct {
	t     *testing.T
	net   *transport.Network
	nodes map[uint64]*node
	http  *http.Client // does not follow redirects
}

// newCluster starts n nodes, each with its own HTTP server, and waits for a leader.
func newCluster(t *testing.T, n int, tune func(*Config)) *testCluster {
	t.Helper()
	c := &testCluster{
		t: t, net: transport.NewNetwork(1), nodes: map[uint64]*node{},
		http: &http.Client{
			Timeout:       10 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
	}
	members := map[uint64]replica.Member{}
	servers := map[uint64]*httptest.Server{}
	for i := 1; i <= n; i++ {
		ts := httptest.NewUnstartedServer(http.NotFoundHandler())
		servers[uint64(i)] = ts
		members[uint64(i)] = replica.Member{RaftAddr: fmt.Sprintf("raft-%d", i), ClientAddr: ts.Listener.Addr().String()}
	}
	root := t.TempDir()
	for i := 1; i <= n; i++ {
		id := uint64(i)
		st, err := store.Open(filepath.Join(root, fmt.Sprint(id), "store"), store.Options{LSM: lsm.Options{MemtableSize: 64 << 10}})
		if err != nil {
			t.Fatal(err)
		}
		rep, err := replica.New(replica.Config{
			ID: id, Dir: filepath.Join(root, fmt.Sprint(id), "raft"), Peers: members,
			Transport: c.net.Endpoint(id), SM: st,
			TickInterval: 4 * time.Millisecond, ElectionTicks: 12, SnapshotEvery: -1,
		})
		if err != nil {
			t.Fatal(err)
		}
		cfg := Config{Replica: rep, Store: st, SweepInterval: 40 * time.Millisecond, ProposeTimeout: 5 * time.Second, Heartbeat: 100 * time.Millisecond}
		if tune != nil {
			tune(&cfg)
		}
		srv, err := New(cfg)
		if err != nil {
			t.Fatal(err)
		}
		ts := servers[id]
		ts.Config.Handler = srv.Handler()
		ts.Start()
		rep.Start()
		c.nodes[id] = &node{id: id, rep: rep, st: st, srv: srv, ts: ts}
	}
	t.Cleanup(c.close)
	c.waitLeader()
	return c
}

func (c *testCluster) close() {
	for _, n := range c.nodes {
		n.ts.CloseClientConnections()
		n.srv.Close()
		n.ts.Close()
		_ = n.rep.Stop()
		_ = n.st.Close()
	}
}

func (c *testCluster) leader() *node {
	for _, n := range c.nodes {
		if n.rep.IsLeader() {
			return n
		}
	}
	return nil
}

func (c *testCluster) waitLeader() *node {
	c.t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if l := c.leader(); l != nil {
			// Followers need to learn who leads before they can redirect.
			ok := true
			for _, n := range c.nodes {
				if n.rep.Leader() != l.id {
					ok = false
				}
			}
			if ok {
				return l
			}
		}
		time.Sleep(5 * time.Millisecond)
	}
	c.t.Fatal("no leader elected")
	return nil
}

func (c *testCluster) follower() *node {
	l := c.waitLeader()
	for _, n := range c.nodes {
		if n.id != l.id {
			return n
		}
	}
	return nil
}

type reply struct {
	code   int
	body   []byte
	header http.Header
}

func (r reply) json(t *testing.T, v any) {
	t.Helper()
	if err := json.Unmarshal(r.body, v); err != nil {
		t.Fatalf("decoding %q: %v", r.body, err)
	}
}

func (r reply) apiError(t *testing.T) api.Error {
	t.Helper()
	var e api.Error
	r.json(t, &e)
	return e
}

func (c *testCluster) req(method, url string, body []byte, hdr map[string]string) reply {
	c.t.Helper()
	var rd io.Reader
	if body != nil {
		rd = bytes.NewReader(body)
	}
	req, err := http.NewRequest(method, url, rd)
	if err != nil {
		c.t.Fatal(err)
	}
	for k, v := range hdr {
		req.Header.Set(k, v)
	}
	resp, err := c.http.Do(req)
	if err != nil {
		c.t.Fatalf("%s %s: %v", method, url, err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return reply{code: resp.StatusCode, body: b, header: resp.Header}
}

func (n *node) url(path string) string { return n.ts.URL + path }

func (c *testCluster) put(n *node, key, value string, query string) reply {
	c.t.Helper()
	u := n.url("/v1/kv/" + key)
	if query != "" {
		u += "?" + query
	}
	return c.req("PUT", u, []byte(value), nil)
}

func (c *testCluster) get(n *node, key, query string) reply {
	c.t.Helper()
	u := n.url("/v1/kv/" + key)
	if query != "" {
		u += "?" + query
	}
	return c.req("GET", u, nil, nil)
}

func (c *testCluster) postJSON(n *node, path string, v any) reply {
	c.t.Helper()
	b, _ := json.Marshal(v)
	return c.req("POST", n.url(path), b, map[string]string{"Content-Type": "application/json"})
}

// sse is a minimal Server-Sent-Events reader.
type sseEvent struct {
	id, event, data string
}

type sseStream struct {
	resp *http.Response
	br   *bufio.Reader
}

func (c *testCluster) openSSE(url string, hdr map[string]string) (*sseStream, int) {
	c.t.Helper()
	req, _ := http.NewRequest("GET", url, nil)
	for k, v := range hdr {
		req.Header.Set(k, v)
	}
	client := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	resp, err := client.Do(req)
	if err != nil {
		c.t.Fatal(err)
	}
	c.t.Cleanup(func() { resp.Body.Close() })
	return &sseStream{resp: resp, br: bufio.NewReader(resp.Body)}, resp.StatusCode
}

// next returns the next real event, skipping comments (heartbeats).
func (s *sseStream) next(t *testing.T) sseEvent {
	t.Helper()
	var ev sseEvent
	got := false
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			line, err := s.br.ReadString('\n')
			if err != nil {
				return
			}
			line = strings.TrimRight(line, "\r\n")
			switch {
			case line == "":
				if got {
					return
				}
			case strings.HasPrefix(line, ":"):
			case strings.HasPrefix(line, "id: "):
				ev.id, got = line[4:], true
			case strings.HasPrefix(line, "event: "):
				ev.event, got = line[7:], true
			case strings.HasPrefix(line, "data: "):
				ev.data, got = line[6:], true
			}
		}
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for an SSE event")
	}
	if !got {
		t.Fatal("stream ended")
	}
	return ev
}
