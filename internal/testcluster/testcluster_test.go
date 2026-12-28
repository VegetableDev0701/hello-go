package testcluster

import (
	"io"
	"net/http"
	"strings"
	"testing"
	"time"
)

func put(t *testing.T, url, key, val string) int {
	t.Helper()
	req, _ := http.NewRequest("PUT", url+"/v1/kv/"+key, strings.NewReader(val))
	resp, err := HTTP().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)
	return resp.StatusCode
}

func TestClusterStartsAndServes(t *testing.T) {
	c := New(t, Options{})
	l := c.WaitLeader()
	if len(c.Endpoints()) != 3 {
		t.Fatalf("endpoints = %v", c.Endpoints())
	}
	if code := put(t, "http://"+l.Addr, "k", "v"); code != 200 {
		t.Fatalf("put via leader: %d", code)
	}
	f := c.Follower()
	if f.ID == l.ID {
		t.Fatal("follower is the leader")
	}
}

func TestKillAndRestartKeepsDataAndAddress(t *testing.T) {
	c := New(t, Options{})
	l := c.WaitLeader()
	if code := put(t, "http://"+l.Addr, "durable", "yes"); code != 200 {
		t.Fatalf("put: %d", code)
	}
	victim := c.Follower()
	addr := victim.Addr
	c.Kill(victim.ID)
	if _, err := http.Get("http://" + addr + "/healthz"); err == nil {
		t.Fatal("a killed node still answers")
	}
	c.Restart(victim.ID)
	if victim.Addr != addr {
		t.Fatalf("address changed from %s to %s", addr, victim.Addr)
	}
	deadline := time.Now().Add(10 * time.Second)
	for {
		kv, ok, _ := victim.Store().Get([]byte("durable"))
		if ok && string(kv.Value) == "yes" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("restarted node never caught up")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestKillLeaderElectsAnother(t *testing.T) {
	c := New(t, Options{})
	old := c.WaitLeader()
	c.Kill(old.ID)
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if l := c.Leader(); l != nil && l.ID != old.ID {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("no new leader after killing the old one")
}

func TestFiveNodeCluster(t *testing.T) {
	c := New(t, Options{Nodes: 5})
	if len(c.Endpoints()) != 5 || len(c.URLs()) != 5 || !strings.HasPrefix(c.URLs()[0], "http://") {
		t.Fatalf("endpoints %v", c.Endpoints())
	}
}
