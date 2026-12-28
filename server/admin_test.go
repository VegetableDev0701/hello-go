package server

import (
	"fmt"
	"net/http"
	"strings"
	"testing"

	"github.com/VegetableDev0701/hello-go/api"
)

func TestStatusEndpoint(t *testing.T) {
	c := newCluster(t, 3, nil)
	l := c.waitLeader()
	c.put(l, "k", "v", "")
	var st api.Status
	r := c.req("GET", l.url("/v1/status"), nil, nil)
	r.json(t, &st)
	if r.code != 200 || st.NodeID != l.id || st.State != "Leader" || st.Leader != l.id || len(st.Peers) != 3 || st.Applied == 0 || st.Version == "" {
		t.Fatalf("status: %d %+v", r.code, st)
	}
	f := c.follower()
	c.req("GET", f.url("/v1/status"), nil, nil).json(t, &st)
	if st.State != "Follower" || st.Leader != l.id {
		t.Fatalf("follower status: %+v", st)
	}
}

func TestHealthAndReadiness(t *testing.T) {
	c := newCluster(t, 3, nil)
	l := c.waitLeader()
	for _, p := range []string{"/healthz", "/readyz"} {
		if r := c.req("GET", l.url(p), nil, nil); r.code != 200 {
			t.Errorf("%s: %d", p, r.code)
		}
	}
	// A leader cut off from the group steps down (check-quorum) and, knowing no
	// leader, is not ready. It is still alive, so /healthz stays green.
	c.net.Isolate(l.id)
	waitFor(t, "the isolated node to become unready", func() bool {
		return c.req("GET", l.url("/readyz"), nil, nil).code == http.StatusServiceUnavailable
	})
	if r := c.req("GET", l.url("/healthz"), nil, nil); r.code != 200 {
		t.Fatalf("healthz = %d", r.code)
	}
	if r := c.req("GET", l.url("/readyz"), nil, nil); r.apiError(t).Code != api.CodeNoLeader {
		t.Fatalf("readyz body %s", r.body)
	}
	c.net.Heal()
	waitFor(t, "the node to be ready again", func() bool {
		return c.req("GET", l.url("/readyz"), nil, nil).code == 200
	})
}

func TestMembersEndpoint(t *testing.T) {
	c := newCluster(t, 3, nil)
	l := c.waitLeader()
	var ml api.MemberList
	r := c.req("GET", l.url("/v1/members"), nil, nil)
	r.json(t, &ml)
	if r.code != 200 || len(ml.Members) != 3 || ml.Leader != l.id || ml.Members[0].ID != 1 {
		t.Fatalf("members: %d %+v", r.code, ml)
	}
	for _, m := range ml.Members {
		if m.ClientAddr == "" || m.RaftAddr == "" {
			t.Fatalf("member without addresses: %+v", m)
		}
	}
}

func TestAddAndRemoveMemberThroughAPI(t *testing.T) {
	c := newCluster(t, 3, nil)
	l := c.waitLeader()
	r := c.postJSON(l, "/v1/members", api.AddMemberRequest{ID: 4, RaftAddr: "raft-4", ClientAddr: "127.0.0.1:1"})
	var ml api.MemberList
	r.json(t, &ml)
	if r.code != 200 || len(ml.Members) != 4 || ml.Members[3].ID != 4 || ml.Members[3].ClientAddr != "127.0.0.1:1" {
		t.Fatalf("add: %d %+v", r.code, ml)
	}
	r = c.req("DELETE", l.url("/v1/members/4"), nil, nil)
	r.json(t, &ml)
	if r.code != 200 || len(ml.Members) != 3 {
		t.Fatalf("remove: %d %+v", r.code, ml)
	}
	// The cluster still takes writes.
	if r := c.put(l, "after", "v", ""); r.code != 200 {
		t.Fatalf("write after membership changes: %d", r.code)
	}
}

func TestMemberValidation(t *testing.T) {
	c := newCluster(t, 3, nil)
	l := c.waitLeader()
	for name, req := range map[string]api.AddMemberRequest{
		"no id":          {RaftAddr: "r", ClientAddr: "c"},
		"no raft addr":   {ID: 9, ClientAddr: "c"},
		"no client addr": {ID: 9, RaftAddr: "r"},
	} {
		if r := c.postJSON(l, "/v1/members", req); r.code != 400 {
			t.Errorf("%s: %d", name, r.code)
		}
	}
	for _, id := range []string{"abc", "0", "-1"} {
		if r := c.req("DELETE", l.url("/v1/members/"+id), nil, nil); r.code != 400 {
			t.Errorf("DELETE member %s: %d", id, r.code)
		}
	}
}

func TestMembershipChangesRedirectFromFollowers(t *testing.T) {
	c := newCluster(t, 3, nil)
	c.waitLeader()
	f := c.follower()
	r := c.postJSON(f, "/v1/members", api.AddMemberRequest{ID: 7, RaftAddr: "r", ClientAddr: "c"})
	if r.code != http.StatusTemporaryRedirect {
		t.Fatalf("code = %d", r.code)
	}
}

func TestTransferLeaderEndpoint(t *testing.T) {
	c := newCluster(t, 3, nil)
	l := c.waitLeader()
	f := c.follower()
	var ml api.MemberList
	r := c.postJSON(l, "/v1/transfer-leader", api.TransferRequest{To: f.id})
	r.json(t, &ml)
	if r.code != 200 || ml.Leader != f.id {
		t.Fatalf("transfer: %d %+v", r.code, ml)
	}
	waitFor(t, "new leader serves writes", func() bool { return c.put(f, "k", "v", "").code == 200 })
	if r := c.postJSON(l, "/v1/transfer-leader", api.TransferRequest{To: 0}); r.code != 400 {
		t.Fatalf("transfer to node 0: %d", r.code)
	}
}

func TestMetricsEndpoint(t *testing.T) {
	c := newCluster(t, 3, nil)
	l := c.waitLeader()
	c.put(l, "k", "v", "")
	c.get(l, "k", "")
	c.get(l, "missing", "")
	r := c.req("GET", l.url("/metrics"), nil, nil)
	if r.code != 200 {
		t.Fatalf("metrics: %d", r.code)
	}
	body := string(r.body)
	for _, want := range []string{
		`kv_http_requests_total{route="PUT /v1/kv/{key...}",code="200"} 1`,
		`kv_http_requests_total{route="GET /v1/kv/{key...}",code="404"} 1`,
		`kv_http_request_duration_seconds_count{route="GET /v1/kv/{key...}"} 2`,
		"kv_is_leader 1",
		"kv_block_cache_hits_total ",
		"kv_block_cache_bytes ",
		"kv_lsm_bytes ",
		"kv_applied_index ",
		"kv_proposals_total{outcome=\"ok\"}",
		"# TYPE kv_http_request_duration_seconds histogram",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("metrics missing %q", want)
		}
	}
}

func TestSweeperKeepsTheClockMoving(t *testing.T) {
	c := newCluster(t, 3, nil)
	l := c.waitLeader()
	before := l.st.Clock()
	waitFor(t, "the leader's clock tick", func() bool { return l.st.Clock() > before })
}

func TestNewRequiresReplicaAndStore(t *testing.T) {
	if _, err := New(Config{}); err == nil {
		t.Fatal("empty config accepted")
	}
}

func TestCompactEndpoint(t *testing.T) {
	c := newCluster(t, 3, nil)
	l := c.waitLeader()
	for i := 0; i < 200; i++ {
		c.put(l, "k"+strings.Repeat("x", i%7)+fmt.Sprint(i), strings.Repeat("v", 200), "")
	}
	r := c.req("POST", l.url("/v1/admin/compact"), nil, nil)
	var out api.CompactResponse
	r.json(t, &out)
	if r.code != 200 || out.LSMBytes <= 0 || len(out.LSMFiles) == 0 {
		t.Fatalf("compact: %d %+v", r.code, out)
	}
	// Everything compacted into the deepest level, and the data is intact.
	if g := c.get(l, "k"+fmt.Sprint(0), ""); g.code != 200 {
		t.Fatalf("read after compaction: %d", g.code)
	}
	if r := c.req("GET", l.url("/v1/admin/compact"), nil, nil); r.code != http.StatusMethodNotAllowed {
		t.Fatalf("GET on a POST endpoint: %d", r.code)
	}
}

func TestCompactNeedsAdminRole(t *testing.T) {
	c := authedCluster(t)
	l := c.waitLeader()
	if r := c.req("POST", l.url("/v1/admin/compact"), nil, bearer("writer")); r.code != http.StatusForbidden {
		t.Fatalf("writer: %d", r.code)
	}
	if r := c.req("POST", l.url("/v1/admin/compact"), nil, bearer("boss")); r.code != 200 {
		t.Fatalf("admin: %d", r.code)
	}
}
