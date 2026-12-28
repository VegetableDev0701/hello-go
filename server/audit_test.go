package server

import (
	"bytes"
	"encoding/json"
	"strings"
	"sync"
	"testing"
)

// syncBuffer is a goroutine-safe bytes.Buffer.
type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) lines() []auditRecord {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []auditRecord
	for _, l := range strings.Split(strings.TrimSpace(s.b.String()), "\n") {
		if l == "" {
			continue
		}
		var r auditRecord
		if err := json.Unmarshal([]byte(l), &r); err != nil {
			panic("audit line is not JSON: " + l)
		}
		out = append(out, r)
	}
	return out
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

func auditedCluster(t *testing.T, buf *syncBuffer, keys bool) *testCluster {
	return newCluster(t, 3, func(c *Config) {
		c.Audit, c.AuditKeys = buf, keys
		c.Tokens = map[string]Role{"writer-token": RoleWrite, "reader-token": RoleRead, "admin-token": RoleAdmin}
	})
}

func TestAuditRecordsWritesWithoutKeysOrValues(t *testing.T) {
	var buf syncBuffer
	c := auditedCluster(t, &buf, false)
	l := c.waitLeader()
	hdr := map[string]string{"Authorization": "Bearer writer-token"}
	if r := c.req("PUT", l.url("/v1/kv/very-secret-key"), []byte("very-secret-value"), hdr); r.code != 200 {
		t.Fatalf("put: %d %s", r.code, r.body)
	}
	lines := buf.lines()
	if len(lines) != 1 {
		t.Fatalf("%d audit lines, want 1:\n%s", len(lines), buf.String())
	}
	rec := lines[0]
	if rec.Method != "PUT" || rec.Route != "PUT /v1/kv/{key...}" || rec.Status != 200 || rec.Role != "write" || rec.RequestID == "" || rec.Remote == "" {
		t.Fatalf("record %+v", rec)
	}
	for _, secret := range []string{"very-secret-key", "very-secret-value", "writer-token"} {
		if strings.Contains(buf.String(), secret) {
			t.Fatalf("the audit log leaked %q:\n%s", secret, buf.String())
		}
	}
	if !strings.HasPrefix(rec.Principal, "tok-") || len(rec.Principal) != len("tok-")+8 {
		t.Fatalf("principal %q", rec.Principal)
	}
}

func TestAuditPrincipalIsStableAndDistinguishesCallers(t *testing.T) {
	var buf syncBuffer
	c := auditedCluster(t, &buf, false)
	l := c.waitLeader()
	w := map[string]string{"Authorization": "Bearer writer-token"}
	a := map[string]string{"Authorization": "Bearer admin-token"}
	c.req("PUT", l.url("/v1/kv/a"), []byte("1"), w)
	c.req("PUT", l.url("/v1/kv/b"), []byte("2"), w)
	c.req("PUT", l.url("/v1/kv/c"), []byte("3"), a)
	lines := buf.lines()
	if len(lines) != 3 || lines[0].Principal != lines[1].Principal || lines[0].Principal == lines[2].Principal {
		t.Fatalf("principals: %+v", lines)
	}
	if lines[2].Role != "admin" {
		t.Fatalf("role %q", lines[2].Role)
	}
}

func TestAuditSkipsPlainReadsButKeepsFailuresAndAdminCalls(t *testing.T) {
	var buf syncBuffer
	c := auditedCluster(t, &buf, false)
	l := c.waitLeader()
	reader := map[string]string{"Authorization": "Bearer reader-token"}
	admin := map[string]string{"Authorization": "Bearer admin-token"}

	c.req("GET", l.url("/v1/kv/x?consistency=serializable"), nil, reader)
	c.req("GET", l.url("/v1/range"), nil, reader)
	c.req("GET", l.url("/healthz"), nil, nil)
	if n := len(buf.lines()); n != 0 {
		t.Fatalf("%d reads were audited:\n%s", n, buf.String())
	}

	c.req("GET", l.url("/v1/kv/x"), nil, nil)                              // no token: 401
	c.req("PUT", l.url("/v1/kv/x"), []byte("v"), reader)                   // read token writing: 403
	c.req("GET", l.url("/v1/members"), nil, admin)                         // an admin read of cluster state
	c.req("POST", l.url("/v1/transfer-leader"), []byte(`{"to":0}`), admin) // invalid, but attempted
	got := map[int]int{}
	for _, r := range buf.lines() {
		got[r.Status]++
	}
	if got[401] != 1 || got[403] != 1 || got[200] != 1 || got[400] != 1 {
		t.Fatalf("status counts %v:\n%s", got, buf.String())
	}
	for _, r := range buf.lines() {
		if r.Status == 401 && r.Principal != "" {
			t.Fatalf("an unauthenticated request was attributed to %q", r.Principal)
		}
	}
}

func TestAuditKeysOptIn(t *testing.T) {
	var buf syncBuffer
	c := auditedCluster(t, &buf, true)
	l := c.waitLeader()
	c.req("PUT", l.url("/v1/kv/visible-key"), []byte("never-logged-value"), map[string]string{"Authorization": "Bearer writer-token"})
	lines := buf.lines()
	if len(lines) != 1 || lines[0].Path != "/v1/kv/visible-key" {
		t.Fatalf("lines %+v", lines)
	}
	if strings.Contains(buf.String(), "never-logged-value") {
		t.Fatal("values must never be logged, even with AuditKeys")
	}
}

func TestNoAuditWhenNotConfigured(t *testing.T) {
	c := newCluster(t, 3, nil)
	l := c.waitLeader()
	if r := c.put(l, "k", "v", ""); r.code != 200 {
		t.Fatalf("put: %d", r.code)
	}
	if l.srv.audit != nil {
		t.Fatal("an auditor exists without a writer")
	}
}

func TestPrincipalOf(t *testing.T) {
	a, b := principalOf("one"), principalOf("two")
	if a == b || a != principalOf("one") || strings.Contains(a, "one") {
		t.Fatalf("principals %q %q", a, b)
	}
}

func TestWorthAuditing(t *testing.T) {
	cases := []struct {
		method, route string
		status        int
		want          bool
	}{
		{"GET", "GET /v1/kv/{key...}", 200, false},
		{"GET", "GET /v1/range", 200, false},
		{"GET", "GET /v1/watch", 200, false},
		{"GET", "GET /v1/kv/{key...}", 401, true},
		{"GET", "GET /v1/kv/{key...}", 403, true},
		{"PUT", "PUT /v1/kv/{key...}", 200, true},
		{"DELETE", "DELETE /v1/kv/{key...}", 404, true},
		{"POST", "POST /v1/txn", 200, true},
		{"GET", "GET /v1/members", 200, true},
		{"GET", "GET /v1/status", 200, false},
		{"POST", "POST /v1/admin/compact", 200, true},
	}
	for _, c := range cases {
		if got := worthAuditing(c.method, c.route, c.status); got != c.want {
			t.Errorf("%s %s %d: got %v, want %v", c.method, c.route, c.status, got, c.want)
		}
	}
}
