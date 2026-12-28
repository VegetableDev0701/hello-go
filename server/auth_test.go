package server

import (
	"net/http"
	"testing"

	"github.com/VegetableDev0701/hello-go/api"
)

func authedCluster(t *testing.T) *testCluster {
	return newCluster(t, 3, func(c *Config) {
		c.Tokens = map[string]Role{"reader": RoleRead, "writer": RoleWrite, "boss": RoleAdmin}
	})
}

func bearer(tok string) map[string]string { return map[string]string{"Authorization": "Bearer " + tok} }

func TestAuthRequiresAToken(t *testing.T) {
	c := authedCluster(t)
	l := c.waitLeader()
	r := c.req("GET", l.url("/v1/kv/k"), nil, nil)
	if r.code != http.StatusUnauthorized || r.header.Get("WWW-Authenticate") == "" || r.apiError(t).Code != api.CodeUnauthorized {
		t.Fatalf("no token: %d %v", r.code, r.header)
	}
	for _, h := range []map[string]string{bearer("wrong"), bearer(""), {"Authorization": "Basic dXNlcjpwYXNz"}, {"Authorization": "bearer reader"}} {
		if r := c.req("GET", l.url("/v1/kv/k"), nil, h); r.code != http.StatusUnauthorized {
			t.Errorf("%v: code %d", h, r.code)
		}
	}
}

func TestAuthRoles(t *testing.T) {
	c := authedCluster(t)
	l := c.waitLeader()
	do := func(method, path, tok string, body []byte) int {
		return c.req(method, l.url(path), body, bearer(tok)).code
	}
	if code := do("PUT", "/v1/kv/k", "writer", []byte("v")); code != 200 {
		t.Fatalf("writer PUT: %d", code)
	}
	if code := do("GET", "/v1/kv/k", "reader", nil); code != 200 {
		t.Fatalf("reader GET: %d", code)
	}
	if code := do("PUT", "/v1/kv/k", "reader", []byte("v")); code != http.StatusForbidden {
		t.Fatalf("reader PUT: %d", code)
	}
	if code := do("DELETE", "/v1/kv/k", "reader", nil); code != http.StatusForbidden {
		t.Fatalf("reader DELETE: %d", code)
	}
	if code := do("POST", "/v1/txn", "reader", []byte(`{}`)); code != http.StatusForbidden {
		t.Fatalf("reader txn: %d", code)
	}
	if code := do("GET", "/v1/members", "writer", nil); code != 200 {
		t.Fatalf("writer GET members: %d", code)
	}
	if code := do("POST", "/v1/members", "writer", []byte(`{}`)); code != http.StatusForbidden {
		t.Fatalf("writer POST members: %d", code)
	}
	if code := do("POST", "/v1/transfer-leader", "writer", []byte(`{"to":2}`)); code != http.StatusForbidden {
		t.Fatalf("writer transfer: %d", code)
	}
	if code := do("DELETE", "/v1/members/9", "boss", nil); code == http.StatusForbidden || code == http.StatusUnauthorized {
		t.Fatalf("admin was refused: %d", code)
	}
	if code := do("GET", "/v1/watch?from=abc", "reader", nil); code != 400 {
		t.Fatalf("reader reached the watch handler: %d", code)
	}
}

func TestHealthEndpointsAreOpenButMetricsAreNot(t *testing.T) {
	c := authedCluster(t)
	l := c.waitLeader()
	for _, p := range []string{"/healthz", "/readyz"} {
		if r := c.req("GET", l.url(p), nil, nil); r.code != 200 {
			t.Errorf("%s without a token: %d", p, r.code)
		}
	}
	if r := c.req("GET", l.url("/metrics"), nil, nil); r.code != http.StatusUnauthorized {
		t.Fatalf("metrics without a token: %d", r.code)
	}
	if r := c.req("GET", l.url("/metrics"), nil, bearer("reader")); r.code != 200 {
		t.Fatalf("metrics with a read token: %d", r.code)
	}
}

func TestOpenAccessWhenNoTokensConfigured(t *testing.T) {
	c := newCluster(t, 3, nil)
	l := c.waitLeader()
	if r := c.req("POST", l.url("/v1/transfer-leader"), []byte(`{"to":0}`), nil); r.code != 400 {
		t.Fatalf("admin endpoint without tokens: %d (want to reach validation)", r.code)
	}
}

func TestParseRole(t *testing.T) {
	for in, want := range map[string]Role{"read": RoleRead, "WRITE": RoleWrite, "Admin": RoleAdmin} {
		if got, err := ParseRole(in); err != nil || got != want {
			t.Errorf("ParseRole(%q) = %v, %v", in, got, err)
		}
	}
	if _, err := ParseRole("root"); err == nil {
		t.Error("unknown role accepted")
	}
	if RoleAdmin.String() != "admin" || RoleNone.String() != "none" {
		t.Error("role names wrong")
	}
}

func TestRateLimiting(t *testing.T) {
	c := newCluster(t, 3, func(cfg *Config) { cfg.RateLimit = 2; cfg.RateBurst = 5 })
	l := c.waitLeader()
	limited, ok := 0, 0
	for i := 0; i < 25; i++ {
		r := c.req("GET", l.url("/v1/kv/k?consistency=serializable"), nil, nil)
		switch r.code {
		case http.StatusTooManyRequests:
			limited++
			if r.header.Get("Retry-After") == "" || r.apiError(t).Code != api.CodeRateLimited {
				t.Fatalf("429 without retry info: %v %s", r.header, r.body)
			}
		default:
			ok++
		}
	}
	if ok < 5 || limited < 10 {
		t.Fatalf("ok=%d limited=%d; the burst of 5 should pass and the rest be throttled", ok, limited)
	}
	if r := c.req("GET", l.url("/healthz"), nil, nil); r.code != 200 {
		t.Fatalf("health checks must never be rate limited: %d", r.code)
	}
}
