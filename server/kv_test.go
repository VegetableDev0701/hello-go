package server

import (
	"encoding/base64"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/VegetableDev0701/hello-go/api"
	"github.com/VegetableDev0701/hello-go/store"
)

func TestPutGetDelete(t *testing.T) {
	c := newCluster(t, 3, nil)
	l := c.waitLeader()
	r := c.put(l, "greeting", "hello", "")
	if r.code != 200 {
		t.Fatalf("put: %d %s", r.code, r.body)
	}
	var pr api.PutResponse
	r.json(t, &pr)
	if pr.Revision == 0 || pr.HadPrev {
		t.Fatalf("put response %+v", pr)
	}
	g := c.get(l, "greeting", "")
	if g.code != 200 || string(g.body) != "hello" {
		t.Fatalf("get: %d %q", g.code, g.body)
	}
	if g.header.Get(api.HeaderModRevision) != strconv.FormatUint(pr.Revision, 10) || g.header.Get(api.HeaderCreateRevision) == "" {
		t.Fatalf("revision headers: %v", g.header)
	}
	// Overwrite reports the previous value.
	r = c.put(l, "greeting", "hi", "")
	r.json(t, &pr)
	if !pr.HadPrev || string(pr.PrevValue) != "hello" {
		t.Fatalf("overwrite response %+v", pr)
	}
	d := c.req("DELETE", l.url("/v1/kv/greeting"), nil, nil)
	var dr api.DeleteResponse
	d.json(t, &dr)
	if d.code != 200 || dr.Deleted != 1 {
		t.Fatalf("delete: %d %+v", d.code, dr)
	}
	if g := c.get(l, "greeting", ""); g.code != 404 || g.apiError(t).Code != api.CodeNotFound {
		t.Fatalf("get after delete: %d %s", g.code, g.body)
	}
}

func TestKeysWithSlashesAndBinaryValues(t *testing.T) {
	c := newCluster(t, 3, nil)
	l := c.waitLeader()
	val := make([]byte, 5000)
	for i := range val {
		val[i] = byte(i)
	}
	if r := c.put(l, "a/b/c.txt", string(val), ""); r.code != 200 {
		t.Fatalf("put: %d %s", r.code, r.body)
	}
	g := c.get(l, "a/b/c.txt", "")
	if g.code != 200 || string(g.body) != string(val) {
		t.Fatalf("binary round trip failed: %d, %d bytes", g.code, len(g.body))
	}
	head := c.req("HEAD", l.url("/v1/kv/a/b/c.txt"), nil, nil)
	if head.code != 200 || len(head.body) != 0 || head.header.Get("Content-Length") != "5000" {
		t.Fatalf("head: %d len=%d cl=%s", head.code, len(head.body), head.header.Get("Content-Length"))
	}
}

func TestFollowerRedirectsToLeader(t *testing.T) {
	c := newCluster(t, 3, nil)
	l := c.waitLeader()
	f := c.follower()
	r := c.req("PUT", f.url("/v1/kv/k?ttl=1h"), []byte("v"), nil)
	if r.code != http.StatusTemporaryRedirect {
		t.Fatalf("code = %d, body %s", r.code, r.body)
	}
	if loc := r.header.Get("Location"); loc != l.url("/v1/kv/k?ttl=1h") {
		t.Fatalf("Location = %q, want %q", loc, l.url("/v1/kv/k?ttl=1h"))
	}
	if e := r.apiError(t); e.Code != api.CodeNotLeader || e.Leader != l.ts.Listener.Addr().String() {
		t.Fatalf("error body %+v", e)
	}
	// Reads need the leader too (linearizable by default).
	if g := c.get(f, "k", ""); g.code != http.StatusTemporaryRedirect {
		t.Fatalf("follower read code = %d", g.code)
	}
}

func TestStandardClientFollowsRedirectWithBody(t *testing.T) {
	c := newCluster(t, 3, nil)
	f := c.follower()
	req, _ := http.NewRequest("PUT", f.url("/v1/kv/followed"), strings.NewReader("payload"))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatalf("code = %d", resp.StatusCode)
	}
	if g := c.get(c.waitLeader(), "followed", ""); string(g.body) != "payload" {
		t.Fatalf("redirected write lost its body: %q", g.body)
	}
}

func TestSerializableReadOnFollower(t *testing.T) {
	c := newCluster(t, 3, nil)
	l := c.waitLeader()
	c.put(l, "k", "v", "")
	f := c.follower()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		g := c.get(f, "k", "consistency=serializable")
		if g.code == 200 {
			if g.header.Get(api.HeaderStale) != "true" || string(g.body) != "v" {
				t.Fatalf("stale read: %v %q", g.header, g.body)
			}
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("follower never served the replicated key")
}

func TestInvalidConsistency(t *testing.T) {
	c := newCluster(t, 3, nil)
	l := c.waitLeader()
	if g := c.get(l, "k", "consistency=wishful"); g.code != 400 {
		t.Fatalf("code = %d", g.code)
	}
}

func TestPreconditions(t *testing.T) {
	c := newCluster(t, 3, nil)
	l := c.waitLeader()
	if r := c.put(l, "lock", "a", "if_absent=true"); r.code != 200 {
		t.Fatalf("first create: %d %s", r.code, r.body)
	}
	r := c.put(l, "lock", "b", "if_absent=true")
	if r.code != http.StatusPreconditionFailed || r.apiError(t).Code != api.CodePrecondition {
		t.Fatalf("second create: %d %s", r.code, r.body)
	}
	g := c.get(l, "lock", "")
	rev := g.header.Get(api.HeaderModRevision)
	if r := c.put(l, "lock", "c", "if_mod_revision=999999"); r.code != http.StatusPreconditionFailed {
		t.Fatalf("stale revision accepted: %d", r.code)
	}
	if r := c.put(l, "lock", "c", "if_mod_revision="+rev); r.code != 200 {
		t.Fatalf("matching revision refused: %d %s", r.code, r.body)
	}
	if g := c.get(l, "lock", ""); string(g.body) != "c" {
		t.Fatalf("value = %q", g.body)
	}
}

func TestTTLExpiresThroughTheClockTick(t *testing.T) {
	c := newCluster(t, 3, nil)
	l := c.waitLeader()
	if r := c.put(l, "temp", "v", "ttl_ms=150"); r.code != 200 {
		t.Fatalf("put: %d %s", r.code, r.body)
	}
	g := c.get(l, "temp", "")
	if g.code != 200 || g.header.Get(api.HeaderExpiresAt) == "" {
		t.Fatalf("fresh key: %d %v", g.code, g.header)
	}
	// No further writes: only the leader's periodic tick advances the clock.
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if c.get(l, "temp", "").code == 404 {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("the key never expired")
}

func TestTTLParameterValidation(t *testing.T) {
	c := newCluster(t, 3, nil)
	l := c.waitLeader()
	for _, q := range []string{"ttl=banana", "ttl=-5s", "ttl_ms=abc", "ttl_ms=-1", "if_mod_revision=x"} {
		if r := c.put(l, "k", "v", q); r.code != 400 {
			t.Errorf("%s: code %d", q, r.code)
		}
	}
}

func TestValueSizeLimit(t *testing.T) {
	c := newCluster(t, 3, nil)
	l := c.waitLeader()
	big := strings.Repeat("x", store.MaxValueSize+1)
	if r := c.put(l, "big", big, ""); r.code != http.StatusRequestEntityTooLarge || r.apiError(t).Code != api.CodeTooLarge {
		t.Fatalf("oversized value: %d", r.code)
	}
	ok := strings.Repeat("x", store.MaxValueSize)
	if r := c.put(l, "max", ok, ""); r.code != 200 {
		t.Fatalf("maximum value refused: %d %s", r.code, r.body)
	}
}

func TestRangeEndpoint(t *testing.T) {
	c := newCluster(t, 3, nil)
	l := c.waitLeader()
	for i := 0; i < 12; i++ {
		c.put(l, "user/"+strconv.Itoa(100+i), "u"+strconv.Itoa(i), "")
	}
	c.put(l, "other", "x", "")

	rangeOf := func(query string) api.RangeResponse {
		t.Helper()
		var rr api.RangeResponse // a fresh value each time: json reuses slice elements
		c.req("GET", l.url("/v1/range"+query), nil, nil).json(t, &rr)
		return rr
	}
	if rr := rangeOf("?prefix=user/"); len(rr.KVs) != 12 || string(rr.KVs[0].Key) != "user/100" || string(rr.KVs[0].Value) != "u0" {
		t.Fatalf("prefix range: %d kvs", len(rr.KVs))
	}
	if rr := rangeOf("?prefix=user/&limit=5&keys_only=true"); len(rr.KVs) != 5 || !rr.More || rr.KVs[0].Value != nil {
		t.Fatalf("limited keys-only: %d more=%v", len(rr.KVs), rr.More)
	}
	if rr := rangeOf("?start=user/103&end=user/106"); len(rr.KVs) != 3 {
		t.Fatalf("start/end: %d", len(rr.KVs))
	}
	if rr := rangeOf("?key=other"); len(rr.KVs) != 1 || string(rr.KVs[0].Value) != "x" {
		t.Fatalf("single key: %d", len(rr.KVs))
	}
	if rr := rangeOf(""); len(rr.KVs) != 13 {
		t.Fatalf("all keys: %d", len(rr.KVs))
	}
	for _, bad := range []string{"limit=-1", "limit=x", "prefix_b64=%%%"} {
		if r := c.req("GET", l.url("/v1/range?"+bad), nil, nil); r.code != 400 {
			t.Errorf("%s: code %d", bad, r.code)
		}
	}
}

func TestBinaryKeysViaBase64(t *testing.T) {
	c := newCluster(t, 3, nil)
	l := c.waitLeader()
	key := []byte{0x00, 0xff, 0x10, 'k'}
	req := api.TxnRequest{Success: []api.Mutation{{Type: api.MutPut, Key: key, Value: []byte("bin")}}}
	if r := c.postJSON(l, "/v1/txn", req); r.code != 200 {
		t.Fatalf("txn: %d %s", r.code, r.body)
	}
	var rr api.RangeResponse
	q := "?key_b64=" + url.QueryEscape(base64.StdEncoding.EncodeToString(key))
	c.req("GET", l.url("/v1/range"+q), nil, nil).json(t, &rr)
	if len(rr.KVs) != 1 || string(rr.KVs[0].Value) != "bin" {
		t.Fatalf("binary key lookup: %+v", rr)
	}
}

func TestTxnEndpoint(t *testing.T) {
	c := newCluster(t, 3, nil)
	l := c.waitLeader()
	c.put(l, "balance", "100", "")
	txn := api.TxnRequest{
		Compare: []api.Compare{{Key: []byte("balance"), Target: api.TargetValue, Op: api.OpEqual, Value: []byte("100")}},
		Success: []api.Mutation{
			{Type: api.MutPut, Key: []byte("balance"), Value: []byte("70"), Prev: true},
			{Type: api.MutPut, Key: []byte("ledger/1"), Value: []byte("-30")},
		},
		Failure: []api.Mutation{{Type: api.MutPut, Key: []byte("failed"), Value: []byte("1")}},
	}
	r := c.postJSON(l, "/v1/txn", txn)
	var tr api.TxnResponse
	r.json(t, &tr)
	if r.code != 200 || !tr.Succeeded || len(tr.Results) != 2 || string(tr.Results[0].PrevValue) != "100" {
		t.Fatalf("txn: %d %+v", r.code, tr)
	}
	// The same transaction again: the compare now fails and the else branch runs.
	r = c.postJSON(l, "/v1/txn", txn)
	r.json(t, &tr)
	if r.code != 200 || tr.Succeeded {
		t.Fatalf("second txn: %d %+v", r.code, tr)
	}
	if g := c.get(l, "failed", ""); g.code != 200 {
		t.Fatal("else branch did not run")
	}
	if g := c.get(l, "balance", ""); string(g.body) != "70" {
		t.Fatalf("balance = %q", g.body)
	}
}

func TestTxnValidation(t *testing.T) {
	c := newCluster(t, 3, nil)
	l := c.waitLeader()
	cases := map[string]string{
		"bad json":         `{"compare": [`,
		"unknown field":    `{"nonsense": 1}`,
		"bad target":       `{"compare":[{"key":"YQ==","target":"color","op":"="}]}`,
		"bad operator":     `{"compare":[{"key":"YQ==","target":"value","op":"~"}]}`,
		"bad mutation":     `{"success":[{"type":"explode","key":"YQ=="}]}`,
		"empty key":        `{"success":[{"type":"put","key":"","value":"dg=="}]}`,
		"negative ttl":     `{"success":[{"type":"put","key":"YQ==","ttl_ms":-5}]}`,
		"op not valid for": `{"compare":[{"key":"YQ==","target":"value","op":"<"}]}`,
	}
	for name, body := range cases {
		r := c.req("POST", l.url("/v1/txn"), []byte(body), nil)
		if r.code != 400 || r.apiError(t).Code != api.CodeInvalid {
			t.Errorf("%s: %d %s", name, r.code, r.body)
		}
	}
}

func TestDeleteRangeEndpoint(t *testing.T) {
	c := newCluster(t, 3, nil)
	l := c.waitLeader()
	for i := 0; i < 10; i++ {
		c.put(l, "tmp/"+strconv.Itoa(i), "x", "")
	}
	c.put(l, "tmpfile", "keep", "")
	c.put(l, "zebra", "keep", "")
	r := c.postJSON(l, "/v1/delete_range", api.DeleteRangeRequest{Start: []byte("tmp/"), Prefix: true})
	var dr api.DeleteResponse
	r.json(t, &dr)
	if r.code != 200 || dr.Deleted != 10 || dr.More {
		t.Fatalf("prefix delete: %d %+v", r.code, dr)
	}
	for _, k := range []string{"tmpfile", "zebra"} {
		if c.get(l, k, "").code != 200 {
			t.Fatalf("%s was deleted", k)
		}
	}
	// A bare start key deletes only that key.
	r = c.postJSON(l, "/v1/delete_range", api.DeleteRangeRequest{Start: []byte("zebra")})
	r.json(t, &dr)
	if dr.Deleted != 1 || c.get(l, "tmpfile", "").code != 200 {
		t.Fatalf("single delete: %+v", dr)
	}
	// An empty prefix means everything.
	r = c.postJSON(l, "/v1/delete_range", api.DeleteRangeRequest{Prefix: true})
	r.json(t, &dr)
	if dr.Deleted != 1 {
		t.Fatalf("delete everything: %+v", dr)
	}
}

func TestIdempotentRetriesWithSessionHeaders(t *testing.T) {
	c := newCluster(t, 3, nil)
	l := c.waitLeader()
	hdr := map[string]string{api.HeaderClientID: "4242", api.HeaderSeq: "1"}
	u := l.url("/v1/kv/once")
	first := c.req("PUT", u, []byte("v1"), hdr)
	var a, b api.PutResponse
	first.json(t, &a)
	c.put(l, "once", "someone-else", "") // a different writer in between
	retry := c.req("PUT", u, []byte("v1"), hdr)
	retry.json(t, &b)
	if first.code != 200 || retry.code != 200 || a.Revision != b.Revision {
		t.Fatalf("retry returned a different outcome: %+v vs %+v", a, b)
	}
	if g := c.get(l, "once", ""); string(g.body) != "someone-else" {
		t.Fatalf("the retry re-executed and clobbered newer data: %q", g.body)
	}
	// Once the client has moved on to sequence 2, replaying sequence 1 is refused.
	if r := c.req("PUT", u, []byte("v2"), map[string]string{api.HeaderClientID: "4242", api.HeaderSeq: "2"}); r.code != 200 {
		t.Fatalf("seq 2: %d %s", r.code, r.body)
	}
	r := c.req("PUT", u, []byte("late"), map[string]string{api.HeaderClientID: "4242", api.HeaderSeq: "1"})
	if r.code != http.StatusConflict || r.apiError(t).Code != api.CodeStaleSequence {
		t.Fatalf("stale sequence: %d %s", r.code, r.body)
	}
	if g := c.get(l, "once", ""); string(g.body) != "v2" {
		t.Fatalf("a stale replay changed the value to %q", g.body)
	}
	if r := c.req("PUT", u, []byte("x"), map[string]string{api.HeaderClientID: "abc"}); r.code != 400 {
		t.Fatalf("bad client id: %d", r.code)
	}
}

func TestRequestIDEcho(t *testing.T) {
	c := newCluster(t, 3, nil)
	l := c.waitLeader()
	r := c.req("GET", l.url("/healthz"), nil, map[string]string{api.HeaderRequestID: "trace-123"})
	if r.header.Get(api.HeaderRequestID) != "trace-123" {
		t.Fatalf("request id = %q", r.header.Get(api.HeaderRequestID))
	}
	if r := c.req("GET", l.url("/healthz"), nil, nil); r.header.Get(api.HeaderRequestID) == "" {
		t.Fatal("no request id generated")
	}
}

func TestEmptyKeyAndUnknownRoutes(t *testing.T) {
	c := newCluster(t, 3, nil)
	l := c.waitLeader()
	if r := c.req("GET", l.url("/v1/kv/"), nil, nil); r.code != 400 {
		t.Fatalf("empty key: %d", r.code)
	}
	if r := c.req("GET", l.url("/nope"), nil, nil); r.code != 404 {
		t.Fatalf("unknown route: %d", r.code)
	}
	if r := c.req("PATCH", l.url("/v1/kv/k"), nil, nil); r.code != 405 {
		t.Fatalf("wrong method: %d", r.code)
	}
}

func TestRedirectUsesConfiguredScheme(t *testing.T) {
	c := newCluster(t, 3, func(cfg *Config) { cfg.Scheme = "https" })
	l := c.waitLeader()
	f := c.follower()
	r := c.req("PUT", f.url("/v1/kv/k"), []byte("v"), nil)
	want := "https://" + l.ts.Listener.Addr().String() + "/v1/kv/k"
	if r.code != http.StatusTemporaryRedirect || r.header.Get("Location") != want {
		t.Fatalf("code %d, Location %q, want %q", r.code, r.header.Get("Location"), want)
	}
}
