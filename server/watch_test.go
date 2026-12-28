package server

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/VegetableDev0701/hello-go/api"
	"github.com/VegetableDev0701/hello-go/store"
)

func decodeEvent(t *testing.T, ev sseEvent) api.Event {
	t.Helper()
	var out api.Event
	if err := json.Unmarshal([]byte(ev.data), &out); err != nil {
		t.Fatalf("event data %q: %v", ev.data, err)
	}
	return out
}

func TestWatchStreamsEvents(t *testing.T) {
	c := newCluster(t, 3, nil)
	l := c.waitLeader()
	stream, code := c.openSSE(l.url("/v1/watch?prefix=app/"), nil)
	if code != 200 {
		t.Fatalf("watch status %d", code)
	}
	if ct := stream.resp.Header.Get("Content-Type"); ct != "text/event-stream" {
		t.Fatalf("content type %q", ct)
	}
	c.put(l, "other", "ignored", "")
	c.put(l, "app/a", "1", "")
	c.req("DELETE", l.url("/v1/kv/app/a"), nil, nil)

	put := stream.next(t)
	pe := decodeEvent(t, put)
	if put.event != "put" || string(pe.Key) != "app/a" || string(pe.Value) != "1" || put.id != strconv.FormatUint(pe.Revision, 10) {
		t.Fatalf("put event %+v / %+v", put, pe)
	}
	del := stream.next(t)
	if del.event != "delete" || string(decodeEvent(t, del).Key) != "app/a" {
		t.Fatalf("delete event %+v", del)
	}
}

func TestWatchSingleKeyAndFromRevision(t *testing.T) {
	c := newCluster(t, 3, nil)
	l := c.waitLeader()
	r1 := c.put(l, "k", "v1", "")
	var p1 api.PutResponse
	r1.json(t, &p1)
	c.put(l, "k", "v2", "")
	c.put(l, "other", "x", "")

	stream, code := c.openSSE(l.url("/v1/watch?key=k&from="+strconv.FormatUint(p1.Revision, 10)), nil)
	if code != 200 {
		t.Fatalf("status %d", code)
	}
	first := decodeEvent(t, stream.next(t))
	second := decodeEvent(t, stream.next(t))
	if string(first.Value) != "v1" || string(second.Value) != "v2" || first.Revision != p1.Revision {
		t.Fatalf("replay: %+v then %+v", first, second)
	}
}

func TestWatchResumesWithLastEventID(t *testing.T) {
	c := newCluster(t, 3, nil)
	l := c.waitLeader()
	stream, _ := c.openSSE(l.url("/v1/watch?prefix=seq/"), nil)
	for i := 0; i < 3; i++ {
		c.put(l, "seq/"+strconv.Itoa(i), "v", "")
	}
	var lastID string
	for i := 0; i < 3; i++ {
		lastID = stream.next(t).id
	}
	stream.resp.Body.Close()
	c.put(l, "seq/3", "v", "")
	c.put(l, "seq/4", "v", "")

	resumed, code := c.openSSE(l.url("/v1/watch?prefix=seq/"), map[string]string{"Last-Event-ID": lastID})
	if code != 200 {
		t.Fatalf("status %d", code)
	}
	if e := decodeEvent(t, resumed.next(t)); string(e.Key) != "seq/3" {
		t.Fatalf("first resumed event = %s, want seq/3 (no gap, no repeat)", e.Key)
	}
	if e := decodeEvent(t, resumed.next(t)); string(e.Key) != "seq/4" {
		t.Fatalf("second resumed event = %s", e.Key)
	}
}

func TestWatchHeartbeats(t *testing.T) {
	c := newCluster(t, 3, nil)
	l := c.waitLeader()
	stream, _ := c.openSSE(l.url("/v1/watch"), nil)
	deadline := time.Now().Add(3 * time.Second)
	done := make(chan bool, 1)
	go func() {
		for time.Now().Before(deadline) {
			line, err := stream.br.ReadString('\n')
			if err != nil {
				done <- false
				return
			}
			if strings.HasPrefix(line, ": ping") {
				done <- true
				return
			}
		}
		done <- false
	}()
	select {
	case ok := <-done:
		if !ok {
			t.Fatal("no heartbeat comment arrived")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for a heartbeat")
	}
}

func TestWatchOnFollowerSeesReplicatedWrites(t *testing.T) {
	c := newCluster(t, 3, nil)
	l := c.waitLeader()
	f := c.follower()
	stream, code := c.openSSE(f.url("/v1/watch?prefix=x/"), nil)
	if code != 200 {
		t.Fatalf("follower watch status %d", code)
	}
	c.put(l, "x/1", "v", "")
	if e := decodeEvent(t, stream.next(t)); string(e.Key) != "x/1" {
		t.Fatalf("event %+v", e)
	}
}

func TestWatchReportsTTLExpiry(t *testing.T) {
	c := newCluster(t, 3, nil)
	l := c.waitLeader()
	stream, _ := c.openSSE(l.url("/v1/watch?key=lease"), nil)
	c.put(l, "lease", "v", "ttl_ms=100")
	if ev := stream.next(t); ev.event != "put" {
		t.Fatalf("first event %+v", ev)
	}
	if ev := stream.next(t); ev.event != "expire" {
		t.Fatalf("second event %+v, want expire", ev)
	}
}

func TestWatchParameterValidation(t *testing.T) {
	c := newCluster(t, 3, nil)
	l := c.waitLeader()
	for _, q := range []string{"?from=abc", "?prefix_b64=@@@"} {
		if _, code := c.openSSE(l.url("/v1/watch"+q), nil); code != 400 {
			t.Errorf("%s: status %d", q, code)
		}
	}
	if _, code := c.openSSE(l.url("/v1/watch"), map[string]string{"Last-Event-ID": "nope"}); code != 400 {
		t.Errorf("bad Last-Event-ID: status %d", code)
	}
}

func TestCompactedHistoryIsReportedAsGone(t *testing.T) {
	c := newCluster(t, 3, nil)
	l := c.waitLeader()
	rec := httptest.NewRecorder()
	l.srv.failure(rec, httptest.NewRequest("GET", "/v1/watch?from=1", nil), store.ErrCompacted)
	if rec.Code != http.StatusGone {
		t.Fatalf("status %d, want 410", rec.Code)
	}
	var e api.Error
	if err := json.Unmarshal(rec.Body.Bytes(), &e); err != nil || e.Code != api.CodeCompacted {
		t.Fatalf("body %s", rec.Body)
	}
}

func TestWatchGaugeTracksOpenStreams(t *testing.T) {
	c := newCluster(t, 3, nil)
	l := c.waitLeader()
	s1, _ := c.openSSE(l.url("/v1/watch"), nil)
	s2, _ := c.openSSE(l.url("/v1/watch"), nil)
	waitFor(t, "two streams counted", func() bool { return l.srv.watches.Value() == 2 })
	s1.resp.Body.Close()
	s2.resp.Body.Close()
	waitFor(t, "streams released", func() bool { return l.srv.watches.Value() == 0 })
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}
