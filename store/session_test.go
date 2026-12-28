package store

import (
	"testing"
	"time"
)

func withSession(cmd *Command, client, seq uint64) *Command {
	cmd.ClientID, cmd.Seq = client, seq
	return cmd
}

func TestRetriedCommandIsAppliedOnce(t *testing.T) {
	s := newTestStore(t)
	s.put("counter", "0")
	cas := func() *Command {
		return withSession(CompareAndSwap([]byte("counter"), []byte("0"), []byte("1"), true), 7, 1)
	}
	first := s.do(cas())
	if !first.Succeeded {
		t.Fatal("first attempt failed")
	}
	rev := s.mustGet("counter").ModRev
	// The same command again, as a client retry after a lost reply.
	second := s.do(cas())
	if !second.Succeeded || second.Revision != first.Revision {
		t.Fatalf("retry returned %+v, want the original %+v", second, first)
	}
	if got := s.mustGet("counter"); got.ModRev != rev {
		t.Fatalf("retry re-executed: mod rev %d -> %d", rev, got.ModRev)
	}
}

func TestRetryReturnsOriginalOutcomeEvenIfStateChanged(t *testing.T) {
	s := newTestStore(t)
	s.do(withSession(Put([]byte("k"), []byte("mine"), 0), 1, 1))
	s.put("k", "someone-else")
	retry := s.do(withSession(Put([]byte("k"), []byte("mine"), 0), 1, 1))
	if retry.Code != CodeOK {
		t.Fatalf("retry: %+v", retry)
	}
	if got := string(s.mustGet("k").Value); got != "someone-else" {
		t.Fatalf("retry overwrote newer data: %q", got)
	}
}

func TestStaleSequenceNumberIsRefused(t *testing.T) {
	s := newTestStore(t)
	s.do(withSession(Put([]byte("a"), []byte("1"), 0), 5, 1))
	s.do(withSession(Put([]byte("b"), []byte("2"), 0), 5, 2))
	r := s.do(withSession(Put([]byte("c"), []byte("3"), 0), 5, 1))
	if r.Code != CodeStaleSeq {
		t.Fatalf("code = %d, want CodeStaleSeq", r.Code)
	}
	s.missing("c")
}

func TestSessionsAreIndependent(t *testing.T) {
	s := newTestStore(t)
	s.do(withSession(Put([]byte("a"), []byte("1"), 0), 1, 1))
	r := s.do(withSession(Put([]byte("b"), []byte("2"), 0), 2, 1)) // same seq, other client
	if r.Code != CodeOK {
		t.Fatalf("other client's seq 1 refused: %+v", r)
	}
	s.mustGet("b")
}

func TestZeroClientIDDisablesDeduplication(t *testing.T) {
	s := newTestStore(t)
	s.do(Put([]byte("k"), []byte("1"), 0))
	r := s.do(Put([]byte("k"), []byte("2"), 0))
	if r.Code != CodeOK || string(s.mustGet("k").Value) != "2" {
		t.Fatalf("plain commands must always execute: %+v", r)
	}
}

func TestSessionSurvivesReopen(t *testing.T) {
	dir := t.TempDir()
	s := openStore(t, dir, Options{})
	first := s.do(withSession(Put([]byte("k"), []byte("v"), 0), 9, 1))
	_ = s.Close()
	s = openStore(t, dir, Options{})
	defer s.Close()
	retry := s.do(withSession(Put([]byte("k"), []byte("v"), 0), 9, 1))
	if retry.Revision != first.Revision {
		t.Fatalf("retry after reopen re-executed: %d vs %d", retry.Revision, first.Revision)
	}
}

func TestIdleSessionsAreSweptButActiveOnesKept(t *testing.T) {
	s := openStore(t, t.TempDir(), Options{SessionTTL: time.Minute})
	defer s.Close()
	s.advance(time.Second)
	s.do(withSession(Put([]byte("a"), []byte("1"), 0), 100, 1)) // goes idle
	s.advance(50 * time.Second)
	s.do(withSession(Put([]byte("b"), []byte("1"), 0), 200, 1)) // stays active
	s.advance(30 * time.Second)                                 // client 100 idle for 80s, client 200 for 30s
	if r := sweep(s); r.Swept != 1 {
		t.Fatalf("swept %d sessions, want 1", r.Swept)
	}
	s.mu.RLock()
	_, ok100, _ := s.loadSession(100)
	_, ok200, _ := s.loadSession(200)
	s.mu.RUnlock()
	if ok100 || !ok200 {
		t.Fatalf("sessions after sweep: 100=%v 200=%v", ok100, ok200)
	}
}

func TestLargeResponsesAreTruncatedInTheSession(t *testing.T) {
	s := newTestStore(t)
	big := make([]byte, 100<<10)
	s.put("k", string(big))
	// WantPrev makes the response carry the 100 KiB previous value.
	cmd := withSession(Put([]byte("k"), []byte("new"), 0), 3, 1)
	first := s.do(cmd)
	if len(first.Results[0].Prev) != len(big) {
		t.Fatal("the first response should carry the previous value")
	}
	retry := s.do(withSession(Put([]byte("k"), []byte("new"), 0), 3, 1))
	if retry.Code != CodeOK || retry.Revision != first.Revision || len(retry.Results) != 0 {
		t.Fatalf("cached response should be the compact form: %+v", retry)
	}
}
