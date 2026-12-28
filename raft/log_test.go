package raft

import "testing"

func newTestLog(t *testing.T, term uint64, n uint64) *raftLog {
	t.Helper()
	st := NewMemoryStorage()
	if n > 0 {
		_ = st.Append(ents(term, 1, n))
	}
	return newLog(st)
}

func TestLogInitialCursors(t *testing.T) {
	l := newTestLog(t, 1, 0)
	if l.committed != 0 || l.applied != 0 || l.lastIndex() != 0 || l.lastTerm() != 0 {
		t.Fatalf("%+v", l)
	}
}

func TestIsUpToDate(t *testing.T) {
	l := newTestLog(t, 2, 3)
	cases := []struct {
		idx, term uint64
		want      bool
	}{
		{3, 2, true},    // identical
		{4, 2, true},    // longer, same term
		{2, 2, false},   // shorter, same term
		{1, 3, true},    // higher last term wins even if shorter
		{100, 1, false}, // lower last term loses even if longer
	}
	for _, c := range cases {
		if got := l.isUpToDate(c.idx, c.term); got != c.want {
			t.Errorf("isUpToDate(%d,%d) = %v, want %v", c.idx, c.term, got, c.want)
		}
	}
}

func TestMaybeAppendMatchesAndExtends(t *testing.T) {
	l := newTestLog(t, 1, 3)
	last, ok := l.maybeAppend(3, 1, 0, ents(2, 4, 5))
	if !ok || last != 5 || l.lastIndex() != 5 {
		t.Fatalf("last=%d ok=%v lastIndex=%d", last, ok, l.lastIndex())
	}
	// Re-sending the same entries changes nothing.
	last, ok = l.maybeAppend(3, 1, 0, ents(2, 4, 5))
	if !ok || last != 5 || l.lastIndex() != 5 {
		t.Fatalf("idempotent resend: last=%d ok=%v", last, ok)
	}
}

func TestMaybeAppendRejectsMismatch(t *testing.T) {
	l := newTestLog(t, 1, 3)
	if _, ok := l.maybeAppend(3, 2, 0, ents(2, 4, 4)); ok {
		t.Fatal("wrong prev term accepted")
	}
	if _, ok := l.maybeAppend(9, 1, 0, ents(2, 10, 10)); ok {
		t.Fatal("prev index beyond log accepted")
	}
	if l.lastIndex() != 3 {
		t.Fatal("rejected append modified the log")
	}
}

func TestMaybeAppendReplacesUncommittedConflict(t *testing.T) {
	l := newTestLog(t, 1, 5)
	l.commitTo(2)
	last, ok := l.maybeAppend(2, 1, 0, ents(3, 3, 4))
	if !ok || last != 4 {
		t.Fatalf("last=%d ok=%v", last, ok)
	}
	if l.lastIndex() != 4 {
		t.Fatalf("log not truncated to the leader's: last=%d", l.lastIndex())
	}
	if term, _ := l.term(3); term != 3 {
		t.Fatalf("entry 3 term = %d", term)
	}
}

func TestMaybeAppendPanicsOnCommittedConflict(t *testing.T) {
	l := newTestLog(t, 1, 5)
	l.commitTo(4)
	defer func() {
		if recover() == nil {
			t.Fatal("overwriting committed entries did not panic")
		}
	}()
	l.maybeAppend(2, 1, 0, ents(9, 3, 3))
}

func TestMaybeAppendCommitsMinOfLeaderAndLastNew(t *testing.T) {
	l := newTestLog(t, 1, 0)
	l.maybeAppend(0, 0, 10, ents(1, 1, 3))
	if l.committed != 3 {
		t.Fatalf("committed = %d, want 3 (capped at last new entry)", l.committed)
	}
	l.maybeAppend(3, 1, 4, ents(1, 4, 8))
	if l.committed != 4 {
		t.Fatalf("committed = %d, want 4", l.committed)
	}
}

func TestMaybeCommitOnlyCurrentTerm(t *testing.T) {
	st := NewMemoryStorage()
	_ = st.Append(ents(1, 1, 2))
	_ = st.Append(ents(2, 3, 4))
	l := newLog(st)
	if l.maybeCommit(2, 2) {
		t.Fatal("committed an older-term entry by counting")
	}
	if !l.maybeCommit(4, 2) || l.committed != 4 {
		t.Fatalf("committed = %d", l.committed)
	}
	if l.maybeCommit(3, 2) {
		t.Fatal("commit moved backwards")
	}
}

func TestNextEntsAndApplied(t *testing.T) {
	l := newTestLog(t, 1, 6)
	if l.hasNextEnts() {
		t.Fatal("nothing committed yet")
	}
	l.commitTo(4)
	next := l.nextEnts()
	if len(next) != 4 || next[0].Index != 1 {
		t.Fatalf("nextEnts = %+v", next)
	}
	l.appliedTo(3)
	next = l.nextEnts()
	if len(next) != 1 || next[0].Index != 4 {
		t.Fatalf("after applying 3: %+v", next)
	}
	l.appliedTo(4)
	if l.hasNextEnts() {
		t.Fatal("still has entries")
	}
}

func TestCommitAndApplyBoundsPanic(t *testing.T) {
	l := newTestLog(t, 1, 3)
	for name, fn := range map[string]func(){
		"commit past end":   func() { l.commitTo(9) },
		"apply uncommitted": func() { l.appliedTo(2) },
	} {
		func() {
			defer func() {
				if recover() == nil {
					t.Errorf("%s did not panic", name)
				}
			}()
			fn()
		}()
	}
}

func TestEntriesLimit(t *testing.T) {
	l := newTestLog(t, 1, 10)
	got, err := l.entries(3, 4)
	if err != nil || len(got) != 4 || got[0].Index != 3 {
		t.Fatalf("%+v %v", got, err)
	}
	got, _ = l.entries(8, 0)
	if len(got) != 3 {
		t.Fatalf("unbounded tail = %d", len(got))
	}
	if got, _ := l.entries(11, 5); got != nil {
		t.Fatalf("past end = %+v", got)
	}
}

func TestLogAfterSnapshot(t *testing.T) {
	st := NewMemoryStorage()
	_ = st.Append(ents(1, 1, 8))
	_ = st.SaveSnapshot(Snapshot{Index: 5})
	l := newLog(st)
	if l.committed != 5 || l.applied != 5 || l.firstIndex() != 6 {
		t.Fatalf("cursors after snapshot: %+v first=%d", l, l.firstIndex())
	}
	if term, err := l.term(5); err != nil || term != 1 {
		t.Fatalf("term at snapshot index = %d, %v", term, err)
	}
	if _, err := l.term(3); err == nil {
		t.Fatal("term of compacted index succeeded")
	}
	if !l.matchTerm(5, 1) || l.matchTerm(5, 2) {
		t.Fatal("matchTerm at snapshot point wrong")
	}
}
