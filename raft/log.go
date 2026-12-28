package raft

import "fmt"

// raftLog layers the commit and apply cursors on top of Storage and enforces
// the log-matching rules for appends.
type raftLog struct {
	st        Storage
	committed uint64
	applied   uint64
}

func newLog(st Storage) *raftLog {
	first := st.FirstIndex()
	return &raftLog{st: st, committed: first - 1, applied: first - 1}
}

func (l *raftLog) firstIndex() uint64 { return l.st.FirstIndex() }
func (l *raftLog) lastIndex() uint64  { return l.st.LastIndex() }

func (l *raftLog) lastTerm() uint64 {
	t, err := l.term(l.lastIndex())
	if err != nil {
		panic(fmt.Sprintf("raft: unexpected error getting last term: %v", err))
	}
	return t
}

// term returns the term of entry i. Indexes below the snapshot point or above
// the last entry yield an error; index 0 has term 0.
func (l *raftLog) term(i uint64) (uint64, error) {
	if i+1 < l.firstIndex() || i > l.lastIndex() {
		if i > l.lastIndex() {
			return 0, ErrUnavailable
		}
		return 0, ErrCompacted
	}
	return l.st.Term(i)
}

func (l *raftLog) zeroTermOnErr(i uint64) uint64 {
	t, _ := l.term(i)
	return t
}

func (l *raftLog) matchTerm(i, term uint64) bool {
	t, err := l.term(i)
	return err == nil && t == term
}

// findConflict returns the index of the first entry whose term differs from
// the log, or that is missing from it; 0 if the log already holds them all.
func (l *raftLog) findConflict(ents []Entry) uint64 {
	for _, e := range ents {
		if !l.matchTerm(e.Index, e.Term) {
			return e.Index
		}
	}
	return 0
}

// maybeAppend implements the follower side of AppendEntries. It returns the
// index of the last new entry and whether the previous-entry check passed.
func (l *raftLog) maybeAppend(prevIndex, prevTerm, leaderCommit uint64, ents []Entry) (uint64, bool) {
	if !l.matchTerm(prevIndex, prevTerm) {
		return 0, false
	}
	lastNew := prevIndex + uint64(len(ents))
	if ci := l.findConflict(ents); ci != 0 {
		if ci <= l.committed {
			panic(fmt.Sprintf("raft: entry %d conflicts with committed entry [committed(%d)]", ci, l.committed))
		}
		if err := l.append(ents[ci-(prevIndex+1):]...); err != nil {
			panic(err)
		}
	}
	l.commitTo(min(leaderCommit, lastNew))
	return lastNew, true
}

func (l *raftLog) append(ents ...Entry) error {
	if len(ents) == 0 {
		return nil
	}
	if after := ents[0].Index - 1; after < l.committed {
		return fmt.Errorf("raft: appending at %d would overwrite committed entries (committed %d)", after, l.committed)
	}
	return l.st.Append(ents)
}

func (l *raftLog) commitTo(c uint64) {
	if c <= l.committed {
		return
	}
	if c > l.lastIndex() {
		panic(fmt.Sprintf("raft: commit %d is out of range [lastIndex(%d)]", c, l.lastIndex()))
	}
	l.committed = c
}

func (l *raftLog) appliedTo(i uint64) {
	if i == 0 {
		return
	}
	if l.committed < i || i < l.applied {
		panic(fmt.Sprintf("raft: applied(%d) is out of range [prevApplied(%d), committed(%d)]", i, l.applied, l.committed))
	}
	l.applied = i
}

// maybeCommit advances the commit index to maxIndex if that entry belongs to
// the given (current) term. Raft never commits older-term entries by counting.
func (l *raftLog) maybeCommit(maxIndex, term uint64) bool {
	if maxIndex > l.committed && l.zeroTermOnErr(maxIndex) == term {
		l.commitTo(maxIndex)
		return true
	}
	return false
}

// isUpToDate implements the election restriction (section 5.4.1).
func (l *raftLog) isUpToDate(lastIndex, term uint64) bool {
	lt := l.lastTerm()
	return term > lt || (term == lt && lastIndex >= l.lastIndex())
}

// entries returns up to max entries starting at i.
func (l *raftLog) entries(i uint64, max int) ([]Entry, error) {
	last := l.lastIndex()
	if i > last {
		return nil, nil
	}
	hi := last + 1
	if max > 0 && i+uint64(max) < hi {
		hi = i + uint64(max)
	}
	return l.st.Entries(i, hi)
}

func (l *raftLog) hasNextEnts() bool { return l.committed > l.applied }

// nextEnts returns committed entries not yet handed to the application.
func (l *raftLog) nextEnts() []Entry {
	if !l.hasNextEnts() {
		return nil
	}
	ents, err := l.st.Entries(max(l.applied+1, l.firstIndex()), l.committed+1)
	if err != nil {
		panic(fmt.Sprintf("raft: unexpected error fetching committed entries: %v", err))
	}
	return ents
}

// restore resets the cursors after a snapshot replaced the log.
func (l *raftLog) restore(s Snapshot) {
	l.committed = s.Index
}
