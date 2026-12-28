package raft

import (
	"errors"
	"fmt"
	"sync"
)

// Errors returned by Storage implementations.
var (
	// ErrCompacted means the requested index is older than the retained log.
	ErrCompacted = errors.New("raft: requested index is unavailable due to compaction")
	// ErrUnavailable means the requested index is beyond the end of the log.
	ErrUnavailable = errors.New("raft: requested entry is unavailable")
)

// Storage persists the log, the hard state and the latest snapshot. Methods
// that modify state must be durable when they return.
type Storage interface {
	// InitialState returns the persisted hard state.
	InitialState() (HardState, error)
	// SetHardState persists term and vote.
	SetHardState(HardState) error
	// FirstIndex is the index of the first retained entry (snapshot index + 1).
	FirstIndex() uint64
	// LastIndex is the index of the last entry, or the snapshot index if none.
	LastIndex() uint64
	// Term returns the term of entry i. It works for the snapshot index too.
	Term(i uint64) (uint64, error)
	// Entries returns entries in [lo, hi).
	Entries(lo, hi uint64) ([]Entry, error)
	// Append stores entries, first discarding any existing entries at or after
	// entries[0].Index. entries[0].Index must not exceed LastIndex()+1.
	Append(entries []Entry) error
	// Snapshot returns the most recent snapshot, which may be empty.
	Snapshot() Snapshot
	// SaveSnapshot records a locally produced snapshot and discards log entries
	// up to and including s.Index.
	SaveSnapshot(s Snapshot) error
	// ApplySnapshot replaces the whole log with a snapshot received from the leader.
	ApplySnapshot(s Snapshot) error
}

// MemoryStorage is an in-memory Storage. It is the reference implementation
// and the base of the file-backed one.
type MemoryStorage struct {
	mu   sync.Mutex
	hard HardState
	snap Snapshot
	// ents[0] is a placeholder carrying the index and term of the entry just
	// before the first real one (the snapshot point), so ents[i] has index
	// ents[0].Index + i.
	ents []Entry
}

// NewMemoryStorage returns an empty storage.
func NewMemoryStorage() *MemoryStorage {
	return &MemoryStorage{ents: []Entry{{}}}
}

// InitialState implements Storage.
func (m *MemoryStorage) InitialState() (HardState, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.hard, nil
}

// SetHardState implements Storage.
func (m *MemoryStorage) SetHardState(h HardState) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.hard = h
	return nil
}

func (m *MemoryStorage) firstLocked() uint64 { return m.ents[0].Index + 1 }
func (m *MemoryStorage) lastLocked() uint64  { return m.ents[0].Index + uint64(len(m.ents)) - 1 }

// FirstIndex implements Storage.
func (m *MemoryStorage) FirstIndex() uint64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.firstLocked()
}

// LastIndex implements Storage.
func (m *MemoryStorage) LastIndex() uint64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.lastLocked()
}

// Term implements Storage.
func (m *MemoryStorage) Term(i uint64) (uint64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	off := m.ents[0].Index
	if i < off {
		return 0, ErrCompacted
	}
	if i > m.lastLocked() {
		return 0, ErrUnavailable
	}
	return m.ents[i-off].Term, nil
}

// Entries implements Storage.
func (m *MemoryStorage) Entries(lo, hi uint64) ([]Entry, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	off := m.ents[0].Index
	if lo <= off {
		return nil, ErrCompacted
	}
	if hi > m.lastLocked()+1 {
		return nil, ErrUnavailable
	}
	if lo > hi {
		return nil, fmt.Errorf("raft: invalid range [%d,%d)", lo, hi)
	}
	out := make([]Entry, hi-lo)
	copy(out, m.ents[lo-off:hi-off])
	return out, nil
}

// Append implements Storage.
func (m *MemoryStorage) Append(entries []Entry) error {
	if len(entries) == 0 {
		return nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	first := m.firstLocked()
	last := entries[0].Index + uint64(len(entries)) - 1
	if last < first {
		return nil // everything is already compacted away
	}
	if entries[0].Index < first {
		entries = entries[first-entries[0].Index:]
	}
	off := entries[0].Index - m.ents[0].Index
	switch {
	case uint64(len(m.ents)) > off:
		m.ents = append(append([]Entry(nil), m.ents[:off]...), entries...)
	case uint64(len(m.ents)) == off:
		m.ents = append(m.ents, entries...)
	default:
		return fmt.Errorf("raft: missing log entry [last: %d, append at: %d]", m.lastLocked(), entries[0].Index)
	}
	return nil
}

// Snapshot implements Storage.
func (m *MemoryStorage) Snapshot() Snapshot {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.snap
}

// SaveSnapshot implements Storage.
func (m *MemoryStorage) SaveSnapshot(s Snapshot) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if s.Index <= m.snap.Index {
		return fmt.Errorf("raft: snapshot %d is older than existing %d", s.Index, m.snap.Index)
	}
	if s.Index > m.lastLocked() {
		return fmt.Errorf("raft: snapshot %d is beyond the last index %d", s.Index, m.lastLocked())
	}
	off := m.ents[0].Index
	if s.Index > off {
		term := m.ents[s.Index-off].Term
		if s.Term != 0 && s.Term != term {
			return fmt.Errorf("raft: snapshot term %d does not match log term %d at %d", s.Term, term, s.Index)
		}
		s.Term = term
		rest := m.ents[s.Index-off+1:]
		m.ents = append([]Entry{{Index: s.Index, Term: term}}, rest...)
	}
	m.snap = s
	return nil
}

// ApplySnapshot implements Storage.
func (m *MemoryStorage) ApplySnapshot(s Snapshot) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if s.Index <= m.snap.Index {
		return fmt.Errorf("raft: snapshot %d is older than existing %d", s.Index, m.snap.Index)
	}
	m.snap = s
	m.ents = []Entry{{Index: s.Index, Term: s.Term}}
	return nil
}
