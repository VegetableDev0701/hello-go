package store

import (
	"context"
	"errors"
	"sync"
)

// EventType says what happened to a key.
type EventType byte

// Event types.
const (
	EventPut EventType = iota + 1
	EventDelete
	EventExpire // the key was removed because its TTL ran out
)

func (t EventType) String() string {
	switch t {
	case EventPut:
		return "put"
	case EventDelete:
		return "delete"
	case EventExpire:
		return "expire"
	}
	return "unknown"
}

// Event is one change to one key, tagged with the revision (Raft index) of the
// command that made it.
type Event struct {
	Rev       uint64
	Type      EventType
	Key       []byte
	Value     []byte // for puts
	ModRev    uint64
	CreateRev uint64
}

// ErrCompacted means the requested history is no longer retained; the caller
// should re-read the current state and watch from the latest revision.
var ErrCompacted = errors.New("store: requested revision has been compacted")

// eventLog is a bounded in-memory history of recent changes.
type eventLog struct {
	mu     sync.Mutex
	cap    int
	events []Event
	floor  uint64 // history at or below this revision is missing
	last   uint64 // highest revision appended or reset to
	notify chan struct{}
}

func newEventLog(capacity int, floor uint64) *eventLog {
	return &eventLog{cap: capacity, floor: floor, last: floor, notify: make(chan struct{})}
}

// reset forgets everything: used after a snapshot restore.
func (l *eventLog) reset(rev uint64) {
	l.mu.Lock()
	l.events, l.floor, l.last = nil, rev, rev
	close(l.notify)
	l.notify = make(chan struct{})
	l.mu.Unlock()
}

// advance records that the state moved to rev without matching events.
func (l *eventLog) advance(rev uint64) {
	l.mu.Lock()
	if rev > l.last {
		l.last = rev
	}
	l.mu.Unlock()
}

func (l *eventLog) append(evs []Event) {
	if len(evs) == 0 {
		return
	}
	l.mu.Lock()
	l.events = append(l.events, evs...)
	if rev := evs[len(evs)-1].Rev; rev > l.last {
		l.last = rev
	}
	// Trim whole revisions so a transaction is never delivered in part.
	for len(l.events) > l.cap {
		rev := l.events[0].Rev
		n := 0
		for n < len(l.events) && l.events[n].Rev == rev {
			n++
		}
		l.events = append([]Event(nil), l.events[n:]...)
		l.floor = rev
	}
	close(l.notify)
	l.notify = make(chan struct{})
	l.mu.Unlock()
}

// Watcher streams events for a key range.
type Watcher struct {
	log   *eventLog
	rng   KeyRange
	after uint64 // deliver events with Rev > after
}

// Watch returns a watcher over rng. fromRev 0 starts after the current
// revision; otherwise events with Rev >= fromRev are delivered, or
// ErrCompacted is returned when that history is gone.
func (s *Store) Watch(rng KeyRange, fromRev uint64) (*Watcher, error) {
	l := s.events
	l.mu.Lock()
	defer l.mu.Unlock()
	w := &Watcher{log: l, rng: rng}
	if fromRev == 0 {
		w.after = l.last
		return w, nil
	}
	if fromRev <= l.floor {
		return nil, ErrCompacted
	}
	w.after = fromRev - 1
	return w, nil
}

// Next blocks until at least one matching event is available, and returns up
// to max of them (whole revisions are never split, so it may return more).
func (w *Watcher) Next(ctx context.Context, max int) ([]Event, error) {
	for {
		l := w.log
		l.mu.Lock()
		if w.after < l.floor {
			l.mu.Unlock()
			return nil, ErrCompacted
		}
		var out []Event
		for _, ev := range l.events {
			if ev.Rev <= w.after {
				continue
			}
			if max > 0 && len(out) >= max && ev.Rev != out[len(out)-1].Rev {
				break
			}
			if w.rng.Contains(ev.Key) {
				out = append(out, ev)
			}
		}
		if len(out) > 0 {
			w.after = out[len(out)-1].Rev
			l.mu.Unlock()
			return out, nil
		}
		w.after = max64(w.after, l.last)
		wait := l.notify
		l.mu.Unlock()
		select {
		case <-wait:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

func max64(a, b uint64) uint64 {
	if a > b {
		return a
	}
	return b
}
