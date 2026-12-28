package raft

// progressState is how the leader talks to one follower.
type progressState byte

const (
	// stateProbe: the follower's position is unknown; send one append per
	// heartbeat round until it answers.
	stateProbe progressState = iota
	// stateReplicate: the follower is in sync; stream entries optimistically.
	stateReplicate
	// stateSnapshot: the follower needs a snapshot; nothing else is sent.
	stateSnapshot
)

func (s progressState) String() string {
	switch s {
	case stateProbe:
		return "probe"
	case stateReplicate:
		return "replicate"
	case stateSnapshot:
		return "snapshot"
	}
	return "unknown"
}

// progress is the leader's view of one follower's log.
type progress struct {
	match uint64 // highest index known to be replicated
	next  uint64 // next index to send
	state progressState

	// pendingSnapshot is the index of the snapshot in flight (stateSnapshot).
	pendingSnapshot uint64
	// snapAge counts heartbeat rounds since the snapshot was sent.
	snapAge int
	// probeSent is set once a probe append is outstanding.
	probeSent bool
	// recentActive is set when the follower answered since the last quorum check.
	recentActive bool
}

func (p *progress) reset(state progressState) {
	p.state = state
	p.probeSent = false
	p.pendingSnapshot = 0
	p.snapAge = 0
}

func (p *progress) becomeProbe() {
	if p.state == stateSnapshot {
		pending := p.pendingSnapshot
		p.reset(stateProbe)
		p.next = max(p.match+1, pending+1)
		return
	}
	p.reset(stateProbe)
	p.next = p.match + 1
}

func (p *progress) becomeReplicate() {
	p.reset(stateReplicate)
	p.next = p.match + 1
}

func (p *progress) becomeSnapshot(index uint64) {
	p.reset(stateSnapshot)
	p.pendingSnapshot = index
}

// maybeUpdate records that the follower holds everything up to n.
func (p *progress) maybeUpdate(n uint64) bool {
	updated := false
	if p.match < n {
		p.match = n
		updated = true
		p.probeSent = false
	}
	if p.next < n+1 {
		p.next = n + 1
	}
	return updated
}

func (p *progress) optimisticUpdate(n uint64) { p.next = n + 1 }

// maybeDecrTo handles a rejected append. rejected is the prevIndex that did not
// match; hint is the follower's last index. It reports whether the rejection
// was current (as opposed to a stale reply).
func (p *progress) maybeDecrTo(rejected, hint uint64) bool {
	if p.state == stateReplicate {
		if rejected <= p.match {
			return false // stale
		}
		p.next = p.match + 1
		return true
	}
	if p.next-1 != rejected {
		return false // stale
	}
	p.next = max(min(rejected, hint+1), 1)
	p.probeSent = false
	return true
}

func (p *progress) isPaused() bool {
	switch p.state {
	case stateProbe:
		return p.probeSent
	case stateSnapshot:
		return true
	}
	return false
}
