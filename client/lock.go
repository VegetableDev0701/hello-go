package client

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"sync"
	"time"
)

// ErrLockLost means the lock's lease could not be renewed in time, so another
// holder may now own it.
var ErrLockLost = errors.New("client: lock lease lost")

// Mutex is a distributed mutual-exclusion lock held as a key with a TTL. While
// locked, a background loop renews the lease; if it cannot, Lost is closed and
// the holder must stop its protected work.
type Mutex struct {
	c     *Client
	key   []byte
	owner []byte
	ttl   time.Duration

	mu     sync.Mutex
	held   bool
	rev    uint64 // fencing token: the revision at which the lock was acquired
	modRev uint64
	stop   chan struct{}
	done   chan struct{}
	lost   chan struct{}
}

// NewMutex returns a lock named name. ttl is how long the lock survives if its
// holder disappears; it is renewed every ttl/3 while held.
func (c *Client) NewMutex(name string, ttl time.Duration) *Mutex {
	if ttl < 300*time.Millisecond {
		ttl = 300 * time.Millisecond
	}
	var id [8]byte
	_, _ = rand.Read(id[:])
	return &Mutex{c: c, key: []byte("_lock/" + name), owner: []byte(hex.EncodeToString(id[:])), ttl: ttl}
}

// Lock blocks until the lock is acquired or ctx ends.
func (m *Mutex) Lock(ctx context.Context) error {
	m.mu.Lock()
	if m.held {
		m.mu.Unlock()
		return errors.New("client: mutex already held by this handle")
	}
	m.mu.Unlock()

	// Watch first so a release between a failed attempt and the wait is not missed.
	wctx, cancel := context.WithCancel(ctx)
	defer cancel()
	changes := m.c.Watch(wctx, WatchOptions{Key: m.key})
	for {
		res, err := m.c.Put(ctx, m.key, m.owner, WithTTL(m.ttl), IfAbsent())
		if err == nil {
			m.start(res.Revision)
			return nil
		}
		if !errors.Is(err, ErrPreconditionFailed) {
			return err
		}
		select {
		case <-changes:
		case <-time.After(250 * time.Millisecond): // also covers a lock that expires silently
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// TryLock makes a single attempt and reports whether the lock was taken.
func (m *Mutex) TryLock(ctx context.Context) (bool, error) {
	res, err := m.c.Put(ctx, m.key, m.owner, WithTTL(m.ttl), IfAbsent())
	if errors.Is(err, ErrPreconditionFailed) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	m.start(res.Revision)
	return true, nil
}

func (m *Mutex) start(rev uint64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.held, m.rev, m.modRev = true, rev, rev
	m.stop, m.done, m.lost = make(chan struct{}), make(chan struct{}), make(chan struct{})
	go m.keepAlive(m.stop, m.done, m.lost)
}

func (m *Mutex) keepAlive(stop, done, lost chan struct{}) {
	defer close(done)
	t := time.NewTicker(m.ttl / 3)
	defer t.Stop()
	lastOK := time.Now()
	for {
		select {
		case <-stop:
			return
		case <-t.C:
		}
		m.mu.Lock()
		rev := m.modRev
		m.mu.Unlock()
		ctx, cancel := context.WithTimeout(context.Background(), m.ttl/3)
		res, err := m.c.Put(ctx, m.key, m.owner, WithTTL(m.ttl), IfModRevision(rev))
		cancel()
		switch {
		case err == nil:
			m.mu.Lock()
			m.modRev = res.Revision
			m.mu.Unlock()
			lastOK = time.Now()
		case errors.Is(err, ErrPreconditionFailed):
			close(lost) // someone else holds it now
			return
		case time.Since(lastOK) > m.ttl:
			close(lost) // could not renew for a whole lease: assume it expired
			return
		}
	}
}

// Unlock releases the lock. It is a no-op error if the lease was already lost.
func (m *Mutex) Unlock(ctx context.Context) error {
	m.mu.Lock()
	if !m.held {
		m.mu.Unlock()
		return errors.New("client: mutex is not held")
	}
	m.held = false
	stop, done, lost := m.stop, m.done, m.lost
	m.mu.Unlock()
	close(stop)
	<-done
	select {
	case <-lost:
		return ErrLockLost
	default:
	}
	// Delete only if we still own it: an expired-and-retaken lock is not ours.
	_, err := m.c.Txn().If(ValueEquals(m.key, m.owner)).Then(OpDelete(m.key)).Commit(ctx)
	return err
}

// Lost is closed if the lease could not be renewed. It is nil before Lock.
func (m *Mutex) Lost() <-chan struct{} {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.lost
}

// Revision returns a fencing token: it increases with every acquisition, so a
// resource can reject writes carrying an older token.
func (m *Mutex) Revision() uint64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.rev
}

func (m *Mutex) String() string { return fmt.Sprintf("mutex(%s)", m.key) }
