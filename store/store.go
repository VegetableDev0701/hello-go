package store

import (
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/VegetableDev0701/hello-go/lsm"
)

// Options configure a Store.
type Options struct {
	// LSM tunes the underlying database.
	LSM lsm.Options
	// SessionTTL is how long an idle client session is remembered. Default 24h.
	SessionTTL time.Duration
	// SweepBatch bounds the keys and sessions removed by one sweep. Default 512.
	SweepBatch int
	// EventHistory is how many recent change events are kept for watchers.
	// Default 8192.
	EventHistory int
}

func (o *Options) fill() {
	if o.SessionTTL <= 0 {
		o.SessionTTL = 24 * time.Hour
	}
	if o.SweepBatch <= 0 {
		o.SweepBatch = 512
	}
	if o.EventHistory <= 0 {
		o.EventHistory = 8192
	}
}

// Store is the replicated state machine. Apply, Snapshot and Restore are
// called by one goroutine; the read methods may be called concurrently.
type Store struct {
	dir  string
	opts Options

	mu      sync.RWMutex // guards db (swapped by Restore), applied and clock
	db      *lsm.DB
	applied uint64
	clock   int64

	events *eventLog
}

const restoringMarker = "RESTORING"

// Open opens or creates the store in dir.
func Open(dir string, opts Options) (*Store, error) {
	opts.fill()
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	// A crash in the middle of Restore leaves a half-built database. Drop it:
	// applied becomes 0 and the replica re-installs its snapshot.
	marker := filepath.Join(dir, restoringMarker)
	if _, err := os.Stat(marker); err == nil {
		if err := os.RemoveAll(filepath.Join(dir, "data")); err != nil {
			return nil, err
		}
		if err := os.Remove(marker); err != nil {
			return nil, err
		}
	}
	db, err := lsm.Open(filepath.Join(dir, "data"), opts.LSM)
	if err != nil {
		return nil, err
	}
	s := &Store{dir: dir, opts: opts, db: db}
	if s.applied, err = readUint64(db, metaApplied); err != nil {
		db.Close()
		return nil, err
	}
	clock, err := readUint64(db, metaClock)
	if err != nil {
		db.Close()
		return nil, err
	}
	s.clock = int64(clock)
	s.events = newEventLog(opts.EventHistory, s.applied)
	return s, nil
}

func readUint64(db *lsm.DB, key []byte) (uint64, error) {
	v, err := db.Get(key)
	if errors.Is(err, lsm.ErrNotFound) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	if len(v) != 8 {
		return 0, fmt.Errorf("store: metadata %q has %d bytes", key, len(v))
	}
	return binary.BigEndian.Uint64(v), nil
}

func putUint64(b *lsm.Batch, key []byte, v uint64) {
	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], v)
	b.Put(key, buf[:])
}

// Close closes the database.
func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.db.Close()
}

// Applied returns the highest log index whose effects are in the database.
func (s *Store) Applied() uint64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.applied
}

// Clock returns the state machine's logical time in unix nanoseconds: the
// largest timestamp carried by any command applied so far.
func (s *Store) Clock() int64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.clock
}

// ---- reads ----

// KV is a key with its stored metadata.
type KV struct {
	Key       []byte
	Value     []byte
	ModRev    uint64
	CreateRev uint64
	// ExpiresAt is the logical-clock deadline in unix nanos, 0 if none.
	ExpiresAt int64
}

// Get returns the live value of key. Keys whose TTL has passed on the logical
// clock are reported absent even before a sweep removes them.
func (s *Store) Get(key []byte) (KV, bool, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	raw, err := s.db.Get(dataKey(key))
	if errors.Is(err, lsm.ErrNotFound) {
		return KV{}, false, nil
	}
	if err != nil {
		return KV{}, false, err
	}
	rec, err := decodeRecord(raw)
	if err != nil {
		return KV{}, false, err
	}
	if rec.expired(s.clock) {
		return KV{}, false, nil
	}
	return KV{Key: dup(key), Value: rec.Value, ModRev: rec.ModRev, CreateRev: rec.CreateRev, ExpiresAt: rec.Expiry}, true, nil
}

// RangeResult is the answer to a Range call.
type RangeResult struct {
	KVs []KV
	// More is true when the limit cut the result short.
	More bool
	// Revision is the applied index the read observed.
	Revision uint64
	// Count is the number of matching keys seen (up to the limit plus one).
	Count int
}

// Range returns the live keys in rng in order. limit <= 0 means no limit.
func (s *Store) Range(rng KeyRange, limit int, keysOnly bool) (RangeResult, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	res := RangeResult{Revision: s.applied}
	if rng.IsEmpty() {
		return res, nil
	}
	lo := dataKey(rng.Start)
	hi := prefixEnd(spaceData)
	if len(rng.End) > 0 {
		hi = dataKey(rng.End)
	}
	it, err := s.db.NewIterator(lo, hi)
	if err != nil {
		return res, err
	}
	defer it.Close()
	for it.Next() {
		e := it.Entry()
		rec, err := decodeRecord(e.Value)
		if err != nil {
			return res, err
		}
		if rec.expired(s.clock) {
			continue
		}
		if limit > 0 && len(res.KVs) >= limit {
			res.More = true
			break
		}
		kv := KV{Key: dup(userKey(e.Key)), ModRev: rec.ModRev, CreateRev: rec.CreateRev, ExpiresAt: rec.Expiry}
		if !keysOnly {
			kv.Value = rec.Value
		}
		res.KVs = append(res.KVs, kv)
	}
	res.Count = len(res.KVs)
	return res, it.Err()
}

// Compact flushes the memtable and merges every table down the LSM tree,
// dropping deleted and overwritten data. It affects only this node's storage.
func (s *Store) Compact() error {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.db.CompactAll()
}

// Stats summarises the store.
type Stats struct {
	Applied uint64
	Clock   int64
	LSM     lsm.Stats
}

// Stats returns a snapshot of counters.
func (s *Store) Stats() Stats {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return Stats{Applied: s.applied, Clock: s.clock, LSM: s.db.Stats()}
}
