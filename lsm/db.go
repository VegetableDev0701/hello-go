package lsm

import (
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"

	"github.com/VegetableDev0701/hello-go/internal/cache"
	"github.com/VegetableDev0701/hello-go/internal/kv"
	"github.com/VegetableDev0701/hello-go/internal/manifest"
	"github.com/VegetableDev0701/hello-go/internal/memtable"
	"github.com/VegetableDev0701/hello-go/internal/sstable"
	"github.com/VegetableDev0701/hello-go/internal/wal"
)

// DB is an open database. All methods are safe for concurrent use.
type DB struct {
	dir  string
	opts Options
	lock *dirLock

	mu         sync.Mutex
	cond       *sync.Cond
	mem        *memtable.SkipList
	imm        *memtable.SkipList // being flushed, or nil
	immLog     uint64             // wal segment where the post-imm data starts
	cur        *version
	log        *wal.Log
	man        *manifest.Manifest
	closed     bool
	bgErr      error
	compacting bool
	memSeed    int64

	blocks     *cache.Cache[[]kv.Entry]
	compactPtr [manifest.NumLevels][]byte
	manEdits   int
	stats      Stats

	wg sync.WaitGroup
}

// Stats is a point-in-time summary of the engine.
type Stats struct {
	Flushes      int
	Compactions  int
	TrivialMoves int
	LevelFiles   [manifest.NumLevels]int
	LevelBytes   [manifest.NumLevels]int64
	MemBytes     int
	// Block cache counters (all zero when the cache is disabled).
	CacheHits, CacheMisses, CacheEvictions uint64
	CacheBytes                             int64
}

func tableFileName(num uint64) string { return fmt.Sprintf("%08d.sst", num) }

// Open opens or creates the database in dir.
func Open(dir string, opts Options) (*DB, error) {
	opts.fill()
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	lock, err := lockDir(dir)
	if err != nil {
		return nil, err
	}
	db, err := openLocked(dir, opts, lock)
	if err != nil {
		lock.release()
		return nil, err
	}
	return db, nil
}

func openLocked(dir string, opts Options, lock *dirLock) (*DB, error) {
	tablesDir := filepath.Join(dir, "tables")
	if err := os.MkdirAll(tablesDir, 0o755); err != nil {
		return nil, err
	}
	man, err := manifest.Open(filepath.Join(dir, "meta"))
	if err != nil {
		return nil, err
	}
	state := man.State()

	db := &DB{dir: dir, opts: opts, lock: lock, man: man, mem: memtable.NewSkipList(1), memSeed: 1}
	if opts.BlockCacheBytes > 0 {
		db.blocks = cache.New[[]kv.Entry](opts.BlockCacheBytes)
	}
	db.cond = sync.NewCond(&db.mu)

	// Open every table the manifest names and drop files it does not.
	known := map[uint64]bool{}
	ver := &version{refs: 1}
	for level := range state.Levels {
		for _, meta := range state.Levels[level] {
			path := filepath.Join(tablesDir, tableFileName(meta.Num))
			r, err := sstable.OpenWith(path, db.readerOptions(meta.Num))
			if err != nil {
				man.Close()
				closeVersionTables(ver)
				return nil, fmt.Errorf("lsm: open table %d: %w", meta.Num, err)
			}
			t := &table{meta: meta, r: r, path: path, refs: 1, onDelete: db.deleteHook(meta.Num)}
			ver.levels[level] = append(ver.levels[level], t)
			known[meta.Num] = true
		}
	}
	db.cur = ver
	if err := removeOrphans(tablesDir, known); err != nil {
		db.abortOpen()
		return nil, err
	}

	db.log, err = wal.Open(filepath.Join(dir, "wal"), wal.Options{
		SegmentSize:    opts.WALSegmentSize,
		SyncEveryWrite: opts.SyncWrites,
	})
	if err != nil {
		db.abortOpen()
		return nil, err
	}
	// Replay everything the manifest says has not been flushed yet.
	err = db.log.Replay(state.LogNum, func(p []byte) error {
		b, err := decodeBatch(p)
		if err != nil {
			return err
		}
		db.applyToMem(b)
		return nil
	})
	if err != nil {
		db.log.Close()
		db.abortOpen()
		return nil, fmt.Errorf("lsm: wal replay: %w", err)
	}

	db.wg.Add(1)
	go db.background()
	return db, nil
}

// readerOptions attaches a table to the shared block cache.
func (db *DB) readerOptions(num uint64) sstable.ReaderOptions {
	return sstable.ReaderOptions{Cache: db.blocks, FileID: num}
}

// deleteHook drops a table's cached blocks when its file is removed.
func (db *DB) deleteHook(num uint64) func() {
	if db.blocks == nil {
		return nil
	}
	return func() { db.blocks.RemoveFile(num) }
}

func closeVersionTables(v *version) {
	for l := range v.levels {
		for _, t := range v.levels[l] {
			t.r.Close()
		}
	}
}

func (db *DB) abortOpen() {
	closeVersionTables(db.cur)
	db.man.Close()
}

func removeOrphans(dir string, known map[uint64]bool) error {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	for _, e := range entries {
		name := e.Name()
		if !strings.HasSuffix(name, ".sst") {
			continue
		}
		num, err := strconv.ParseUint(strings.TrimSuffix(name, ".sst"), 10, 64)
		if err != nil || known[num] {
			continue
		}
		if err := os.Remove(filepath.Join(dir, name)); err != nil {
			return err
		}
	}
	return nil
}

func (db *DB) applyToMem(b *Batch) {
	for _, op := range b.ops {
		if op.kind == opPut {
			db.mem.Put(op.key, op.value)
		} else {
			db.mem.Delete(op.key)
		}
	}
}

// Put stores a key.
func (db *DB) Put(key, value []byte) error {
	var b Batch
	b.Put(key, value)
	return db.Write(&b)
}

// Delete removes a key. Deleting a missing key is not an error.
func (db *DB) Delete(key []byte) error {
	var b Batch
	b.Delete(key)
	return db.Write(&b)
}

// Write applies a batch atomically.
func (db *DB) Write(b *Batch) error {
	if b.Len() == 0 {
		return nil
	}
	if err := b.validate(); err != nil {
		return err
	}
	rec := b.encode()

	db.mu.Lock()
	defer db.mu.Unlock()
	if err := db.makeRoomLocked(); err != nil {
		return err
	}
	if err := db.log.Append(rec); err != nil {
		return err
	}
	db.applyToMem(b)
	return nil
}

// makeRoomLocked blocks while the memtable is full and cannot be rotated, and
// rotates it when it can.
func (db *DB) makeRoomLocked() error {
	for {
		switch {
		case db.closed:
			return ErrClosed
		case db.bgErr != nil:
			return db.bgErr
		case db.mem.ApproxSize() < db.opts.MemtableSize:
			return nil
		case db.imm != nil:
			db.cond.Wait() // previous flush still running
		case !db.opts.DisableAutoCompaction && db.cur.numFiles(0) >= db.opts.L0StallTrigger:
			db.cond.Wait() // compaction is behind
		default:
			if err := db.rotateMemLocked(); err != nil {
				return err
			}
		}
	}
}

func (db *DB) rotateMemLocked() error {
	seg, err := db.log.Rotate()
	if err != nil {
		return err
	}
	db.imm, db.immLog = db.mem, seg
	db.memSeed++
	db.mem = memtable.NewSkipList(db.memSeed)
	db.cond.Broadcast()
	return nil
}

// Get returns the value for key, or ErrNotFound.
func (db *DB) Get(key []byte) ([]byte, error) {
	if len(key) == 0 {
		return nil, ErrEmptyKey
	}
	db.mu.Lock()
	if db.closed {
		db.mu.Unlock()
		return nil, ErrClosed
	}
	mem, imm := db.mem, db.imm
	v := db.cur
	v.refs++
	db.mu.Unlock()
	defer db.unref(v)

	if val, found, deleted := mem.Get(key); found {
		if deleted {
			return nil, ErrNotFound
		}
		return val, nil
	}
	if imm != nil {
		if val, found, deleted := imm.Get(key); found {
			if deleted {
				return nil, ErrNotFound
			}
			return val, nil
		}
	}
	val, found, deleted, err := v.get(key)
	if err != nil {
		return nil, err
	}
	if !found || deleted {
		return nil, ErrNotFound
	}
	return append([]byte(nil), val...), nil
}

// Has reports whether key exists.
func (db *DB) Has(key []byte) (bool, error) {
	_, err := db.Get(key)
	switch err {
	case nil:
		return true, nil
	case ErrNotFound:
		return false, nil
	}
	return false, err
}

func (db *DB) unref(v *version) {
	db.mu.Lock()
	db.unrefLocked(v)
	db.mu.Unlock()
}

func (db *DB) unrefLocked(v *version) {
	v.refs--
	if v.refs == 0 {
		v.release()
	}
}

// installLocked replaces the current version with the one described by the
// manifest state. fresh holds tables created since the last install.
func (db *DB) installLocked(state manifest.State, fresh map[uint64]*table) error {
	existing := map[uint64]*table{}
	for l := range db.cur.levels {
		for _, t := range db.cur.levels[l] {
			existing[t.meta.Num] = t
		}
	}
	nv := &version{refs: 1}
	inNew := map[uint64]bool{}
	for l := range state.Levels {
		for _, meta := range state.Levels[l] {
			t := fresh[meta.Num]
			if t == nil {
				t = existing[meta.Num]
			}
			if t == nil {
				return fmt.Errorf("lsm: manifest names unknown table %d", meta.Num)
			}
			t.refs++
			nv.levels[l] = append(nv.levels[l], t)
			inNew[meta.Num] = true
		}
	}
	for num, t := range existing {
		if !inNew[num] {
			t.obsolete = true
		}
	}
	old := db.cur
	db.cur = nv
	db.unrefLocked(old)
	return nil
}

// Flush forces the memtable to disk and waits for it.
func (db *DB) Flush() error {
	db.mu.Lock()
	defer db.mu.Unlock()
	for {
		if db.closed {
			return ErrClosed
		}
		if db.bgErr != nil {
			return db.bgErr
		}
		if db.imm == nil {
			break
		}
		db.cond.Wait()
	}
	if db.mem.Len() == 0 {
		return nil
	}
	if err := db.rotateMemLocked(); err != nil {
		return err
	}
	for db.imm != nil && db.bgErr == nil && !db.closed {
		db.cond.Wait()
	}
	if db.bgErr != nil {
		return db.bgErr
	}
	return nil
}

// Stats returns a snapshot of engine counters and tree shape.
func (db *DB) Stats() Stats {
	db.mu.Lock()
	defer db.mu.Unlock()
	s := db.stats
	for l := 0; l < manifest.NumLevels; l++ {
		s.LevelFiles[l] = db.cur.numFiles(l)
		s.LevelBytes[l] = db.cur.levelBytes(l)
	}
	s.MemBytes = db.mem.ApproxSize()
	if db.blocks != nil {
		cs := db.blocks.Stats()
		s.CacheHits, s.CacheMisses, s.CacheEvictions, s.CacheBytes = cs.Hits, cs.Misses, cs.Evictions, cs.Used
	}
	return s
}

// Close stops background work and releases the directory. Iterators must be
// closed first.
func (db *DB) Close() error {
	db.mu.Lock()
	if db.closed {
		db.mu.Unlock()
		return nil
	}
	db.closed = true
	db.cond.Broadcast()
	db.mu.Unlock()
	db.wg.Wait()

	db.mu.Lock()
	db.unrefLocked(db.cur)
	db.mu.Unlock()

	var first error
	for _, c := range []func() error{db.log.Close, db.man.Close, db.lock.release} {
		if err := c(); err != nil && first == nil {
			first = err
		}
	}
	return first
}
