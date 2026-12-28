package lsm

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"sort"

	"github.com/VegetableDev0701/hello-go/internal/kv"
	"github.com/VegetableDev0701/hello-go/internal/manifest"
	"github.com/VegetableDev0701/hello-go/internal/merge"
	"github.com/VegetableDev0701/hello-go/internal/sstable"
)

// compaction merges tables of one level with the overlapping tables of the next.
type compaction struct {
	level  int
	inputs [2][]*table // [0] from level, [1] from level+1
	v      *version    // pinned for the duration
}

func (c *compaction) keyRange() (lo, hi []byte) {
	for _, set := range c.inputs {
		for _, t := range set {
			if lo == nil || bytes.Compare(t.meta.Smallest, lo) < 0 {
				lo = t.meta.Smallest
			}
			if hi == nil || bytes.Compare(t.meta.Largest, hi) > 0 {
				hi = t.meta.Largest
			}
		}
	}
	return lo, hi
}

// pickCompactionLocked chooses the most over-full level, or returns nil when
// the tree is within its budgets. The returned compaction pins the version.
func (db *DB) pickCompactionLocked() *compaction {
	bestLevel, bestScore := -1, 1.0
	if n := db.cur.numFiles(0); n > 0 {
		if s := float64(n) / float64(db.opts.L0CompactionTrigger); s >= bestScore {
			bestLevel, bestScore = 0, s
		}
	}
	for l := 1; l < manifest.NumLevels-1; l++ {
		s := float64(db.cur.levelBytes(l)) / float64(db.opts.maxBytesForLevel(l))
		if s > bestScore {
			bestLevel, bestScore = l, s
		}
	}
	if bestLevel < 0 {
		return nil
	}
	return db.setupCompactionLocked(bestLevel, false)
}

func (db *DB) setupCompactionLocked(level int, all bool) *compaction {
	v := db.cur
	tables := v.levels[level]
	if len(tables) == 0 {
		return nil
	}
	c := &compaction{level: level, v: v}
	switch {
	case level == 0 || all:
		c.inputs[0] = append([]*table(nil), tables...)
	default:
		// Round robin through the key space so every table gets its turn.
		pick := tables[0]
		if ptr := db.compactPtr[level]; ptr != nil {
			i := sort.Search(len(tables), func(i int) bool {
				return bytes.Compare(tables[i].meta.Smallest, ptr) > 0
			})
			if i < len(tables) {
				pick = tables[i]
			}
		}
		c.inputs[0] = []*table{pick}
	}
	lo, hi := c.keyRange()
	c.inputs[1] = overlapping(v.levels[level+1], lo, hi)
	v.refs++
	return c
}

// runCompaction executes c without holding the DB mutex.
func (db *DB) runCompaction(c *compaction) error {
	defer db.unref(c.v)
	out := c.level + 1
	if len(c.inputs[0]) == 1 && len(c.inputs[1]) == 0 {
		return db.moveTable(c, out)
	}

	var its []kv.Iterator
	var expected int
	l0 := c.inputs[0]
	for i := len(l0) - 1; i >= 0; i-- { // newest first
		its = append(its, l0[i].r.NewScanIterator(nil))
		expected += int(l0[i].meta.Entries)
	}
	for _, t := range c.inputs[1] {
		its = append(its, t.r.NewScanIterator(nil))
		expected += int(t.meta.Entries)
	}
	lo, hi := c.keyRange()
	mi := merge.New(its, merge.Options{DropTombstones: !c.v.hasDataBelow(out, lo, hi)})
	defer mi.Close()

	var (
		created []*table
		w       *sstable.Writer
		wNum    uint64
		wPath   string
	)
	fail := func(err error) error {
		if w != nil {
			w.Abort()
		}
		for _, t := range created {
			t.r.Close()
			os.Remove(t.path)
		}
		return err
	}
	finish := func() error {
		if err := w.Finish(); err != nil {
			os.Remove(wPath)
			w = nil
			return err
		}
		w = nil
		r, err := sstable.OpenWith(wPath, db.readerOptions(wNum))
		if err != nil {
			os.Remove(wPath)
			return err
		}
		created = append(created, &table{
			meta: manifest.TableMeta{
				Num: wNum, Level: out, Size: r.Size(), Entries: r.EntryCount(),
				Smallest: append([]byte(nil), r.Smallest()...),
				Largest:  append([]byte(nil), r.Largest()...),
			},
			r: r, path: wPath, onDelete: db.deleteHook(wNum),
		})
		return nil
	}

	for mi.Next() {
		if w == nil {
			wNum = db.man.AllocFileNum()
			wPath = filepath.Join(db.dir, "tables", tableFileName(wNum))
			var err error
			w, err = sstable.NewWriter(wPath, sstable.WriterOptions{
				BlockSize: db.opts.BlockSize, ExpectedKeys: expected, Compression: db.opts.compression(),
			})
			if err != nil {
				return fail(err)
			}
		}
		if err := w.Add(mi.Entry()); err != nil {
			return fail(err)
		}
		if int64(w.EstimatedSize()) >= db.opts.TargetFileSize {
			if err := finish(); err != nil {
				return fail(err)
			}
		}
	}
	if err := mi.Err(); err != nil {
		return fail(err)
	}
	if w != nil {
		if err := finish(); err != nil {
			return fail(err)
		}
	}

	edit := &manifest.Edit{}
	for _, t := range c.inputs[0] {
		edit.Delete = append(edit.Delete, manifest.TableRef{Level: c.level, Num: t.meta.Num})
	}
	for _, t := range c.inputs[1] {
		edit.Delete = append(edit.Delete, manifest.TableRef{Level: out, Num: t.meta.Num})
	}
	fresh := map[uint64]*table{}
	for _, t := range created {
		edit.Add = append(edit.Add, t.meta)
		fresh[t.meta.Num] = t
	}
	next := db.man.State().NextFile
	edit.NextFile = &next
	if err := db.man.Apply(edit); err != nil {
		return fail(err)
	}
	return db.finishCompaction(c, fresh, false)
}

// moveTable re-levels a table that overlaps nothing below it.
func (db *DB) moveTable(c *compaction, out int) error {
	t := c.inputs[0][0]
	moved := t.meta
	moved.Level = out
	next := db.man.State().NextFile
	edit := &manifest.Edit{
		Delete:   []manifest.TableRef{{Level: c.level, Num: t.meta.Num}},
		Add:      []manifest.TableMeta{moved},
		NextFile: &next,
	}
	if err := db.man.Apply(edit); err != nil {
		return err
	}
	return db.finishCompaction(c, nil, true)
}

func (db *DB) finishCompaction(c *compaction, fresh map[uint64]*table, trivial bool) error {
	db.mu.Lock()
	err := db.installLocked(db.man.State(), fresh)
	if err == nil {
		db.stats.Compactions++
		if trivial {
			db.stats.TrivialMoves++
		}
		if c.level > 0 && len(c.inputs[0]) > 0 {
			db.compactPtr[c.level] = append([]byte(nil), c.inputs[0][len(c.inputs[0])-1].meta.Largest...)
		}
		db.manEdits++
	}
	compactManifest := db.manEdits%64 == 0
	db.cond.Broadcast()
	db.mu.Unlock()
	if err != nil {
		return err
	}
	if compactManifest {
		return db.man.Compact()
	}
	return nil
}

// CompactAll flushes the memtable and pushes every table down to the deepest
// level, dropping tombstones and shadowed values on the way.
func (db *DB) CompactAll() error {
	if err := db.Flush(); err != nil {
		return err
	}
	db.mu.Lock()
	for db.compacting && !db.closed {
		db.cond.Wait()
	}
	if db.closed {
		db.mu.Unlock()
		return ErrClosed
	}
	db.compacting = true
	db.mu.Unlock()

	var err error
	for level := 0; level < manifest.NumLevels-1 && err == nil; level++ {
		db.mu.Lock()
		c := db.setupCompactionLocked(level, true)
		db.mu.Unlock()
		if c == nil {
			continue
		}
		if e := db.runCompaction(c); e != nil {
			err = fmt.Errorf("lsm: compact level %d: %w", level, e)
		}
	}
	db.mu.Lock()
	db.compacting = false
	if err != nil && db.bgErr == nil {
		db.bgErr = err
	}
	db.cond.Broadcast()
	db.mu.Unlock()
	return err
}
