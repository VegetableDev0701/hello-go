package lsm

import (
	"os"
	"path/filepath"

	"github.com/VegetableDev0701/hello-go/internal/manifest"
	"github.com/VegetableDev0701/hello-go/internal/memtable"
	"github.com/VegetableDev0701/hello-go/internal/sstable"
)

// background runs flushes and compactions until the database closes. A
// background error is sticky: it is reported to writers and ends all work.
func (db *DB) background() {
	defer db.wg.Done()
	db.mu.Lock()
	defer db.mu.Unlock()
	for {
		for !db.closed && db.bgErr == nil && db.imm == nil && !db.compactionWantedLocked() {
			db.cond.Wait()
		}
		if db.closed || db.bgErr != nil {
			return
		}
		if db.imm != nil {
			imm, logNum := db.imm, db.immLog
			db.mu.Unlock()
			err := db.flushMem(imm, logNum)
			db.mu.Lock()
			if err != nil {
				db.bgErr = err
				db.cond.Broadcast()
				return
			}
			continue
		}
		c := db.pickCompactionLocked()
		if c == nil {
			continue
		}
		db.compacting = true
		db.mu.Unlock()
		err := db.runCompaction(c)
		db.mu.Lock()
		db.compacting = false
		db.cond.Broadcast()
		if err != nil {
			db.bgErr = err
			return
		}
	}
}

func (db *DB) compactionWantedLocked() bool {
	if db.opts.DisableAutoCompaction || db.compacting {
		return false
	}
	c := db.pickCompactionLocked()
	if c == nil {
		return false
	}
	db.unrefLocked(c.v)
	return true
}

// flushMem writes a memtable to a new level-0 table and records it.
func (db *DB) flushMem(imm *memtable.SkipList, logNum uint64) error {
	num := db.man.AllocFileNum()
	path := filepath.Join(db.dir, "tables", tableFileName(num))
	w, err := sstable.NewWriter(path, sstable.WriterOptions{
		BlockSize:    db.opts.BlockSize,
		ExpectedKeys: imm.Len(),
		Compression:  db.opts.compression(),
	})
	if err != nil {
		return err
	}
	it := imm.NewIterator(nil)
	for it.Next() {
		if err := w.Add(it.Entry()); err != nil {
			w.Abort()
			return err
		}
	}
	if err := w.Finish(); err != nil {
		os.Remove(path)
		return err
	}
	r, err := sstable.OpenWith(path, db.readerOptions(num))
	if err != nil {
		os.Remove(path)
		return err
	}
	meta := manifest.TableMeta{
		Num:      num,
		Level:    0,
		Size:     r.Size(),
		Entries:  r.EntryCount(),
		Smallest: append([]byte(nil), r.Smallest()...),
		Largest:  append([]byte(nil), r.Largest()...),
	}
	next := db.man.State().NextFile
	edit := &manifest.Edit{Add: []manifest.TableMeta{meta}, NextFile: &next, LogNum: &logNum}
	if err := db.man.Apply(edit); err != nil {
		r.Close()
		os.Remove(path)
		return err
	}

	db.mu.Lock()
	err = db.installLocked(db.man.State(), map[uint64]*table{num: {meta: meta, r: r, path: path, onDelete: db.deleteHook(num)}})
	if err == nil {
		db.imm = nil
		db.stats.Flushes++
	}
	db.cond.Broadcast()
	db.mu.Unlock()
	if err != nil {
		return err
	}
	return db.log.RemoveBefore(logNum)
}
