// Package lsm is a log-structured merge-tree storage engine: writes go to a
// write-ahead log and a memtable, full memtables are flushed to level-0
// sstables, and background compaction merges tables down a leveled tree.
package lsm

import (
	"errors"
	"math"

	"github.com/VegetableDev0701/hello-go/internal/sstable"
)

// Errors returned by the engine.
var (
	ErrClosed        = errors.New("lsm: database is closed")
	ErrNotFound      = errors.New("lsm: key not found")
	ErrEmptyKey      = errors.New("lsm: empty key")
	ErrKeyTooLarge   = errors.New("lsm: key too large")
	ErrValueTooLarge = errors.New("lsm: value too large")
	ErrLocked        = errors.New("lsm: database directory is locked by another process")
)

// Size limits.
const (
	MaxKeySize   = 4 << 10
	MaxValueSize = 8 << 20
)

// Options configure a database. Zero values select defaults.
type Options struct {
	// MemtableSize is the memtable size that triggers a flush. Default 4 MiB.
	MemtableSize int
	// L0CompactionTrigger is the level-0 table count that starts compaction. Default 4.
	L0CompactionTrigger int
	// L0StallTrigger is the level-0 table count at which writers wait. Default 12.
	L0StallTrigger int
	// BaseLevelBytes is the target size of level 1. Default 10 MiB.
	BaseLevelBytes int64
	// LevelMultiplier is the size ratio between adjacent levels. Default 10.
	LevelMultiplier int
	// TargetFileSize is the size at which compaction output is split. Default 2 MiB.
	TargetFileSize int64
	// BlockSize is the sstable data block size. Default 4 KiB.
	BlockSize int
	// SyncWrites fsyncs the log on every write.
	SyncWrites bool
	// WALSegmentSize is the log segment size. Default 8 MiB.
	WALSegmentSize int64
	// DisableAutoCompaction stops background compaction (flushes still run).
	DisableAutoCompaction bool
	// BlockCacheBytes sizes the cache of decoded sstable blocks. Default 32 MiB;
	// a negative value disables the cache.
	BlockCacheBytes int64
	// DisableCompression stores sstable data blocks uncompressed. By default
	// blocks are LZ compressed when that saves space.
	DisableCompression bool
}

func (o *Options) compression() sstable.Compression {
	if o.DisableCompression {
		return sstable.CompressNone
	}
	return sstable.CompressLZ
}

func (o *Options) fill() {
	if o.MemtableSize <= 0 {
		o.MemtableSize = 4 << 20
	}
	if o.L0CompactionTrigger <= 0 {
		o.L0CompactionTrigger = 4
	}
	if o.L0StallTrigger <= 0 {
		o.L0StallTrigger = 12
	}
	if o.L0StallTrigger < o.L0CompactionTrigger {
		o.L0StallTrigger = o.L0CompactionTrigger * 3
	}
	if o.BaseLevelBytes <= 0 {
		o.BaseLevelBytes = 10 << 20
	}
	if o.LevelMultiplier <= 1 {
		o.LevelMultiplier = 10
	}
	if o.TargetFileSize <= 0 {
		o.TargetFileSize = 2 << 20
	}
	if o.BlockSize <= 0 {
		o.BlockSize = 4 << 10
	}
	if o.WALSegmentSize <= 0 {
		o.WALSegmentSize = 8 << 20
	}
	if o.BlockCacheBytes == 0 {
		o.BlockCacheBytes = 32 << 20
	}
}

// maxBytesForLevel returns the size budget of a level >= 1.
func (o *Options) maxBytesForLevel(level int) int64 {
	return int64(float64(o.BaseLevelBytes) * math.Pow(float64(o.LevelMultiplier), float64(level-1)))
}
