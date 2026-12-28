package raft

import (
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"sync"

	"github.com/VegetableDev0701/hello-go/internal/codec"
	"github.com/VegetableDev0701/hello-go/internal/wal"
)

// Journal record kinds.
const (
	recHardState  = 1 // term, vote
	recAppend     = 2 // entries (conflicting suffix is dropped first)
	recCompact    = 3 // log compacted up to a locally produced snapshot
	recReset      = 4 // log replaced by a snapshot received from the leader
	recCheckpoint = 5 // the whole live state in one record
)

// maxCheckpointBytes keeps a checkpoint inside one WAL record.
const maxCheckpointBytes = 32 << 20

// FileStorage is a durable Storage. Changes are appended to a journal on top
// of the write-ahead log and fsynced before the call returns; the in-memory
// state is rebuilt by replaying the journal. Snapshot data lives in its own
// file so large state-machine images never pass through the journal.
type FileStorage struct {
	mu       sync.Mutex
	dir      string
	mem      *MemoryStorage
	journal  *wal.Log
	written  int64 // journal bytes, counting the last checkpoint record
	base     int64 // size of the last checkpoint record
	limit    int64
	snapFile string
}

// FileStorageOptions tune a FileStorage.
type FileStorageOptions struct {
	// CheckpointBytes is the journal size that triggers a checkpoint. Default 8 MiB.
	CheckpointBytes int64
}

// OpenFileStorage opens or creates a storage directory.
func OpenFileStorage(dir string, opts FileStorageOptions) (*FileStorage, error) {
	if opts.CheckpointBytes <= 0 {
		opts.CheckpointBytes = 8 << 20
	}
	j, err := wal.Open(filepath.Join(dir, "journal"), wal.Options{SegmentSize: 4 << 20, SyncEveryWrite: true})
	if err != nil {
		return nil, err
	}
	fs := &FileStorage{
		dir:      dir,
		mem:      NewMemoryStorage(),
		journal:  j,
		limit:    opts.CheckpointBytes,
		snapFile: filepath.Join(dir, "snapshot"),
	}
	if err := fs.replay(); err != nil {
		j.Close()
		return nil, fmt.Errorf("raft: replaying journal: %w", err)
	}
	if err := fs.reconcileSnapshotFile(); err != nil {
		j.Close()
		return nil, err
	}
	return fs, nil
}

func (fs *FileStorage) replay() error {
	return fs.journal.Replay(0, func(p []byte) error {
		fs.written += int64(len(p))
		r := codec.NewReader(p)
		switch kind := r.Byte(); kind {
		case recHardState:
			h := HardState{Term: r.Uvarint(), Vote: r.Uvarint()}
			if r.Err() != nil {
				return r.Err()
			}
			return fs.mem.SetHardState(h)
		case recAppend:
			es, err := DecodeEntries(p[1:])
			if err != nil {
				return err
			}
			return fs.mem.Append(es)
		case recCompact, recReset:
			s, err := readMeta(r)
			if err != nil {
				return err
			}
			if kind == recCompact {
				return fs.mem.compactTo(s)
			}
			return fs.mem.ApplySnapshot(s)
		case recCheckpoint:
			return fs.loadCheckpoint(r)
		default:
			return fmt.Errorf("unknown journal record kind %d", kind)
		}
	})
}

func appendMeta(dst []byte, s Snapshot) []byte {
	dst = codec.AppendUvarint(dst, s.Index)
	dst = codec.AppendUvarint(dst, s.Term)
	dst = codec.AppendUvarint(dst, uint64(len(s.Peers)))
	for _, p := range s.Peers {
		dst = codec.AppendUvarint(dst, p)
	}
	return dst
}

func readMeta(r *codec.Reader) (Snapshot, error) {
	s := Snapshot{Index: r.Uvarint(), Term: r.Uvarint()}
	n := r.Uvarint()
	if r.Err() != nil || n > uint64(r.Len()) {
		return Snapshot{}, errors.New("bad snapshot metadata")
	}
	for i := uint64(0); i < n; i++ {
		s.Peers = append(s.Peers, r.Uvarint())
	}
	return s, r.Err()
}

// compactTo drops entries up to s.Index while keeping the snapshot data that
// is already held, for journal replay where the data lives in the snapshot file.
func (m *MemoryStorage) compactTo(s Snapshot) error {
	m.mu.Lock()
	m.snap.Data = nil
	m.mu.Unlock()
	return m.SaveSnapshot(s)
}

func (fs *FileStorage) loadCheckpoint(r *codec.Reader) error {
	h := HardState{Term: r.Uvarint(), Vote: r.Uvarint()}
	meta, err := readMeta(r)
	if err != nil {
		return err
	}
	es, err := DecodeEntries(r.Rest())
	if err != nil {
		return err
	}
	fs.mem = NewMemoryStorage()
	_ = fs.mem.SetHardState(h)
	if meta.Index > 0 {
		if err := fs.mem.ApplySnapshot(meta); err != nil {
			return err
		}
	}
	return fs.mem.Append(es)
}

// reconcileSnapshotFile loads the snapshot data and repairs a crash that left
// the snapshot file newer than the journal.
func (fs *FileStorage) reconcileSnapshotFile() error {
	s, ok, err := readSnapshotFile(fs.snapFile)
	if err != nil {
		return err
	}
	if !ok {
		return nil
	}
	cur := fs.mem.Snapshot()
	switch {
	case s.Index == cur.Index:
		fs.mem.setSnapshotData(s.Data)
	case s.Index > cur.Index:
		// The snapshot file was written but the journal record was not.
		if s.Index <= fs.mem.LastIndex() {
			if err := fs.mem.SaveSnapshot(s); err != nil {
				return err
			}
		} else if err := fs.mem.ApplySnapshot(s); err != nil {
			return err
		}
	}
	return nil
}

func (m *MemoryStorage) setSnapshotData(data []byte) {
	m.mu.Lock()
	m.snap.Data = data
	m.mu.Unlock()
}

// ---- snapshot file ----

func writeSnapshotFile(path string, s Snapshot) error {
	body := EncodeSnapshot(s)
	out := codec.AppendUint32(nil, crc32.ChecksumIEEE(body))
	out = append(out, body...)
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	if _, err := f.Write(out); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		return err
	}
	d, err := os.Open(filepath.Dir(path))
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

func readSnapshotFile(path string) (Snapshot, bool, error) {
	data, err := os.ReadFile(path)
	if os.IsNotExist(err) {
		return Snapshot{}, false, nil
	}
	if err != nil {
		return Snapshot{}, false, err
	}
	if len(data) < 4 {
		return Snapshot{}, false, errors.New("raft: snapshot file truncated")
	}
	want, _ := codec.Uint32(data)
	if crc32.ChecksumIEEE(data[4:]) != want {
		return Snapshot{}, false, errors.New("raft: snapshot file checksum mismatch")
	}
	s, err := DecodeSnapshot(data[4:])
	return s, err == nil, err
}

// ---- Storage ----

// InitialState implements Storage.
func (fs *FileStorage) InitialState() (HardState, error) { return fs.mem.InitialState() }

// FirstIndex implements Storage.
func (fs *FileStorage) FirstIndex() uint64 { return fs.mem.FirstIndex() }

// LastIndex implements Storage.
func (fs *FileStorage) LastIndex() uint64 { return fs.mem.LastIndex() }

// Term implements Storage.
func (fs *FileStorage) Term(i uint64) (uint64, error) { return fs.mem.Term(i) }

// Entries implements Storage.
func (fs *FileStorage) Entries(lo, hi uint64) ([]Entry, error) { return fs.mem.Entries(lo, hi) }

// Snapshot implements Storage.
func (fs *FileStorage) Snapshot() Snapshot { return fs.mem.Snapshot() }

func (fs *FileStorage) record(rec []byte) error {
	if err := fs.journal.Append(rec); err != nil {
		return err
	}
	fs.written += int64(len(rec))
	return nil
}

// SetHardState implements Storage.
func (fs *FileStorage) SetHardState(h HardState) error {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	rec := codec.AppendUvarint([]byte{recHardState}, h.Term)
	rec = codec.AppendUvarint(rec, h.Vote)
	if err := fs.record(rec); err != nil {
		return err
	}
	return fs.mem.SetHardState(h)
}

// Append implements Storage.
func (fs *FileStorage) Append(entries []Entry) error {
	if len(entries) == 0 {
		return nil
	}
	fs.mu.Lock()
	defer fs.mu.Unlock()
	// Validate against memory first so the journal never holds a record that
	// replay would reject.
	if entries[0].Index > fs.mem.LastIndex()+1 {
		return fmt.Errorf("raft: missing log entry [last: %d, append at: %d]", fs.mem.LastIndex(), entries[0].Index)
	}
	rec := append([]byte{recAppend}, EncodeEntries(entries)...)
	if err := fs.record(rec); err != nil {
		return err
	}
	if err := fs.mem.Append(entries); err != nil {
		return err
	}
	return fs.maybeCheckpointLocked()
}

// SaveSnapshot implements Storage.
func (fs *FileStorage) SaveSnapshot(s Snapshot) error {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	cur := fs.mem.Snapshot()
	if s.Index <= cur.Index {
		return fmt.Errorf("raft: snapshot %d is older than existing %d", s.Index, cur.Index)
	}
	term, err := fs.mem.Term(s.Index)
	if err != nil {
		return fmt.Errorf("raft: snapshot %d: %w", s.Index, err)
	}
	if s.Term != 0 && s.Term != term {
		return fmt.Errorf("raft: snapshot term %d does not match log term %d", s.Term, term)
	}
	s.Term = term
	if err := writeSnapshotFile(fs.snapFile, s); err != nil {
		return err
	}
	if err := fs.record(appendMeta([]byte{recCompact}, s)); err != nil {
		return err
	}
	if err := fs.mem.SaveSnapshot(s); err != nil {
		return err
	}
	return fs.maybeCheckpointLocked()
}

// ApplySnapshot implements Storage.
func (fs *FileStorage) ApplySnapshot(s Snapshot) error {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	if s.Index <= fs.mem.Snapshot().Index {
		return fmt.Errorf("raft: snapshot %d is older than existing %d", s.Index, fs.mem.Snapshot().Index)
	}
	if err := writeSnapshotFile(fs.snapFile, s); err != nil {
		return err
	}
	if err := fs.record(appendMeta([]byte{recReset}, s)); err != nil {
		return err
	}
	if err := fs.mem.ApplySnapshot(s); err != nil {
		return err
	}
	return fs.maybeCheckpointLocked()
}

// ---- checkpoints ----

func (fs *FileStorage) maybeCheckpointLocked() error {
	// Measured past the last checkpoint so a big live log is not rewritten on
	// every append.
	if fs.written-fs.base < fs.limit {
		return nil
	}
	return fs.checkpointLocked()
}

// Checkpoint rewrites the journal as a single record holding the live state,
// so replay time stays bounded no matter how long the node has run.
func (fs *FileStorage) Checkpoint() error {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	return fs.checkpointLocked()
}

func (fs *FileStorage) checkpointLocked() error {
	hs, _ := fs.mem.InitialState()
	snap := fs.mem.Snapshot()
	var es []Entry
	if first, last := fs.mem.FirstIndex(), fs.mem.LastIndex(); last >= first {
		var err error
		if es, err = fs.mem.Entries(first, last+1); err != nil {
			return err
		}
	}
	rec := []byte{recCheckpoint}
	rec = codec.AppendUvarint(rec, hs.Term)
	rec = codec.AppendUvarint(rec, hs.Vote)
	rec = appendMeta(rec, snap)
	rec = append(rec, EncodeEntries(es)...)
	if len(rec) > maxCheckpointBytes {
		return nil // too large to rewrite atomically; keep the long journal
	}
	seg, err := fs.journal.Rotate()
	if err != nil {
		return err
	}
	if err := fs.journal.Append(rec); err != nil {
		return err
	}
	if err := fs.journal.RemoveBefore(seg); err != nil {
		return err
	}
	fs.written, fs.base = int64(len(rec)), int64(len(rec))
	return nil
}

// Close closes the journal.
func (fs *FileStorage) Close() error {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	return fs.journal.Close()
}
