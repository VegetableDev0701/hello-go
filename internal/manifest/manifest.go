package manifest

import (
	"fmt"
	"os"
	"path/filepath"
	"sync"

	"github.com/VegetableDev0701/hello-go/internal/wal"
)

// Manifest persists table-set edits.
type Manifest struct {
	mu    sync.Mutex
	root  string // parent directory
	log   *wal.Log
	state State
}

const (
	dirName = "MANIFEST"
	newName = "MANIFEST.new"
	oldName = "MANIFEST.old"
)

// Open loads the manifest under root, creating an empty one if needed. It
// finishes any snapshot swap that a crash interrupted.
func Open(root string) (*Manifest, error) {
	if err := os.MkdirAll(root, 0o755); err != nil {
		return nil, err
	}
	if err := recoverSwap(root); err != nil {
		return nil, err
	}
	log, err := wal.Open(filepath.Join(root, dirName), wal.Options{SegmentSize: 4 << 20, SyncEveryWrite: true})
	if err != nil {
		return nil, err
	}
	m := &Manifest{root: root, log: log, state: State{NextFile: 1}}
	err = log.Replay(0, func(p []byte) error {
		e, err := DecodeEdit(p)
		if err != nil {
			return err
		}
		return m.state.apply(e)
	})
	if err != nil {
		log.Close()
		return nil, fmt.Errorf("manifest: replay: %w", err)
	}
	return m, nil
}

// recoverSwap repairs the directory layout left by a crash during Compact.
func recoverSwap(root string) error {
	cur := filepath.Join(root, dirName)
	nw := filepath.Join(root, newName)
	old := filepath.Join(root, oldName)
	exists := func(p string) bool { _, err := os.Stat(p); return err == nil }

	switch {
	case !exists(cur) && exists(nw):
		// Crashed between the two renames: the new snapshot is complete.
		if err := os.Rename(nw, cur); err != nil {
			return err
		}
	case exists(cur) && exists(nw):
		// Crashed while writing the snapshot: it may be partial, discard it.
		if err := os.RemoveAll(nw); err != nil {
			return err
		}
	}
	if exists(old) {
		return os.RemoveAll(old)
	}
	return nil
}

// State returns a copy of the current table set.
func (m *Manifest) State() State {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.state.clone()
}

// Apply validates an edit, makes it durable and folds it into the state.
func (m *Manifest) Apply(e *Edit) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	next := m.state.clone()
	if err := next.apply(e); err != nil {
		return err
	}
	if err := m.log.Append(e.Encode()); err != nil {
		return err
	}
	m.state = next
	return nil
}

// AllocFileNum reserves a new file number. The number becomes durable with the
// next Apply that carries NextFile.
func (m *Manifest) AllocFileNum() uint64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	n := m.state.NextFile
	m.state.NextFile++
	return n
}

// Compact rewrites the log as a single snapshot edit.
func (m *Manifest) Compact() error {
	m.mu.Lock()
	defer m.mu.Unlock()

	nw := filepath.Join(m.root, newName)
	if err := os.RemoveAll(nw); err != nil {
		return err
	}
	fresh, err := wal.Open(nw, wal.Options{SegmentSize: 4 << 20, SyncEveryWrite: true})
	if err != nil {
		return err
	}
	snap := &Edit{NextFile: &m.state.NextFile, LogNum: &m.state.LogNum}
	for l := range m.state.Levels {
		snap.Add = append(snap.Add, m.state.Levels[l]...)
	}
	if err := fresh.Append(snap.Encode()); err != nil {
		fresh.Close()
		return err
	}
	if err := fresh.Close(); err != nil {
		return err
	}
	if err := m.log.Close(); err != nil {
		return err
	}
	cur := filepath.Join(m.root, dirName)
	old := filepath.Join(m.root, oldName)
	if err := os.Rename(cur, old); err != nil {
		return err
	}
	if err := os.Rename(nw, cur); err != nil {
		return err
	}
	if err := os.RemoveAll(old); err != nil {
		return err
	}
	m.log, err = wal.Open(cur, wal.Options{SegmentSize: 4 << 20, SyncEveryWrite: true})
	return err
}

// Close closes the manifest log.
func (m *Manifest) Close() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.log.Close()
}
