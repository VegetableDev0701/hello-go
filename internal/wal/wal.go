// Package wal implements a segmented write-ahead log. Records are framed with
// a checksum; on open the newest segment is scanned and any torn tail left by
// a crash is truncated away.
package wal

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
)

// Errors returned by the log.
var (
	ErrClosed     = errors.New("wal: log is closed")
	ErrCorrupt    = errors.New("wal: corrupt record in sealed segment")
	ErrTooLarge   = errors.New("wal: record too large")
	ErrBadSegment = errors.New("wal: unexpected file name in log directory")
)

// Options configure a log.
type Options struct {
	// SegmentSize is the size at which a new segment is started. Default 16 MiB.
	SegmentSize int64
	// SyncEveryWrite fsyncs after each Append. Otherwise call Sync.
	SyncEveryWrite bool
}

func (o *Options) fill() {
	if o.SegmentSize <= 0 {
		o.SegmentSize = 16 << 20
	}
}

// Log is an append-only, segmented record log.
type Log struct {
	mu      sync.Mutex
	dir     string
	opts    Options
	ids     []uint64 // all segment ids, ascending; the last one is active
	active  *os.File
	size    int64 // bytes in the active segment
	closed  bool
	scratch []byte
}

func segmentName(id uint64) string { return fmt.Sprintf("%08d.wal", id) }

func parseSegmentName(name string) (uint64, bool) {
	if !strings.HasSuffix(name, ".wal") {
		return 0, false
	}
	id, err := strconv.ParseUint(strings.TrimSuffix(name, ".wal"), 10, 64)
	return id, err == nil
}

// Open opens or creates the log in dir.
func Open(dir string, opts Options) (*Log, error) {
	opts.fill()
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	l := &Log{dir: dir, opts: opts}
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		id, ok := parseSegmentName(e.Name())
		if !ok {
			continue
		}
		l.ids = append(l.ids, id)
	}
	sort.Slice(l.ids, func(i, j int) bool { return l.ids[i] < l.ids[j] })

	if len(l.ids) == 0 {
		if err := l.newSegment(1); err != nil {
			return nil, err
		}
		return l, nil
	}
	if err := l.recoverActive(); err != nil {
		return nil, err
	}
	return l, nil
}

// recoverActive opens the newest segment, drops a torn tail and positions the
// write offset after the last valid record.
func (l *Log) recoverActive() error {
	id := l.ids[len(l.ids)-1]
	path := filepath.Join(l.dir, segmentName(id))
	f, err := os.OpenFile(path, os.O_RDWR, 0o644)
	if err != nil {
		return err
	}
	fr := newFrameReader(f)
	for {
		_, err := fr.next()
		if err == nil {
			continue
		}
		if err == io.EOF || errors.Is(err, errTorn) {
			break
		}
		f.Close()
		return err
	}
	if err := f.Truncate(fr.offset); err != nil {
		f.Close()
		return err
	}
	if _, err := f.Seek(fr.offset, io.SeekStart); err != nil {
		f.Close()
		return err
	}
	l.active, l.size = f, fr.offset
	return nil
}

func (l *Log) newSegment(id uint64) error {
	path := filepath.Join(l.dir, segmentName(id))
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		return err
	}
	if err := syncDir(l.dir); err != nil {
		f.Close()
		return err
	}
	l.active, l.size = f, 0
	l.ids = append(l.ids, id)
	return nil
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

// Append writes one record.
func (l *Log) Append(payload []byte) error {
	if len(payload) > maxRecordSize {
		return ErrTooLarge
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return ErrClosed
	}
	frameLen := int64(headerSize + len(payload))
	if l.size > 0 && l.size+frameLen > l.opts.SegmentSize {
		if err := l.rotateLocked(); err != nil {
			return err
		}
	}
	l.scratch = appendFrame(l.scratch[:0], payload)
	if _, err := l.active.Write(l.scratch); err != nil {
		return err
	}
	l.size += frameLen
	if l.opts.SyncEveryWrite {
		return l.active.Sync()
	}
	return nil
}

func (l *Log) rotateLocked() error {
	if err := l.active.Sync(); err != nil {
		return err
	}
	if err := l.active.Close(); err != nil {
		return err
	}
	return l.newSegment(l.ids[len(l.ids)-1] + 1)
}

// Rotate seals the active segment and starts a new one, returning the new id.
// Everything appended before the call lives in segments with a smaller id.
func (l *Log) Rotate() (uint64, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return 0, ErrClosed
	}
	if l.size == 0 {
		return l.ids[len(l.ids)-1], nil
	}
	if err := l.rotateLocked(); err != nil {
		return 0, err
	}
	return l.ids[len(l.ids)-1], nil
}

// Sync flushes the active segment to stable storage.
func (l *Log) Sync() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return ErrClosed
	}
	return l.active.Sync()
}

// ActiveSegment returns the id of the segment currently being written.
func (l *Log) ActiveSegment() uint64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.ids[len(l.ids)-1]
}

// Segments returns the ids of all segments, oldest first.
func (l *Log) Segments() []uint64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]uint64(nil), l.ids...)
}

// RemoveBefore deletes every sealed segment with an id below id. The active
// segment is never removed.
func (l *Log) RemoveBefore(id uint64) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return ErrClosed
	}
	active := l.ids[len(l.ids)-1]
	keep := l.ids[:0:0]
	for _, s := range l.ids {
		if s < id && s != active {
			if err := os.Remove(filepath.Join(l.dir, segmentName(s))); err != nil && !os.IsNotExist(err) {
				return err
			}
			continue
		}
		keep = append(keep, s)
	}
	l.ids = keep
	return syncDir(l.dir)
}

// Replay calls fn for every record from segment from (inclusive) onward, in
// order. A corrupt record in a sealed segment is an error; the active segment
// was already cleaned by Open.
func (l *Log) Replay(from uint64, fn func(payload []byte) error) error {
	l.mu.Lock()
	ids := append([]uint64(nil), l.ids...)
	l.mu.Unlock()
	for i, id := range ids {
		if id < from {
			continue
		}
		last := i == len(ids)-1
		if err := l.replaySegment(id, last, fn); err != nil {
			return err
		}
	}
	return nil
}

func (l *Log) replaySegment(id uint64, last bool, fn func([]byte) error) error {
	f, err := os.Open(filepath.Join(l.dir, segmentName(id)))
	if err != nil {
		return err
	}
	defer f.Close()
	fr := newFrameReader(f)
	for {
		payload, err := fr.next()
		switch {
		case err == nil:
			if err := fn(payload); err != nil {
				return err
			}
		case err == io.EOF:
			return nil
		case errors.Is(err, errTorn):
			if last {
				// Bytes appended since Open that are not yet complete; stop here.
				return nil
			}
			return fmt.Errorf("%w: segment %d offset %d", ErrCorrupt, id, fr.offset)
		default:
			return err
		}
	}
}

// Close syncs and closes the log.
func (l *Log) Close() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return nil
	}
	l.closed = true
	if err := l.active.Sync(); err != nil {
		l.active.Close()
		return err
	}
	return l.active.Close()
}
