package store

import (
	"bytes"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"

	"github.com/VegetableDev0701/hello-go/internal/codec"
	"github.com/VegetableDev0701/hello-go/internal/lz"
	"github.com/VegetableDev0701/hello-go/lsm"
)

// snapshot layout: magic, then (key, value) pairs as length-prefixed byte
// strings, an empty key as terminator, and a CRC-32 of everything before it.
const snapMagic = "KVSNAP01"

// A compressed snapshot is snapPackedMagic, a CRC-32 of the compressed bytes,
// then the LZ-compressed plain snapshot (which carries its own checksum).
const snapPackedMagic = "KVSNAPZ1"

// minPackSize is the size below which compression is not attempted.
const minPackSize = 512

// ErrBadSnapshot is returned for damaged or foreign snapshot data.
var ErrBadSnapshot = errors.New("store: bad snapshot")

// Snapshot serialises the complete state: data, expiry index, sessions and
// metadata. Replaying it into an empty store yields an identical store.
func (s *Store) Snapshot() ([]byte, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var buf bytes.Buffer
	buf.WriteString(snapMagic)
	it, err := s.db.NewIterator(nil, nil)
	if err != nil {
		return nil, err
	}
	defer it.Close()
	var scratch []byte
	for it.Next() {
		e := it.Entry()
		scratch = codec.AppendBytes(scratch[:0], e.Key)
		scratch = codec.AppendBytes(scratch, e.Value)
		buf.Write(scratch)
	}
	if err := it.Err(); err != nil {
		return nil, err
	}
	buf.Write(codec.AppendUvarint(nil, 0))
	sum := crc32.ChecksumIEEE(buf.Bytes())
	buf.Write(codec.AppendUint32(nil, sum))
	return packSnapshot(buf.Bytes()), nil
}

// packSnapshot compresses a plain snapshot when that makes it smaller.
func packSnapshot(plain []byte) []byte {
	if len(plain) < minPackSize {
		return plain
	}
	c := lz.Compress(plain)
	if len(c) >= len(plain)-len(plain)/8 {
		return plain
	}
	out := make([]byte, 0, len(snapPackedMagic)+4+len(c))
	out = append(out, snapPackedMagic...)
	out = codec.AppendUint32(out, crc32.ChecksumIEEE(c))
	return append(out, c...)
}

// unpackSnapshot returns the plain form of either snapshot encoding.
func unpackSnapshot(data []byte) ([]byte, error) {
	if len(data) < len(snapPackedMagic) || string(data[:len(snapPackedMagic)]) != snapPackedMagic {
		return data, nil
	}
	rest := data[len(snapPackedMagic):]
	want, err := codec.Uint32(rest)
	if err != nil {
		return nil, fmt.Errorf("%w: packed header", ErrBadSnapshot)
	}
	packed := rest[4:]
	if crc32.ChecksumIEEE(packed) != want {
		return nil, fmt.Errorf("%w: packed checksum mismatch", ErrBadSnapshot)
	}
	if n, err := lz.UncompressedLen(packed); err != nil || n > maxSnapshotSize {
		return nil, fmt.Errorf("%w: implausible size", ErrBadSnapshot)
	}
	plain, err := lz.Decompress(packed)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrBadSnapshot, err)
	}
	return plain, nil
}

// maxSnapshotSize bounds the decompressed snapshot a restore will accept.
const maxSnapshotSize = lz.MaxDecompressedSize

type snapEntry struct{ key, value []byte }

// parseSnapshot validates data and returns its entries.
func parseSnapshot(data []byte) ([]snapEntry, error) {
	data, err := unpackSnapshot(data)
	if err != nil {
		return nil, err
	}
	if len(data) < len(snapMagic)+1+4 || string(data[:len(snapMagic)]) != snapMagic {
		return nil, fmt.Errorf("%w: header", ErrBadSnapshot)
	}
	body, tail := data[:len(data)-4], data[len(data)-4:]
	want, _ := codec.Uint32(tail)
	if crc32.ChecksumIEEE(body) != want {
		return nil, fmt.Errorf("%w: checksum mismatch", ErrBadSnapshot)
	}
	r := codec.NewReader(body[len(snapMagic):])
	var out []snapEntry
	for {
		key := r.Bytes()
		if r.Err() != nil {
			return nil, fmt.Errorf("%w: %v", ErrBadSnapshot, r.Err())
		}
		if len(key) == 0 {
			break
		}
		val := r.Bytes()
		if r.Err() != nil {
			return nil, fmt.Errorf("%w: %v", ErrBadSnapshot, r.Err())
		}
		out = append(out, snapEntry{key: key, value: val})
	}
	if r.Len() != 0 {
		return nil, fmt.Errorf("%w: trailing bytes", ErrBadSnapshot)
	}
	return out, nil
}

// Restore replaces the entire state with a snapshot taken at the given log
// index. A crash part-way leaves a marker file so Open discards the partial
// database and the replica installs its stored snapshot again.
func (s *Store) Restore(index uint64, data []byte) error {
	entries, err := parseSnapshot(data)
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	marker := filepath.Join(s.dir, restoringMarker)
	if err := os.WriteFile(marker, nil, 0o644); err != nil {
		return err
	}
	if err := s.db.Close(); err != nil {
		return err
	}
	dataDir := filepath.Join(s.dir, "data")
	if err := os.RemoveAll(dataDir); err != nil {
		return err
	}
	db, err := lsm.Open(dataDir, s.opts.LSM)
	if err != nil {
		return err
	}
	s.db = db

	var batch lsm.Batch
	size := 0
	flush := func() error {
		if batch.Len() == 0 {
			return nil
		}
		err := db.Write(&batch)
		batch.Reset()
		size = 0
		return err
	}
	var clock int64
	for _, e := range entries {
		switch {
		case bytes.Equal(e.key, metaApplied):
			continue // replaced by the snapshot's log index below
		case bytes.Equal(e.key, metaClock):
			if len(e.value) == 8 {
				clock = int64(be64(e.value))
			}
		}
		batch.Put(e.key, e.value)
		size += len(e.key) + len(e.value)
		if size >= 1<<20 {
			if err := flush(); err != nil {
				return err
			}
		}
	}
	putUint64(&batch, metaApplied, index)
	if err := flush(); err != nil {
		return err
	}
	if err := db.Flush(); err != nil {
		return err
	}
	if err := os.Remove(marker); err != nil {
		return err
	}
	s.applied, s.clock = index, clock
	s.events.reset(index)
	return nil
}

func be64(b []byte) uint64 {
	var v uint64
	for _, c := range b[:8] {
		v = v<<8 | uint64(c)
	}
	return v
}
