// Package manifest records which sstables belong to which level. Changes are
// appended as edits to a write-ahead log; replaying the log rebuilds the state.
package manifest

import (
	"bytes"
	"errors"
	"fmt"
	"sort"

	"github.com/VegetableDev0701/hello-go/internal/codec"
)

// NumLevels is the number of levels in the tree.
const NumLevels = 7

// ErrBadEdit is returned for malformed or inconsistent edits.
var ErrBadEdit = errors.New("manifest: bad edit")

// TableMeta describes one sstable.
type TableMeta struct {
	Num      uint64
	Level    int
	Size     int64
	Entries  uint64
	Smallest []byte
	Largest  []byte
}

// TableRef names a table to delete.
type TableRef struct {
	Level int
	Num   uint64
}

// Edit is an atomic change to the table set.
type Edit struct {
	Add      []TableMeta
	Delete   []TableRef
	NextFile *uint64 // next unused file number
	LogNum   *uint64 // wal segments below this are no longer needed
}

const editVersion = 1

// Encode serialises the edit.
func (e *Edit) Encode() []byte {
	b := []byte{editVersion}
	b = codec.AppendUvarint(b, uint64(len(e.Add)))
	for _, t := range e.Add {
		b = codec.AppendUvarint(b, uint64(t.Level))
		b = codec.AppendUvarint(b, t.Num)
		b = codec.AppendUvarint(b, uint64(t.Size))
		b = codec.AppendUvarint(b, t.Entries)
		b = codec.AppendBytes(b, t.Smallest)
		b = codec.AppendBytes(b, t.Largest)
	}
	b = codec.AppendUvarint(b, uint64(len(e.Delete)))
	for _, d := range e.Delete {
		b = codec.AppendUvarint(b, uint64(d.Level))
		b = codec.AppendUvarint(b, d.Num)
	}
	for _, p := range []*uint64{e.NextFile, e.LogNum} {
		if p == nil {
			b = append(b, 0)
			continue
		}
		b = append(b, 1)
		b = codec.AppendUvarint(b, *p)
	}
	return b
}

// DecodeEdit parses the output of Encode.
func DecodeEdit(data []byte) (*Edit, error) {
	r := codec.NewReader(data)
	if v := r.Byte(); v != editVersion {
		return nil, fmt.Errorf("%w: version %d", ErrBadEdit, v)
	}
	e := &Edit{}
	n := r.Uvarint()
	if n > uint64(len(data)) {
		return nil, fmt.Errorf("%w: table count", ErrBadEdit)
	}
	for i := uint64(0); i < n; i++ {
		t := TableMeta{
			Level:   int(r.Uvarint()),
			Num:     r.Uvarint(),
			Size:    int64(r.Uvarint()),
			Entries: r.Uvarint(),
		}
		t.Smallest = append([]byte(nil), r.Bytes()...)
		t.Largest = append([]byte(nil), r.Bytes()...)
		e.Add = append(e.Add, t)
	}
	n = r.Uvarint()
	if n > uint64(len(data)) {
		return nil, fmt.Errorf("%w: delete count", ErrBadEdit)
	}
	for i := uint64(0); i < n; i++ {
		e.Delete = append(e.Delete, TableRef{Level: int(r.Uvarint()), Num: r.Uvarint()})
	}
	for _, dst := range []**uint64{&e.NextFile, &e.LogNum} {
		if r.Byte() == 1 {
			v := r.Uvarint()
			*dst = &v
		}
	}
	if r.Err() != nil {
		return nil, fmt.Errorf("%w: %v", ErrBadEdit, r.Err())
	}
	return e, nil
}

// State is the full table set implied by all edits so far.
type State struct {
	Levels   [NumLevels][]TableMeta
	NextFile uint64
	LogNum   uint64
}

func (s *State) clone() State {
	out := *s
	for i := range s.Levels {
		out.Levels[i] = append([]TableMeta(nil), s.Levels[i]...)
	}
	return out
}

// apply mutates s according to e, validating the result.
func (s *State) apply(e *Edit) error {
	for _, d := range e.Delete {
		if d.Level < 0 || d.Level >= NumLevels {
			return fmt.Errorf("%w: delete level %d", ErrBadEdit, d.Level)
		}
		lv := s.Levels[d.Level]
		i := -1
		for j, t := range lv {
			if t.Num == d.Num {
				i = j
				break
			}
		}
		if i < 0 {
			return fmt.Errorf("%w: delete of unknown table %d at level %d", ErrBadEdit, d.Num, d.Level)
		}
		s.Levels[d.Level] = append(lv[:i:i], lv[i+1:]...)
	}
	for _, t := range e.Add {
		if t.Level < 0 || t.Level >= NumLevels {
			return fmt.Errorf("%w: add level %d", ErrBadEdit, t.Level)
		}
		if len(t.Smallest) == 0 || bytes.Compare(t.Smallest, t.Largest) > 0 {
			return fmt.Errorf("%w: table %d has bad key range", ErrBadEdit, t.Num)
		}
		for l := range s.Levels {
			for _, x := range s.Levels[l] {
				if x.Num == t.Num {
					return fmt.Errorf("%w: duplicate table %d", ErrBadEdit, t.Num)
				}
			}
		}
		s.Levels[t.Level] = append(s.Levels[t.Level], t)
	}
	for l := range s.Levels {
		lv := s.Levels[l]
		if l == 0 {
			sort.Slice(lv, func(i, j int) bool { return lv[i].Num < lv[j].Num })
			continue
		}
		sort.Slice(lv, func(i, j int) bool { return bytes.Compare(lv[i].Smallest, lv[j].Smallest) < 0 })
		for i := 1; i < len(lv); i++ {
			if bytes.Compare(lv[i-1].Largest, lv[i].Smallest) >= 0 {
				return fmt.Errorf("%w: tables %d and %d overlap at level %d", ErrBadEdit, lv[i-1].Num, lv[i].Num, l)
			}
		}
	}
	if e.NextFile != nil && *e.NextFile > s.NextFile {
		s.NextFile = *e.NextFile
	}
	if e.LogNum != nil && *e.LogNum > s.LogNum {
		s.LogNum = *e.LogNum
	}
	return nil
}
