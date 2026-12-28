package lsm

import (
	"bytes"
	"os"
	"sort"

	"github.com/VegetableDev0701/hello-go/internal/manifest"
	"github.com/VegetableDev0701/hello-go/internal/sstable"
)

// table is an open sstable shared by every version that contains it. refs
// counts those versions; a table removed from the tree is deleted from disk
// once the last version using it is gone.
type table struct {
	meta     manifest.TableMeta
	r        *sstable.Reader
	path     string
	refs     int
	obsolete bool
	// onDelete runs when an obsolete table's file is removed.
	onDelete func()
}

// version is an immutable snapshot of the tree shape. Readers hold a
// reference so compaction cannot delete tables underneath them.
type version struct {
	levels [manifest.NumLevels][]*table
	refs   int
}

func (v *version) numFiles(level int) int { return len(v.levels[level]) }

func (v *version) levelBytes(level int) int64 {
	var n int64
	for _, t := range v.levels[level] {
		n += t.meta.Size
	}
	return n
}

// get looks a key up, newest data first. Level 0 tables may overlap, so they
// are searched from the newest; deeper levels hold one candidate table.
func (v *version) get(key []byte) (value []byte, found, deleted bool, err error) {
	l0 := v.levels[0]
	for i := len(l0) - 1; i >= 0; i-- {
		t := l0[i]
		if bytes.Compare(key, t.meta.Smallest) < 0 || bytes.Compare(key, t.meta.Largest) > 0 {
			continue
		}
		val, ok, del, err := t.r.Get(key)
		if err != nil {
			return nil, false, false, err
		}
		if ok {
			return val, true, del, nil
		}
	}
	for level := 1; level < manifest.NumLevels; level++ {
		t := v.findTable(level, key)
		if t == nil {
			continue
		}
		val, ok, del, err := t.r.Get(key)
		if err != nil {
			return nil, false, false, err
		}
		if ok {
			return val, true, del, nil
		}
	}
	return nil, false, false, nil
}

// findTable returns the table at a sorted level whose range may hold key.
func (v *version) findTable(level int, key []byte) *table {
	lv := v.levels[level]
	i := sort.Search(len(lv), func(i int) bool {
		return bytes.Compare(lv[i].meta.Largest, key) >= 0
	})
	if i == len(lv) || bytes.Compare(key, lv[i].meta.Smallest) < 0 {
		return nil
	}
	return lv[i]
}

// overlapping returns the tables of a level that intersect [lo, hi].
func overlapping(tables []*table, lo, hi []byte) []*table {
	var out []*table
	for _, t := range tables {
		if bytes.Compare(t.meta.Largest, lo) < 0 || bytes.Compare(t.meta.Smallest, hi) > 0 {
			continue
		}
		out = append(out, t)
	}
	return out
}

// hasDataBelow reports whether any level deeper than level may hold keys in
// [lo, hi]. If not, tombstones in that range can be dropped by a compaction
// writing into level.
func (v *version) hasDataBelow(level int, lo, hi []byte) bool {
	for l := level + 1; l < manifest.NumLevels; l++ {
		if len(overlapping(v.levels[l], lo, hi)) > 0 {
			return true
		}
	}
	return false
}

// release is called with the DB mutex held when the last reader lets go.
func (v *version) release() {
	for l := range v.levels {
		for _, t := range v.levels[l] {
			t.refs--
			if t.refs == 0 {
				t.r.Close()
				if t.obsolete {
					os.Remove(t.path)
					if t.onDelete != nil {
						t.onDelete()
					}
				}
			}
		}
	}
}
