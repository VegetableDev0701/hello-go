package merge

import (
	"errors"
	"fmt"
	"math/rand"
	"sort"
	"testing"

	"github.com/VegetableDev0701/hello-go/internal/kv"
)

type sliceIter struct {
	entries []kv.Entry
	pos     int
	failAt  int // 1-based index at which Next fails; 0 = never
	err     error
	closed  bool
}

func newSlice(es ...kv.Entry) *sliceIter { return &sliceIter{entries: es, pos: -1} }

func (s *sliceIter) Next() bool {
	s.pos++
	if s.failAt > 0 && s.pos+1 == s.failAt {
		s.err = errors.New("boom")
		return false
	}
	return s.pos < len(s.entries)
}
func (s *sliceIter) Entry() kv.Entry { return s.entries[s.pos] }
func (s *sliceIter) Err() error      { return s.err }
func (s *sliceIter) Close() error    { s.closed = true; return nil }

func put(k, v string) kv.Entry { return kv.Entry{Key: []byte(k), Value: []byte(v)} }
func del(k string) kv.Entry    { return kv.Entry{Key: []byte(k), Tombstone: true} }

func drain(t *testing.T, it kv.Iterator) []kv.Entry {
	t.Helper()
	var out []kv.Entry
	for it.Next() {
		out = append(out, it.Entry())
	}
	if err := it.Err(); err != nil {
		t.Fatalf("iterator error: %v", err)
	}
	return out
}

func show(es []kv.Entry) string {
	s := ""
	for _, e := range es {
		if e.Tombstone {
			s += fmt.Sprintf("%s=<del> ", e.Key)
		} else {
			s += fmt.Sprintf("%s=%s ", e.Key, e.Value)
		}
	}
	return s
}

func TestInterleave(t *testing.T) {
	a := newSlice(put("a", "1"), put("d", "4"))
	b := newSlice(put("b", "2"), put("e", "5"))
	c := newSlice(put("c", "3"))
	got := show(drain(t, New([]kv.Iterator{a, b, c}, Options{})))
	if got != "a=1 b=2 c=3 d=4 e=5 " {
		t.Fatalf("got %q", got)
	}
}

func TestNewestSourceWins(t *testing.T) {
	newest := newSlice(put("k", "new"), put("z", "z-new"))
	oldest := newSlice(put("a", "a-old"), put("k", "old"), put("z", "z-old"))
	got := show(drain(t, New([]kv.Iterator{newest, oldest}, Options{})))
	if got != "a=a-old k=new z=z-new " {
		t.Fatalf("got %q", got)
	}
}

func TestTombstoneShadowsOlderValue(t *testing.T) {
	newest := newSlice(del("k"))
	oldest := newSlice(put("k", "old"), put("m", "keep"))
	if got := show(drain(t, New([]kv.Iterator{newest, oldest}, Options{}))); got != "k=<del> m=keep " {
		t.Fatalf("kept tombstones: %q", got)
	}
	newest, oldest = newSlice(del("k")), newSlice(put("k", "old"), put("m", "keep"))
	if got := show(drain(t, New([]kv.Iterator{newest, oldest}, Options{DropTombstones: true}))); got != "m=keep " {
		t.Fatalf("dropped tombstones: %q", got)
	}
}

func TestValueNewerThanTombstone(t *testing.T) {
	newest := newSlice(put("k", "back"))
	oldest := newSlice(del("k"))
	if got := show(drain(t, New([]kv.Iterator{newest, oldest}, Options{DropTombstones: true}))); got != "k=back " {
		t.Fatalf("got %q", got)
	}
}

func TestEmptyAndNoSources(t *testing.T) {
	if len(drain(t, New(nil, Options{}))) != 0 {
		t.Fatal("no sources produced entries")
	}
	if len(drain(t, New([]kv.Iterator{newSlice(), newSlice()}, Options{}))) != 0 {
		t.Fatal("empty sources produced entries")
	}
	it := New([]kv.Iterator{newSlice(put("a", "1"))}, Options{})
	if !it.Next() || it.Next() || it.Next() {
		t.Fatal("exhaustion not sticky")
	}
}

func TestErrorPropagates(t *testing.T) {
	bad := newSlice(put("a", "1"), put("c", "3"), put("e", "5"))
	bad.failAt = 2
	good := newSlice(put("b", "2"), put("d", "4"))
	it := New([]kv.Iterator{bad, good}, Options{})
	n := 0
	for it.Next() {
		n++
	}
	if it.Err() == nil || it.Err().Error() != "boom" {
		t.Fatalf("err = %v", it.Err())
	}
	if it.Next() {
		t.Fatal("Next succeeded after error")
	}
}

func TestErrorOnFirstAdvance(t *testing.T) {
	bad := newSlice(put("a", "1"))
	bad.failAt = 1
	it := New([]kv.Iterator{bad}, Options{})
	if it.Next() || it.Err() == nil {
		t.Fatalf("expected immediate failure, err=%v", it.Err())
	}
}

func TestCloseClosesAll(t *testing.T) {
	a, b := newSlice(put("a", "1")), newSlice(put("b", "2"))
	it := New([]kv.Iterator{a, b}, Options{})
	_ = it.Close()
	if !a.closed || !b.closed {
		t.Fatal("children not closed")
	}
}

// TestAgainstModel merges random sources and compares with a map model where
// lower source index overrides higher.
func TestAgainstModel(t *testing.T) {
	rnd := rand.New(rand.NewSource(42))
	for round := 0; round < 200; round++ {
		nsrc := 1 + rnd.Intn(6)
		model := map[string]kv.Entry{}
		var srcs []kv.Iterator
		for s := nsrc - 1; s >= 0; s-- { // build oldest first so newer overrides in the model
			keys := map[string]bool{}
			for i := 0; i < rnd.Intn(40); i++ {
				keys[fmt.Sprintf("k%02d", rnd.Intn(30))] = true
			}
			var sorted []string
			for k := range keys {
				sorted = append(sorted, k)
			}
			sort.Strings(sorted)
			var es []kv.Entry
			for _, k := range sorted {
				e := put(k, fmt.Sprintf("s%d", s))
				if rnd.Intn(4) == 0 {
					e = del(k)
				}
				es = append(es, e)
				model[k] = e
			}
			srcs = append([]kv.Iterator{newSlice(es...)}, srcs...)
		}
		drop := rnd.Intn(2) == 0
		var want []kv.Entry
		var mk []string
		for k := range model {
			mk = append(mk, k)
		}
		sort.Strings(mk)
		for _, k := range mk {
			if drop && model[k].Tombstone {
				continue
			}
			want = append(want, model[k])
		}
		got := drain(t, New(srcs, Options{DropTombstones: drop}))
		if show(got) != show(want) {
			t.Fatalf("round %d drop=%v\n got  %s\n want %s", round, drop, show(got), show(want))
		}
	}
}
