package memtable

import (
	"bytes"
	"fmt"
	"math/rand"
	"sort"
	"sync"
	"testing"
)

func TestPutGet(t *testing.T) {
	s := NewSkipList(1)
	s.Put([]byte("b"), []byte("2"))
	s.Put([]byte("a"), []byte("1"))
	s.Put([]byte("c"), []byte("3"))
	for k, want := range map[string]string{"a": "1", "b": "2", "c": "3"} {
		v, found, deleted := s.Get([]byte(k))
		if !found || deleted || string(v) != want {
			t.Fatalf("Get(%s) = %q found=%v deleted=%v", k, v, found, deleted)
		}
	}
	if _, found, _ := s.Get([]byte("zz")); found {
		t.Fatal("found missing key")
	}
	if s.Len() != 3 {
		t.Fatalf("Len = %d", s.Len())
	}
}

func TestOverwrite(t *testing.T) {
	s := NewSkipList(1)
	s.Put([]byte("k"), []byte("old"))
	s.Put([]byte("k"), []byte("new"))
	v, _, _ := s.Get([]byte("k"))
	if string(v) != "new" || s.Len() != 1 {
		t.Fatalf("v=%q len=%d", v, s.Len())
	}
}

func TestDeleteLeavesTombstone(t *testing.T) {
	s := NewSkipList(1)
	s.Put([]byte("k"), []byte("v"))
	s.Delete([]byte("k"))
	_, found, deleted := s.Get([]byte("k"))
	if !found || !deleted {
		t.Fatalf("found=%v deleted=%v", found, deleted)
	}
	s.Delete([]byte("never-existed"))
	if _, found, deleted := s.Get([]byte("never-existed")); !found || !deleted {
		t.Fatal("tombstone for unknown key not recorded")
	}
	s.Put([]byte("k"), []byte("again"))
	if v, _, deleted := s.Get([]byte("k")); deleted || string(v) != "again" {
		t.Fatalf("resurrect failed: %q %v", v, deleted)
	}
}

func TestIteratorOrderAndStart(t *testing.T) {
	s := NewSkipList(7)
	rnd := rand.New(rand.NewSource(3))
	want := map[string]bool{}
	for i := 0; i < 500; i++ {
		k := fmt.Sprintf("k%04d", rnd.Intn(300))
		s.Put([]byte(k), []byte("v"))
		want[k] = true
	}
	keys := make([]string, 0, len(want))
	for k := range want {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	it := s.NewIterator(nil)
	var got []string
	for it.Next() {
		got = append(got, string(it.Entry().Key))
	}
	if fmt.Sprint(got) != fmt.Sprint(keys) {
		t.Fatalf("order mismatch: %d vs %d keys", len(got), len(keys))
	}

	mid := keys[len(keys)/2]
	it = s.NewIterator([]byte(mid))
	if !it.Next() || string(it.Entry().Key) != mid {
		t.Fatalf("start did not land on %s", mid)
	}
}

func TestIteratorIsSnapshot(t *testing.T) {
	s := NewSkipList(1)
	s.Put([]byte("a"), []byte("1"))
	it := s.NewIterator(nil)
	s.Put([]byte("b"), []byte("2"))
	n := 0
	for it.Next() {
		n++
	}
	if n != 1 {
		t.Fatalf("snapshot saw %d entries", n)
	}
}

func TestApproxSizeGrows(t *testing.T) {
	s := NewSkipList(1)
	before := s.ApproxSize()
	s.Put([]byte("key"), bytes.Repeat([]byte("x"), 100))
	if s.ApproxSize() <= before+100 {
		t.Fatalf("size %d -> %d", before, s.ApproxSize())
	}
}

func TestValuesAreCopied(t *testing.T) {
	s := NewSkipList(1)
	k, v := []byte("key"), []byte("value")
	s.Put(k, v)
	k[0], v[0] = 'X', 'X'
	got, found, _ := s.Get([]byte("key"))
	if !found || string(got) != "value" {
		t.Fatalf("stored data aliased caller buffers: %q found=%v", got, found)
	}
}

func TestConcurrentAccess(t *testing.T) {
	s := NewSkipList(1)
	var wg sync.WaitGroup
	for w := 0; w < 8; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < 500; i++ {
				k := []byte(fmt.Sprintf("w%d-%04d", w, i))
				s.Put(k, k)
				if v, found, _ := s.Get(k); !found || !bytes.Equal(v, k) {
					t.Errorf("lost %s", k)
					return
				}
			}
		}(w)
	}
	wg.Wait()
	if s.Len() != 8*500 {
		t.Fatalf("Len = %d", s.Len())
	}
}
