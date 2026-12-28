package store

import "testing"

func TestKeyRangeContains(t *testing.T) {
	cases := []struct {
		name string
		r    KeyRange
		in   []string
		out  []string
	}{
		{"all", All(), []string{"", "a", "\xff\xff"}, nil},
		{"single", Single([]byte("k")), []string{"k"}, []string{"j", "k\x00", "kk", ""}},
		{"prefix", Prefix([]byte("user/")), []string{"user/", "user/a", "user/\xff"}, []string{"user", "usev", "uses/", "v"}},
		{"half open", KeyRange{Start: []byte("b"), End: []byte("d")}, []string{"b", "c", "cz"}, []string{"a", "d", "e"}},
		{"open end", KeyRange{Start: []byte("m")}, []string{"m", "z", "\xff"}, []string{"a", "l"}},
		{"open start", KeyRange{End: []byte("c")}, []string{"", "a", "b"}, []string{"c", "d"}},
	}
	for _, c := range cases {
		for _, k := range c.in {
			if !c.r.Contains([]byte(k)) {
				t.Errorf("%s: %q should be inside", c.name, k)
			}
		}
		for _, k := range c.out {
			if c.r.Contains([]byte(k)) {
				t.Errorf("%s: %q should be outside", c.name, k)
			}
		}
	}
}

func TestPrefixUpperBound(t *testing.T) {
	cases := map[string]string{"a": "b", "ab": "ac", "a\xff": "b", "\xffa": "\xffb"}
	for in, want := range cases {
		if got := prefixUpperBound([]byte(in)); string(got) != want {
			t.Errorf("prefixUpperBound(%q) = %q, want %q", in, got, want)
		}
	}
	for _, in := range []string{"", "\xff", "\xff\xff"} {
		if got := prefixUpperBound([]byte(in)); got != nil {
			t.Errorf("prefixUpperBound(%q) = %q, want nil", in, got)
		}
	}
	if r := Prefix([]byte("\xff")); !r.Contains([]byte("\xff\xff\xff")) || r.Contains([]byte("a")) {
		t.Fatal("unbounded prefix range wrong")
	}
}

func TestKeyRangeIsEmpty(t *testing.T) {
	if !(KeyRange{Start: []byte("b"), End: []byte("b")}).IsEmpty() || !(KeyRange{Start: []byte("c"), End: []byte("a")}).IsEmpty() {
		t.Fatal("empty ranges not detected")
	}
	if All().IsEmpty() || Single([]byte("x")).IsEmpty() {
		t.Fatal("non-empty range reported empty")
	}
}
