package bloom

import (
	"fmt"
	"testing"
)

func key(i int) []byte { return []byte(fmt.Sprintf("key-%08d", i)) }

func TestNoFalseNegatives(t *testing.T) {
	f := New(5000, 0.01)
	for i := 0; i < 5000; i++ {
		f.Add(key(i))
	}
	for i := 0; i < 5000; i++ {
		if !f.MayContain(key(i)) {
			t.Fatalf("false negative for %d", i)
		}
	}
}

func TestFalsePositiveRate(t *testing.T) {
	const n = 10000
	f := New(n, 0.01)
	for i := 0; i < n; i++ {
		f.Add(key(i))
	}
	fp := 0
	const probes = 20000
	for i := n; i < n+probes; i++ {
		if f.MayContain(key(i)) {
			fp++
		}
	}
	rate := float64(fp) / probes
	if rate > 0.03 {
		t.Fatalf("false positive rate %.4f too high", rate)
	}
}

func TestEncodeDecode(t *testing.T) {
	f := New(100, 0.01)
	for i := 0; i < 100; i++ {
		f.Add(key(i))
	}
	g, err := Decode(f.Encode())
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 100; i++ {
		if !g.MayContain(key(i)) {
			t.Fatalf("decoded filter lost key %d", i)
		}
	}
	if g.SizeBytes() != f.SizeBytes() {
		t.Fatalf("size %d != %d", g.SizeBytes(), f.SizeBytes())
	}
}

func TestDecodeRejectsGarbage(t *testing.T) {
	for _, in := range [][]byte{nil, {1}, {0, 0, 0}, {1, 2, 99}} {
		if _, err := Decode(in); err == nil {
			t.Fatalf("Decode(%v) succeeded", in)
		}
	}
}

func TestNewClampsArguments(t *testing.T) {
	f := New(0, -1)
	f.Add([]byte("a"))
	if !f.MayContain([]byte("a")) {
		t.Fatal("clamped filter lost key")
	}
}
