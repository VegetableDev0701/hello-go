package lz

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math/rand"
	"runtime"
	"strings"
	"testing"
)

func roundTrip(t *testing.T, name string, in []byte) []byte {
	t.Helper()
	c := Compress(in)
	if len(c) > MaxCompressedSize(len(in)) {
		t.Fatalf("%s: compressed %d bytes to %d, above the documented bound %d", name, len(in), len(c), MaxCompressedSize(len(in)))
	}
	out, err := Decompress(c)
	if err != nil {
		t.Fatalf("%s: Decompress: %v", name, err)
	}
	if !bytes.Equal(out, in) {
		t.Fatalf("%s: round trip mismatch (%d bytes in, %d out)", name, len(in), len(out))
	}
	return c
}

func TestEmptyAndTinyInputs(t *testing.T) {
	roundTrip(t, "empty", nil)
	for n := 1; n < 40; n++ {
		roundTrip(t, fmt.Sprint("len", n), bytes.Repeat([]byte{'a'}, n))
		in := make([]byte, n)
		for i := range in {
			in[i] = byte(i * 7)
		}
		roundTrip(t, fmt.Sprint("distinct", n), in)
	}
}

func TestRepetitiveDataShrinks(t *testing.T) {
	cases := map[string][]byte{
		"zeros":      make([]byte, 100_000),
		"one byte":   bytes.Repeat([]byte("x"), 100_000),
		"short loop": bytes.Repeat([]byte("abc"), 40_000),
		"text":       []byte(strings.Repeat("the quick brown fox jumps over the lazy dog. ", 2000)),
		"records":    []byte(strings.Repeat(`{"id":12345,"name":"example","tags":["a","b","c"],"active":true}`+"\n", 1500)),
	}
	for name, in := range cases {
		c := roundTrip(t, name, in)
		if ratio := float64(len(c)) / float64(len(in)); ratio > 0.1 {
			t.Errorf("%s: compressed to %.1f%% of the original, expected under 10%%", name, ratio*100)
		}
	}
}

func TestIncompressibleDataBarelyGrows(t *testing.T) {
	rnd := rand.New(rand.NewSource(1))
	in := make([]byte, 64<<10)
	rnd.Read(in)
	c := roundTrip(t, "random", in)
	if len(c) > len(in)+len(in)/100+16 {
		t.Fatalf("random data grew from %d to %d bytes", len(in), len(c))
	}
}

func TestRandomStructuredInputs(t *testing.T) {
	rnd := rand.New(rand.NewSource(7))
	for round := 0; round < 400; round++ {
		n := rnd.Intn(5000)
		in := make([]byte, 0, n)
		// A mix of fresh random runs and copies of earlier output.
		for len(in) < n {
			if len(in) > 8 && rnd.Intn(3) > 0 {
				start := rnd.Intn(len(in))
				l := 1 + rnd.Intn(min(300, len(in)-start))
				in = append(in, in[start:start+l]...)
			} else {
				run := make([]byte, 1+rnd.Intn(40))
				for i := range run {
					run[i] = byte(rnd.Intn(1 + rnd.Intn(255)))
				}
				in = append(in, run...)
			}
		}
		roundTrip(t, fmt.Sprint("round", round), in[:min(n, len(in))])
	}
}

func TestLongLiteralAndMatchLengths(t *testing.T) {
	// Lengths that need several extension bytes (>= 15+255*k).
	rnd := rand.New(rand.NewSource(3))
	lit := make([]byte, 1000)
	rnd.Read(lit)
	in := append(append([]byte(nil), lit...), bytes.Repeat([]byte{'z'}, 5000)...)
	in = append(in, lit...)
	roundTrip(t, "long runs", in)
}

func TestOffsetsAtTheWindowLimit(t *testing.T) {
	rnd := rand.New(rand.NewSource(5))
	block := make([]byte, 300)
	rnd.Read(block)
	// Zero filler keeps the hash table quiet (one slot), so the block's entries
	// survive to be matched.
	zeros := func(n int) []byte { return make([]byte, n) }

	// The second copy of block starts exactly maxOffset bytes after the first:
	// the farthest back a match may reach.
	atLimit := append(append(append([]byte(nil), block...), zeros(maxOffset-len(block))...), block...)
	c := roundTrip(t, "match at the window limit", atLimit)
	if len(c) > 1000 {
		t.Errorf("the match at the limit was not used: %d -> %d bytes", len(atLimit), len(c))
	}
	// One byte farther and the 16-bit offset cannot express it: no match, and
	// the data must still round trip.
	beyond := append(append(append([]byte(nil), block...), zeros(maxOffset+1-len(block))...), block...)
	c = roundTrip(t, "match beyond the window", beyond)
	if len(c) < len(block)*2 {
		t.Errorf("a match beyond the 16-bit offset was encoded (%d -> %d bytes)", len(beyond), len(c))
	}
}

func TestDecoderAllocationIsBoundedByTheInput(t *testing.T) {
	// A header claiming 200 MiB with a 6-byte body.
	evil := binary.AppendUvarint(nil, 200<<20)
	evil = append(evil, 0x10, 'a', 1, 0, 0, 0)
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	for i := 0; i < 50; i++ {
		_, _ = Decompress(evil)
	}
	runtime.ReadMemStats(&after)
	if grown := after.TotalAlloc - before.TotalAlloc; grown > 8<<20 {
		t.Fatalf("50 hostile decodes allocated %d MiB: the declared size drives the allocation", grown>>20)
	}
}

func TestUncompressedLen(t *testing.T) {
	c := Compress(bytes.Repeat([]byte("q"), 1234))
	if n, err := UncompressedLen(c); err != nil || n != 1234 {
		t.Fatalf("UncompressedLen = %d, %v", n, err)
	}
	if _, err := UncompressedLen(nil); err == nil {
		t.Fatal("empty header accepted")
	}
	huge := binary.AppendUvarint(nil, MaxDecompressedSize+1)
	if _, err := UncompressedLen(huge); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("oversized header: %v", err)
	}
}

func TestDecompressionBombIsRefused(t *testing.T) {
	// Claims a gigabyte of output from a handful of bytes.
	evil := binary.AppendUvarint(nil, 1<<30)
	evil = append(evil, 0x0f, 255, 255, 255, 255, 1)
	if _, err := Decompress(evil); err == nil {
		t.Fatal("bomb accepted")
	}
	// A header within the limit but a body that tries to expand past it.
	ok := binary.AppendUvarint(nil, 10)
	ok = append(ok, 0x10, 'a', 1, 0, 0xff, 0xff, 0xff) // match length far beyond 10
	if _, err := Decompress(ok); err == nil {
		t.Fatal("expansion beyond the declared size accepted")
	}
}

func TestMalformedInputsAreRejected(t *testing.T) {
	valid := Compress([]byte(strings.Repeat("hello world ", 200)))
	t.Run("truncations", func(t *testing.T) {
		for i := 0; i < len(valid); i++ {
			if out, err := Decompress(valid[:i]); err == nil && !bytes.Equal(out, []byte(strings.Repeat("hello world ", 200))) {
				t.Fatalf("truncated at %d decoded to different data without an error", i)
			}
		}
	})
	t.Run("handmade", func(t *testing.T) {
		hdr := func(n uint64) []byte { return binary.AppendUvarint(nil, n) }
		cases := map[string][]byte{
			"empty":                      nil,
			"bad varint":                 {0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80},
			"offset zero":                append(hdr(10), 0x10, 'a', 0, 0),
			"offset beyond output":       append(hdr(10), 0x10, 'a', 9, 0),
			"literal run too long":       append(hdr(3), 0x50, 'a'),
			"missing offset":             append(hdr(5), 0x10, 'a', 1),
			"unterminated extension":     append(hdr(300), 0xf0, 255, 255),
			"wrong declared length":      append(hdr(50), 0x30, 'a', 'b', 'c'),
			"output shorter than header": append(hdr(4), 0x20, 'a', 'b'),
		}
		for name, in := range cases {
			if _, err := Decompress(in); err == nil {
				t.Errorf("%s: accepted", name)
			}
		}
	})
}

func TestBitFlipsNeverPanic(t *testing.T) {
	rnd := rand.New(rand.NewSource(11))
	base := Compress([]byte(strings.Repeat("compressible payload 0123456789 ", 300)))
	for i := 0; i < 5000; i++ {
		mut := append([]byte(nil), base...)
		for k := 0; k < 1+rnd.Intn(4); k++ {
			mut[rnd.Intn(len(mut))] ^= byte(1 << rnd.Intn(8))
		}
		out, err := Decompress(mut)
		if err == nil && len(out) > MaxDecompressedSize {
			t.Fatal("output beyond the limit")
		}
	}
}

func TestRandomGarbageNeverPanics(t *testing.T) {
	rnd := rand.New(rand.NewSource(13))
	for i := 0; i < 5000; i++ {
		junk := make([]byte, rnd.Intn(64))
		rnd.Read(junk)
		_, _ = Decompress(junk)
	}
}

func FuzzRoundTrip(f *testing.F) {
	f.Add([]byte(""))
	f.Add([]byte("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"))
	f.Add([]byte("the quick brown fox the quick brown fox the quick brown fox"))
	f.Fuzz(func(t *testing.T, in []byte) {
		out, err := Decompress(Compress(in))
		if err != nil || !bytes.Equal(out, in) {
			t.Fatalf("round trip failed: %v", err)
		}
	})
}

func FuzzDecompress(f *testing.F) {
	f.Add(Compress([]byte("seed data seed data seed data")))
	f.Add([]byte{})
	f.Add([]byte{5, 0x10, 'a', 1, 0})
	f.Fuzz(func(t *testing.T, in []byte) {
		out, err := Decompress(in)
		if err == nil {
			if n, lerr := UncompressedLen(in); lerr != nil || n != len(out) {
				t.Fatalf("declared length %d (%v) does not match output %d", n, lerr, len(out))
			}
		}
	})
}

func BenchmarkCompress(b *testing.B) {
	in := []byte(strings.Repeat(`{"id":12345,"name":"example","tags":["a","b","c"],"active":true}`+"\n", 1000))
	b.SetBytes(int64(len(in)))
	for i := 0; i < b.N; i++ {
		_ = Compress(in)
	}
}

func BenchmarkDecompress(b *testing.B) {
	in := []byte(strings.Repeat(`{"id":12345,"name":"example","tags":["a","b","c"],"active":true}`+"\n", 1000))
	c := Compress(in)
	b.SetBytes(int64(len(in)))
	for i := 0; i < b.N; i++ {
		if _, err := Decompress(c); err != nil {
			b.Fatal(err)
		}
	}
}
