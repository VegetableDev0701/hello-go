package sstable

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"testing"

	"github.com/VegetableDev0701/hello-go/internal/codec"
	"github.com/VegetableDev0701/hello-go/internal/kv"
	"github.com/VegetableDev0701/hello-go/internal/lz"
)

func buildWith(t *testing.T, n int, c Compression, value func(i int) []byte) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "c.sst")
	w, err := NewWriter(path, WriterOptions{BlockSize: 4096, ExpectedKeys: n, Compression: c})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < n; i++ {
		if err := w.Add(kv.Entry{Key: []byte(fmt.Sprintf("key-%06d", i)), Value: value(i)}); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Finish(); err != nil {
		t.Fatal(err)
	}
	return path
}

func fileSize(t *testing.T, path string) int64 {
	t.Helper()
	st, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	return st.Size()
}

func textValue(i int) []byte {
	return []byte(fmt.Sprintf(`{"user":%d,"status":"active","region":"eu-west-1","tags":["alpha","beta","gamma"]}`, i%50))
}

func TestCompressionShrinksCompressibleData(t *testing.T) {
	const n = 4000
	plain := buildWith(t, n, CompressNone, textValue)
	packed := buildWith(t, n, CompressLZ, textValue)
	ps, cs := fileSize(t, plain), fileSize(t, packed)
	if cs > ps/2 {
		t.Fatalf("compressed file is %d bytes against %d uncompressed: expected under half", cs, ps)
	}
	r, err := Open(packed)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	for i := 0; i < n; i += 7 {
		v, found, _, err := r.Get([]byte(fmt.Sprintf("key-%06d", i)))
		if err != nil || !found || !bytes.Equal(v, textValue(i)) {
			t.Fatalf("key %d after compression: %q found=%v err=%v", i, v, found, err)
		}
	}
	it := r.NewIterator(nil)
	count := 0
	for it.Next() {
		if !bytes.Equal(it.Entry().Value, textValue(count)) {
			t.Fatalf("scan entry %d differs", count)
		}
		count++
	}
	if it.Err() != nil || count != n {
		t.Fatalf("scanned %d, err %v", count, it.Err())
	}
}

func TestIncompressibleBlocksAreStoredRaw(t *testing.T) {
	rnd := rand.New(rand.NewSource(1))
	random := func(i int) []byte {
		b := make([]byte, 200)
		rnd.Read(b)
		return b
	}
	plain := buildWith(t, 500, CompressNone, random)
	rnd = rand.New(rand.NewSource(1))
	packed := buildWith(t, 500, CompressLZ, random)
	if fileSize(t, packed) != fileSize(t, plain) {
		t.Fatalf("incompressible data changed size: %d vs %d (blocks should fall back to raw)", fileSize(t, packed), fileSize(t, plain))
	}
}

func TestMixedBlocksRoundTrip(t *testing.T) {
	rnd := rand.New(rand.NewSource(2))
	mixed := func(i int) []byte {
		if (i/60)%2 == 0 {
			return textValue(i)
		}
		b := make([]byte, 100)
		rnd.Read(b)
		return b
	}
	path := buildWith(t, 1500, CompressLZ, mixed)
	r, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	it := r.NewIterator(nil)
	n := 0
	for it.Next() {
		n++
	}
	if it.Err() != nil || n != 1500 {
		t.Fatalf("scanned %d, err %v", n, it.Err())
	}
}

func TestCompressedBlockCorruptionIsDetected(t *testing.T) {
	path := buildWith(t, 600, CompressLZ, textValue)
	data, _ := os.ReadFile(path)
	data[20] ^= 0xff
	_ = os.WriteFile(path, data, 0o644)
	r, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	if _, _, _, err := r.Get([]byte("key-000000")); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("err = %v, want ErrCorrupt", err)
	}
}

// A block whose checksum is valid but whose compressed payload is malicious
// must produce an error, never a panic or a huge allocation.
func TestValidChecksumButHostilePayload(t *testing.T) {
	hostile := map[string][]byte{
		"garbage":           {0x13, 0x37, 0xff, 0xff, 0xff},
		"offset past start": append(codec.AppendUvarint(nil, 100), 0x10, 'a', 9, 0),
		"absurd size":       append(codec.AppendUvarint(nil, 1<<40), 0x00),
		"over block limit":  append(codec.AppendUvarint(nil, maxBlockSize+1), 0x00),
	}
	for name, payload := range hostile {
		raw := sealBlock(append([]byte(nil), payload...), CompressLZ)
		if _, err := openBlock(raw); !errors.Is(err, ErrCorrupt) {
			t.Errorf("%s: err = %v, want ErrCorrupt", name, err)
		}
	}
	if _, err := openBlock(sealBlock([]byte("data"), Compression(9))); !errors.Is(err, ErrCorrupt) {
		t.Errorf("unknown compression type: %v", err)
	}
	// A well-formed LZ payload still opens.
	good := lz.Compress(bytes.Repeat([]byte("abc"), 100))
	if body, err := openBlock(sealBlock(append([]byte(nil), good...), CompressLZ)); err != nil || len(body) != 300 {
		t.Errorf("valid payload: %d bytes, %v", len(body), err)
	}
}

func TestCompressBlockSkipsTinyAndMarginalBlocks(t *testing.T) {
	if _, c := compressBlock([]byte("short"), CompressLZ); c != CompressNone {
		t.Fatal("a tiny block was compressed")
	}
	rnd := rand.New(rand.NewSource(9))
	noise := make([]byte, 4096)
	rnd.Read(noise)
	if _, c := compressBlock(noise, CompressLZ); c != CompressNone {
		t.Fatal("random data was stored compressed")
	}
	if _, c := compressBlock(bytes.Repeat([]byte("x"), 4096), CompressNone); c != CompressNone {
		t.Fatal("compression requested off but applied")
	}
	if p, c := compressBlock(bytes.Repeat([]byte("x"), 4096), CompressLZ); c != CompressLZ || len(p) > 100 {
		t.Fatalf("a uniform block should compress hard: %d bytes, type %d", len(p), c)
	}
}
