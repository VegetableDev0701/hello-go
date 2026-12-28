package codec

import (
	"bytes"
	"errors"
	"math"
	"testing"
)

func TestUvarintRoundTrip(t *testing.T) {
	for _, v := range []uint64{0, 1, 127, 128, 300, 1 << 32, math.MaxUint64} {
		buf := AppendUvarint(nil, v)
		got, n, err := Uvarint(buf)
		if err != nil || got != v || n != len(buf) {
			t.Fatalf("v=%d: got %d n=%d err=%v", v, got, n, err)
		}
	}
}

func TestUvarintErrors(t *testing.T) {
	if _, _, err := Uvarint(nil); !errors.Is(err, ErrShort) {
		t.Fatalf("empty: err = %v", err)
	}
	if _, _, err := Uvarint([]byte{0x80}); !errors.Is(err, ErrShort) {
		t.Fatalf("truncated: err = %v", err)
	}
	over := bytes.Repeat([]byte{0xff}, 11)
	if _, _, err := Uvarint(over); !errors.Is(err, ErrOverflow) {
		t.Fatalf("overflow: err = %v", err)
	}
}

func TestBytesRoundTrip(t *testing.T) {
	for _, b := range [][]byte{nil, {}, []byte("a"), bytes.Repeat([]byte("xyz"), 1000)} {
		enc := AppendBytes(nil, b)
		got, n, err := Bytes(enc)
		if err != nil || n != len(enc) || !bytes.Equal(got, b) {
			t.Fatalf("len=%d: got %d bytes n=%d err=%v", len(b), len(got), n, err)
		}
	}
}

func TestBytesTruncated(t *testing.T) {
	enc := AppendBytes(nil, []byte("hello"))
	if _, _, err := Bytes(enc[:len(enc)-1]); !errors.Is(err, ErrShort) {
		t.Fatalf("err = %v, want ErrShort", err)
	}
}

func TestFixedWidth(t *testing.T) {
	buf := AppendUint32(nil, 0xdeadbeef)
	buf = AppendUint64(buf, 0x0102030405060708)
	r := NewReader(buf)
	if v := r.Uint32(); v != 0xdeadbeef {
		t.Fatalf("uint32 = %#x", v)
	}
	if v := r.Uint64(); v != 0x0102030405060708 {
		t.Fatalf("uint64 = %#x", v)
	}
	if r.Err() != nil || r.Len() != 0 {
		t.Fatalf("err=%v len=%d", r.Err(), r.Len())
	}
}

func TestReaderStickyError(t *testing.T) {
	r := NewReader([]byte{0x05})
	_ = r.Bytes() // claims 5 bytes, has none
	if r.Err() == nil {
		t.Fatal("expected error")
	}
	first := r.Err()
	_ = r.Uint64()
	_ = r.Byte()
	if r.Err() != first {
		t.Fatalf("error changed: %v -> %v", first, r.Err())
	}
}

func TestReaderMixed(t *testing.T) {
	var buf []byte
	buf = AppendUvarint(buf, 42)
	buf = AppendBytes(buf, []byte("key"))
	buf = append(buf, 7)
	r := NewReader(buf)
	if r.Uvarint() != 42 || string(r.Bytes()) != "key" || r.Byte() != 7 || r.Err() != nil {
		t.Fatalf("mixed decode failed: %v", r.Err())
	}
}
