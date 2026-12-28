package codec

import (
	"bytes"
	"testing"
)

// FuzzReader feeds arbitrary bytes to every Reader method: none may panic, the
// first error must stick, and a failed reader consumes nothing more.
func FuzzReader(f *testing.F) {
	f.Add([]byte{})
	f.Add(AppendBytes(AppendUvarint(nil, 7), []byte("hello")))
	f.Add([]byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01})
	f.Fuzz(func(t *testing.T, data []byte) {
		r := NewReader(data)
		for i := 0; i < 20 && r.Len() > 0; i++ {
			switch data[i%len(data)] % 5 {
			case 0:
				_ = r.Uvarint()
			case 1:
				_ = r.Bytes()
			case 2:
				_ = r.Uint32()
			case 3:
				_ = r.Uint64()
			case 4:
				_ = r.Byte()
			}
		}
		if err := r.Err(); err != nil {
			first := r.Err()
			_ = r.Uvarint()
			_ = r.Bytes()
			if r.Err() != first || r.Len() != 0 {
				t.Fatalf("a failed reader changed state: %v then %v, %d bytes left", first, r.Err(), r.Len())
			}
		}
	})
}

// FuzzBytesRoundTrip checks the encoder/decoder pair on arbitrary payloads.
func FuzzBytesRoundTrip(f *testing.F) {
	f.Add([]byte("a"), uint64(300))
	f.Add([]byte{}, uint64(0))
	f.Fuzz(func(t *testing.T, payload []byte, n uint64) {
		enc := AppendBytes(AppendUvarint(nil, n), payload)
		r := NewReader(enc)
		gotN, gotP := r.Uvarint(), r.Bytes()
		if r.Err() != nil || r.Len() != 0 || gotN != n || !bytes.Equal(gotP, payload) {
			t.Fatalf("round trip: n=%d/%d payload=%q/%q err=%v", gotN, n, gotP, payload, r.Err())
		}
	})
}
