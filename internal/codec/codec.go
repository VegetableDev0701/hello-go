// Package codec provides the small binary encoding helpers shared by the
// write-ahead log, the sstable format and the Raft RPC layer.
package codec

import (
	"encoding/binary"
	"errors"
)

// ErrShort is returned when a buffer ends before a value is complete.
var ErrShort = errors.New("codec: buffer too short")

// ErrOverflow is returned when a varint does not fit in 64 bits.
var ErrOverflow = errors.New("codec: varint overflows 64 bits")

// AppendUvarint appends the varint encoding of v to dst.
func AppendUvarint(dst []byte, v uint64) []byte {
	return binary.AppendUvarint(dst, v)
}

// Uvarint decodes a varint from src and returns it with the bytes consumed.
func Uvarint(src []byte) (uint64, int, error) {
	v, n := binary.Uvarint(src)
	switch {
	case n == 0:
		return 0, 0, ErrShort
	case n < 0:
		return 0, 0, ErrOverflow
	}
	return v, n, nil
}

// AppendBytes appends a length-prefixed byte slice.
func AppendBytes(dst, b []byte) []byte {
	dst = AppendUvarint(dst, uint64(len(b)))
	return append(dst, b...)
}

// Bytes decodes a length-prefixed byte slice. The result aliases src.
func Bytes(src []byte) ([]byte, int, error) {
	l, n, err := Uvarint(src)
	if err != nil {
		return nil, 0, err
	}
	if uint64(len(src)-n) < l {
		return nil, 0, ErrShort
	}
	end := n + int(l)
	return src[n:end:end], end, nil
}

// AppendUint32 appends v in little-endian order.
func AppendUint32(dst []byte, v uint32) []byte {
	return binary.LittleEndian.AppendUint32(dst, v)
}

// Uint32 reads a little-endian uint32.
func Uint32(src []byte) (uint32, error) {
	if len(src) < 4 {
		return 0, ErrShort
	}
	return binary.LittleEndian.Uint32(src), nil
}

// AppendUint64 appends v in little-endian order.
func AppendUint64(dst []byte, v uint64) []byte {
	return binary.LittleEndian.AppendUint64(dst, v)
}

// Uint64 reads a little-endian uint64.
func Uint64(src []byte) (uint64, error) {
	if len(src) < 8 {
		return 0, ErrShort
	}
	return binary.LittleEndian.Uint64(src), nil
}

// Reader is a cursor over a byte slice that remembers the first error, so
// decoders can read several fields and check once at the end.
type Reader struct {
	buf []byte
	err error
}

// NewReader returns a Reader over buf.
func NewReader(buf []byte) *Reader { return &Reader{buf: buf} }

// Err returns the first decoding error, if any.
func (r *Reader) Err() error { return r.err }

// Len returns the number of unread bytes.
func (r *Reader) Len() int { return len(r.buf) }

// Rest returns the unread bytes without consuming them.
func (r *Reader) Rest() []byte { return r.buf }

func (r *Reader) fail(err error) {
	if r.err == nil {
		r.err = err
	}
	r.buf = nil
}

// Uvarint reads a varint.
func (r *Reader) Uvarint() uint64 {
	if r.err != nil {
		return 0
	}
	v, n, err := Uvarint(r.buf)
	if err != nil {
		r.fail(err)
		return 0
	}
	r.buf = r.buf[n:]
	return v
}

// Bytes reads a length-prefixed slice.
func (r *Reader) Bytes() []byte {
	if r.err != nil {
		return nil
	}
	b, n, err := Bytes(r.buf)
	if err != nil {
		r.fail(err)
		return nil
	}
	r.buf = r.buf[n:]
	return b
}

// Uint32 reads a little-endian uint32.
func (r *Reader) Uint32() uint32 {
	if r.err != nil {
		return 0
	}
	v, err := Uint32(r.buf)
	if err != nil {
		r.fail(err)
		return 0
	}
	r.buf = r.buf[4:]
	return v
}

// Uint64 reads a little-endian uint64.
func (r *Reader) Uint64() uint64 {
	if r.err != nil {
		return 0
	}
	v, err := Uint64(r.buf)
	if err != nil {
		r.fail(err)
		return 0
	}
	r.buf = r.buf[8:]
	return v
}

// Byte reads a single byte.
func (r *Reader) Byte() byte {
	if r.err != nil {
		return 0
	}
	if len(r.buf) < 1 {
		r.fail(ErrShort)
		return 0
	}
	b := r.buf[0]
	r.buf = r.buf[1:]
	return b
}
