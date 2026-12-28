// Package lz is a small LZ77-family block compressor in the spirit of LZ4: it
// finds repeated byte sequences with a hash table and encodes them as
// (offset, length) matches between literal runs. It trades ratio for speed,
// which suits SSTable blocks and snapshots.
//
// Compressed layout:
//
//	uvarint   uncompressed length
//	sequence* token | [literal length ext] | literals | offset (2 bytes LE) | [match length ext]
//
// The token's high nibble is the literal count and its low nibble is the match
// length minus 4; a nibble of 15 continues in extension bytes (each 255 adds
// 255, the final byte below 255 ends it). The last sequence has no match part.
package lz

import (
	"encoding/binary"
	"errors"
)

const (
	minMatch    = 4
	maxOffset   = 1<<16 - 1
	hashBits    = 14
	hashSize    = 1 << hashBits
	lastLits    = 5 // the final bytes are always literals, which keeps the matcher in bounds
	skipTrigger = 6
)

// MaxDecompressedSize bounds what Decompress will allocate, so a tiny hostile
// input cannot demand gigabytes.
const MaxDecompressedSize = 256 << 20

// Errors from Decompress.
var (
	ErrCorrupt  = errors.New("lz: corrupt input")
	ErrTooLarge = errors.New("lz: decompressed size exceeds the limit")
)

func hash(v uint32) uint32 { return (v * 2654435761) >> (32 - hashBits) }

// MaxCompressedSize returns an upper bound for the output size of Compress.
func MaxCompressedSize(n int) int { return n + n/255 + 16 }

// Compress returns the compressed form of src. Incompressible input grows by
// a few bytes at most; callers that care compare lengths and keep the original.
func Compress(src []byte) []byte {
	dst := make([]byte, 0, MaxCompressedSize(len(src)))
	dst = binary.AppendUvarint(dst, uint64(len(src)))
	if len(src) < minMatch+lastLits+1 {
		return appendLastLiterals(dst, src)
	}

	var table [hashSize]int32 // position+1 of the last occurrence of a 4-byte value
	anchor := 0               // start of the pending literal run
	limit := len(src) - lastLits
	i := 0
	for i+minMatch <= limit {
		seq := binary.LittleEndian.Uint32(src[i:])
		h := hash(seq)
		ref := int(table[h]) - 1
		table[h] = int32(i + 1)
		if ref < 0 || i-ref > maxOffset || binary.LittleEndian.Uint32(src[ref:]) != seq {
			// No match here. Skip faster the longer we go without finding one.
			i += 1 + (i-anchor)>>skipTrigger
			continue
		}
		// Extend the match forward.
		mlen := minMatch
		for i+mlen < limit && src[ref+mlen] == src[i+mlen] {
			mlen++
		}
		// And backward into the pending literals.
		for i > anchor && ref > 0 && src[i-1] == src[ref-1] {
			i--
			ref--
			mlen++
		}
		dst = appendSequence(dst, src[anchor:i], i-ref, mlen)
		i += mlen
		anchor = i
		// Index the end of the match so following data can refer back to it.
		if i-2 >= 0 && i-2+minMatch <= len(src) {
			table[hash(binary.LittleEndian.Uint32(src[i-2:]))] = int32(i - 1)
		}
	}
	return appendLastLiterals(dst, src[anchor:])
}

func appendLen(dst []byte, n int) []byte {
	for n >= 255 {
		dst = append(dst, 255)
		n -= 255
	}
	return append(dst, byte(n))
}

func appendSequence(dst, lits []byte, offset, mlen int) []byte {
	tokenPos := len(dst)
	dst = append(dst, 0)
	token := byte(0)
	if n := len(lits); n >= 15 {
		token = 15 << 4
		dst = appendLen(dst, n-15)
	} else {
		token = byte(n) << 4
	}
	dst = append(dst, lits...)
	dst = append(dst, byte(offset), byte(offset>>8))
	if m := mlen - minMatch; m >= 15 {
		token |= 15
		dst = appendLen(dst, m-15)
	} else {
		token |= byte(m)
	}
	dst[tokenPos] = token
	return dst
}

func appendLastLiterals(dst, lits []byte) []byte {
	if n := len(lits); n >= 15 {
		dst = append(dst, 15<<4)
		dst = appendLen(dst, n-15)
	} else {
		dst = append(dst, byte(n)<<4)
	}
	return append(dst, lits...)
}

// UncompressedLen reads the length header without decompressing.
func UncompressedLen(src []byte) (int, error) {
	n, k := binary.Uvarint(src)
	if k <= 0 {
		return 0, ErrCorrupt
	}
	if n > MaxDecompressedSize {
		return 0, ErrTooLarge
	}
	return int(n), nil
}

// Decompress reverses Compress. It validates every length and offset, so
// malformed or malicious input yields an error, never a panic or an
// out-of-bounds read, and the output never exceeds the declared length.
func Decompress(src []byte) ([]byte, error) {
	total, err := UncompressedLen(src)
	if err != nil {
		return nil, err
	}
	_, k := binary.Uvarint(src)
	src = src[k:]
	// Never trust the declared size for the allocation: one input byte can
	// expand to at most 255 output bytes, so a hostile header cannot make us
	// allocate more than that multiple of the real input.
	out := make([]byte, 0, min(total, len(src)*255))
	for len(src) > 0 {
		token := src[0]
		src = src[1:]

		litLen := int(token >> 4)
		if litLen == 15 {
			var ext int
			ext, src, err = readLen(src)
			if err != nil {
				return nil, err
			}
			litLen += ext
		}
		if litLen > len(src) || len(out)+litLen > total {
			return nil, ErrCorrupt
		}
		out = append(out, src[:litLen]...)
		src = src[litLen:]
		if len(src) == 0 {
			break // the final sequence has no match
		}
		if len(src) < 2 {
			return nil, ErrCorrupt
		}
		offset := int(src[0]) | int(src[1])<<8
		src = src[2:]
		matchLen := int(token&15) + minMatch
		if token&15 == 15 {
			var ext int
			ext, src, err = readLen(src)
			if err != nil {
				return nil, err
			}
			matchLen += ext
		}
		if offset == 0 || offset > len(out) || len(out)+matchLen > total {
			return nil, ErrCorrupt
		}
		// Matches may overlap their own output (run-length style), so copy
		// byte by byte from the start of the match.
		start := len(out) - offset
		for j := 0; j < matchLen; j++ {
			out = append(out, out[start+j])
		}
	}
	if len(out) != total {
		return nil, ErrCorrupt
	}
	return out, nil
}

// readLen reads a length extension: bytes of 255 add up until a smaller byte.
func readLen(src []byte) (int, []byte, error) {
	n := 0
	for {
		if len(src) == 0 {
			return 0, nil, ErrCorrupt
		}
		b := src[0]
		src = src[1:]
		n += int(b)
		if n > MaxDecompressedSize {
			return 0, nil, ErrTooLarge
		}
		if b != 255 {
			return n, src, nil
		}
	}
}
