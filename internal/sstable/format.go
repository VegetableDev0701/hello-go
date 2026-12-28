// Package sstable implements immutable sorted string tables: sorted data
// blocks, an index, a bloom filter and a fixed-size footer.
//
//	[data block]...[index block][bloom block][footer]
//
// Every block ends with a one-byte compression type and a 4-byte masked CRC-32C
// covering the stored payload and that type byte. Data blocks may be LZ
// compressed; the index and bloom blocks never are. The footer is 48 bytes:
// index offset and length, bloom offset and length, entry count and a magic
// number, all little-endian uint64.
package sstable

import (
	"errors"
	"fmt"

	"github.com/VegetableDev0701/hello-go/internal/checksum"
	"github.com/VegetableDev0701/hello-go/internal/codec"
	"github.com/VegetableDev0701/hello-go/internal/kv"
	"github.com/VegetableDev0701/hello-go/internal/lz"
)

const (
	footerSize   = 48
	magic        = 0x6b76737461626c32 // "kvstabl2": version 2 added block compression
	blockTrailer = 5                  // compression type byte + 4-byte checksum
	flagPut      = 0
	flagDelete   = 1

	// maxBlockSize bounds what a compressed block may expand to.
	maxBlockSize = 16 << 20
)

// Compression selects how data blocks are stored.
type Compression byte

// Compression types. The values are stored in each block's trailer.
const (
	CompressNone Compression = 0
	CompressLZ   Compression = 1
)

// Errors returned by readers and writers.
var (
	ErrCorrupt     = errors.New("sstable: corrupt table")
	ErrOutOfOrder  = errors.New("sstable: keys must be added in strictly increasing order")
	ErrWriterDone  = errors.New("sstable: writer already finished")
	ErrEmptyKey    = errors.New("sstable: empty key")
	errBlockCRC    = errors.New("sstable: block checksum mismatch")
	errShortBuffer = errors.New("sstable: truncated block")
)

type indexEntry struct {
	lastKey []byte
	offset  uint64
	size    uint64 // bytes on disk, trailer included
}

func appendEntry(dst []byte, e kv.Entry) []byte {
	flag := byte(flagPut)
	if e.Tombstone {
		flag = flagDelete
	}
	dst = append(dst, flag)
	dst = codec.AppendBytes(dst, e.Key)
	return codec.AppendBytes(dst, e.Value)
}

func decodeBlock(block []byte) ([]kv.Entry, error) {
	r := codec.NewReader(block)
	var out []kv.Entry
	for r.Len() > 0 {
		flag := r.Byte()
		key := r.Bytes()
		val := r.Bytes()
		if r.Err() != nil {
			return nil, ErrCorrupt
		}
		if flag > flagDelete {
			return nil, ErrCorrupt
		}
		out = append(out, kv.Entry{Key: key, Value: val, Tombstone: flag == flagDelete})
	}
	return out, nil
}

// sealBlock appends the compression byte and checksum to a block's payload.
func sealBlock(payload []byte, c Compression) []byte {
	payload = append(payload, byte(c))
	return codec.AppendUint32(payload, checksum.Mask(checksum.Sum(payload)))
}

// compressBlock returns the payload to store and its type. A block is stored
// compressed only when that saves at least an eighth of its size.
func compressBlock(body []byte, want Compression) ([]byte, Compression) {
	if want != CompressLZ || len(body) < 64 {
		return body, CompressNone
	}
	if c := lz.Compress(body); len(c) < len(body)-len(body)/8 {
		return c, CompressLZ
	}
	return body, CompressNone
}

// openBlock verifies the checksum, strips the trailer and decompresses.
func openBlock(raw []byte) ([]byte, error) {
	if len(raw) < blockTrailer {
		return nil, errShortBuffer
	}
	covered := raw[:len(raw)-4]
	want, _ := codec.Uint32(raw[len(raw)-4:])
	if checksum.Unmask(want) != checksum.Sum(covered) {
		return nil, errBlockCRC
	}
	payload, ctype := covered[:len(covered)-1], Compression(covered[len(covered)-1])
	switch ctype {
	case CompressNone:
		return payload, nil
	case CompressLZ:
		if n, err := lz.UncompressedLen(payload); err != nil || n > maxBlockSize {
			return nil, fmt.Errorf("%w: implausible block size", ErrCorrupt)
		}
		body, err := lz.Decompress(payload)
		if err != nil {
			return nil, fmt.Errorf("%w: %v", ErrCorrupt, err)
		}
		return body, nil
	}
	return nil, fmt.Errorf("%w: unknown compression type %d", ErrCorrupt, ctype)
}
