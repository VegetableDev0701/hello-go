// Package sstable implements immutable sorted string tables: sorted data
// blocks, an index, a bloom filter and a fixed-size footer.
//
//	[data block]...[index block][bloom block][footer]
//
// Every block ends with a 4-byte masked CRC-32C of its contents. The footer is
// 48 bytes: index offset and length, bloom offset and length, entry count and
// a magic number, all little-endian uint64.
package sstable

import (
	"errors"

	"github.com/VegetableDev0701/hello-go/internal/checksum"
	"github.com/VegetableDev0701/hello-go/internal/codec"
	"github.com/VegetableDev0701/hello-go/internal/kv"
)

const (
	footerSize   = 48
	magic        = 0x6b76737461626c65 // "kvstable"
	blockTrailer = 4
	flagPut      = 0
	flagDelete   = 1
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

// sealBlock appends the checksum trailer to a block's contents.
func sealBlock(block []byte) []byte {
	return codec.AppendUint32(block, checksum.Mask(checksum.Sum(block)))
}

// openBlock verifies and strips the checksum trailer.
func openBlock(raw []byte) ([]byte, error) {
	if len(raw) < blockTrailer {
		return nil, errShortBuffer
	}
	body := raw[:len(raw)-blockTrailer]
	want, _ := codec.Uint32(raw[len(raw)-blockTrailer:])
	if checksum.Unmask(want) != checksum.Sum(body) {
		return nil, errBlockCRC
	}
	return body, nil
}
