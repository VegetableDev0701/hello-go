package sstable

import (
	"bufio"
	"bytes"
	"os"

	"github.com/VegetableDev0701/hello-go/internal/bloom"
	"github.com/VegetableDev0701/hello-go/internal/codec"
	"github.com/VegetableDev0701/hello-go/internal/kv"
)

// WriterOptions tune table construction.
type WriterOptions struct {
	// BlockSize is the target uncompressed size of a data block. Default 4 KiB.
	BlockSize int
	// ExpectedKeys sizes the bloom filter. Default 1024.
	ExpectedKeys int
	// BloomFPRate is the target false positive rate. Default 0.01.
	BloomFPRate float64
	// Compression applies to data blocks. The zero value stores them as is.
	Compression Compression
}

func (o *WriterOptions) fill() {
	if o.BlockSize <= 0 {
		o.BlockSize = 4 << 10
	}
	if o.ExpectedKeys <= 0 {
		o.ExpectedKeys = 1024
	}
	if o.BloomFPRate <= 0 {
		o.BloomFPRate = 0.01
	}
}

// Writer builds a table file. Entries must arrive in strictly increasing key
// order.
type Writer struct {
	f        *os.File
	bw       *bufio.Writer
	opts     WriterOptions
	offset   uint64
	block    []byte
	index    []indexEntry
	filter   *bloom.Filter
	smallest []byte
	lastKey  []byte
	count    uint64
	done     bool
	err      error
}

// NewWriter creates path (failing if it exists) and returns a Writer.
func NewWriter(path string, opts WriterOptions) (*Writer, error) {
	opts.fill()
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		return nil, err
	}
	return &Writer{
		f:      f,
		bw:     bufio.NewWriterSize(f, 64<<10),
		opts:   opts,
		filter: bloom.New(opts.ExpectedKeys, opts.BloomFPRate),
	}, nil
}

// Add appends an entry.
func (w *Writer) Add(e kv.Entry) error {
	if w.done {
		return ErrWriterDone
	}
	if w.err != nil {
		return w.err
	}
	if len(e.Key) == 0 {
		return ErrEmptyKey
	}
	if w.lastKey != nil && bytes.Compare(e.Key, w.lastKey) <= 0 {
		return ErrOutOfOrder
	}
	if w.smallest == nil {
		w.smallest = append([]byte(nil), e.Key...)
	}
	w.block = appendEntry(w.block, e)
	w.filter.Add(e.Key)
	w.lastKey = append(w.lastKey[:0], e.Key...)
	w.count++
	if len(w.block) >= w.opts.BlockSize {
		return w.flushBlock()
	}
	return nil
}

func (w *Writer) writeRaw(b []byte) error {
	if _, err := w.bw.Write(b); err != nil {
		w.err = err
		return err
	}
	w.offset += uint64(len(b))
	return nil
}

func (w *Writer) flushBlock() error {
	if len(w.block) == 0 {
		return nil
	}
	payload, ctype := compressBlock(w.block, w.opts.Compression)
	sealed := sealBlock(append([]byte(nil), payload...), ctype)
	w.index = append(w.index, indexEntry{
		lastKey: append([]byte(nil), w.lastKey...),
		offset:  w.offset,
		size:    uint64(len(sealed)),
	})
	w.block = w.block[:0]
	return w.writeRaw(sealed)
}

// EntryCount returns the number of entries added so far.
func (w *Writer) EntryCount() uint64 { return w.count }

// EstimatedSize returns the bytes written plus the pending block.
func (w *Writer) EstimatedSize() uint64 { return w.offset + uint64(len(w.block)) }

// Finish writes the index, filter and footer, syncs and closes the file.
func (w *Writer) Finish() error {
	if w.done {
		return ErrWriterDone
	}
	w.done = true
	if w.err != nil {
		w.f.Close()
		return w.err
	}
	if err := w.flushBlock(); err != nil {
		w.f.Close()
		return err
	}

	var idx []byte
	idx = codec.AppendBytes(idx, w.smallest)
	idx = codec.AppendBytes(idx, w.lastKey)
	idx = codec.AppendUvarint(idx, uint64(len(w.index)))
	for _, e := range w.index {
		idx = codec.AppendBytes(idx, e.lastKey)
		idx = codec.AppendUvarint(idx, e.offset)
		idx = codec.AppendUvarint(idx, e.size)
	}
	idx = sealBlock(idx, CompressNone)
	indexOff, indexLen := w.offset, uint64(len(idx))
	if err := w.writeRaw(idx); err != nil {
		w.f.Close()
		return err
	}

	bl := sealBlock(w.filter.Encode(), CompressNone)
	bloomOff, bloomLen := w.offset, uint64(len(bl))
	if err := w.writeRaw(bl); err != nil {
		w.f.Close()
		return err
	}

	var footer []byte
	for _, v := range []uint64{indexOff, indexLen, bloomOff, bloomLen, w.count, magic} {
		footer = codec.AppendUint64(footer, v)
	}
	if err := w.writeRaw(footer); err != nil {
		w.f.Close()
		return err
	}
	if err := w.bw.Flush(); err != nil {
		w.f.Close()
		return err
	}
	if err := w.f.Sync(); err != nil {
		w.f.Close()
		return err
	}
	return w.f.Close()
}

// Abort discards a partially written table.
func (w *Writer) Abort() {
	if !w.done {
		w.done = true
		w.f.Close()
	}
	os.Remove(w.f.Name())
}
