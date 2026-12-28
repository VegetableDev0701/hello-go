package lsm

import (
	"errors"
	"fmt"

	"github.com/VegetableDev0701/hello-go/internal/codec"
)

const (
	opPut    = 1
	opDelete = 2
)

type batchOp struct {
	kind  byte
	key   []byte
	value []byte
}

// Batch groups writes that are applied atomically and logged as one record.
type Batch struct {
	ops  []batchOp
	size int
}

// Put adds a write to the batch.
func (b *Batch) Put(key, value []byte) {
	b.ops = append(b.ops, batchOp{kind: opPut, key: append([]byte(nil), key...), value: append([]byte(nil), value...)})
	b.size += len(key) + len(value)
}

// Delete adds a deletion to the batch.
func (b *Batch) Delete(key []byte) {
	b.ops = append(b.ops, batchOp{kind: opDelete, key: append([]byte(nil), key...)})
	b.size += len(key)
}

// Len returns the number of operations.
func (b *Batch) Len() int { return len(b.ops) }

// Reset empties the batch for reuse.
func (b *Batch) Reset() { b.ops, b.size = b.ops[:0], 0 }

func (b *Batch) validate() error {
	for _, op := range b.ops {
		if len(op.key) == 0 {
			return ErrEmptyKey
		}
		if len(op.key) > MaxKeySize {
			return ErrKeyTooLarge
		}
		if len(op.value) > MaxValueSize {
			return ErrValueTooLarge
		}
	}
	return nil
}

func (b *Batch) encode() []byte {
	out := codec.AppendUvarint(make([]byte, 0, b.size+len(b.ops)*8+8), uint64(len(b.ops)))
	for _, op := range b.ops {
		out = append(out, op.kind)
		out = codec.AppendBytes(out, op.key)
		if op.kind == opPut {
			out = codec.AppendBytes(out, op.value)
		}
	}
	return out
}

var errBadBatch = errors.New("lsm: corrupt batch record")

func decodeBatch(data []byte) (*Batch, error) {
	r := codec.NewReader(data)
	n := r.Uvarint()
	if r.Err() != nil || n > uint64(len(data)) {
		return nil, errBadBatch
	}
	b := &Batch{}
	for i := uint64(0); i < n; i++ {
		kind := r.Byte()
		key := r.Bytes()
		switch kind {
		case opPut:
			b.Put(key, r.Bytes())
		case opDelete:
			b.Delete(key)
		default:
			return nil, fmt.Errorf("%w: op kind %d", errBadBatch, kind)
		}
		if r.Err() != nil {
			return nil, errBadBatch
		}
	}
	if r.Len() != 0 {
		return nil, fmt.Errorf("%w: trailing bytes", errBadBatch)
	}
	return b, nil
}
