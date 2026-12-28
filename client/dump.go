package client

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
)

// Record is one line of a dump: a key and its value, base64 encoded by JSON.
type Record struct {
	Key   []byte `json:"key"`
	Value []byte `json:"value"`
}

// dumpPage is how many keys one range read fetches.
const dumpPage = 500

// Dump streams every key under prefix (all keys when prefix is empty) to w as
// one JSON record per line, in key order, and returns how many it wrote. The
// pages are separate reads, so a dump taken while the data changes is not a
// single point-in-time snapshot. TTLs are not preserved.
func (c *Client) Dump(ctx context.Context, prefix []byte, w io.Writer) (int, error) {
	bw := bufio.NewWriter(w)
	enc := json.NewEncoder(bw)
	var start, end []byte
	start = prefix
	if len(prefix) > 0 {
		end = prefixEnd(prefix)
	}
	n := 0
	for {
		res, err := c.GetRange(ctx, start, end, Limit(dumpPage))
		if err != nil {
			return n, err
		}
		for _, kv := range res.KVs {
			if err := enc.Encode(Record{Key: kv.Key, Value: kv.Value}); err != nil {
				return n, err
			}
			n++
		}
		if !res.More || len(res.KVs) == 0 {
			break
		}
		// The next page starts just after the last key seen.
		start = append(append([]byte(nil), res.KVs[len(res.KVs)-1].Key...), 0)
	}
	return n, bw.Flush()
}

// prefixEnd returns the smallest key above every key that starts with p, or nil
// when there is none.
func prefixEnd(p []byte) []byte {
	for i := len(p) - 1; i >= 0; i-- {
		if p[i] != 0xff {
			out := append([]byte(nil), p[:i+1]...)
			out[i]++
			return out
		}
	}
	return nil
}

// Load reads a dump from r and writes its records in atomic batches of up to
// batchSize keys (100 when batchSize <= 0). It returns the number of records
// loaded. Loading is idempotent: replaying the same dump leaves the same data.
func (c *Client) Load(ctx context.Context, r io.Reader, batchSize int) (int, error) {
	if batchSize <= 0 {
		batchSize = 100
	}
	dec := json.NewDecoder(bufio.NewReaderSize(r, 1<<20))
	var batch []Op
	loaded := 0
	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		if _, err := c.Txn().Then(batch...).Commit(ctx); err != nil {
			return err
		}
		loaded += len(batch)
		batch = batch[:0]
		return nil
	}
	for line := 1; ; line++ {
		var rec Record
		err := dec.Decode(&rec)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return loaded, fmt.Errorf("record %d: %w", line, err)
		}
		if len(rec.Key) == 0 {
			return loaded, fmt.Errorf("record %d: empty key", line)
		}
		batch = append(batch, OpPut(rec.Key, rec.Value))
		if len(batch) >= batchSize {
			if err := flush(); err != nil {
				return loaded, err
			}
		}
	}
	return loaded, flush()
}
