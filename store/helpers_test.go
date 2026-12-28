package store

import (
	"fmt"
	"testing"
	"time"

	"github.com/VegetableDev0701/hello-go/lsm"
)

// testStore wraps a store and assigns increasing log indexes.
type testStore struct {
	*Store
	t    *testing.T
	next uint64
	now  int64
}

func smallLSM() lsm.Options {
	return lsm.Options{MemtableSize: 8 << 10, BlockSize: 512, TargetFileSize: 8 << 10, BaseLevelBytes: 32 << 10, L0CompactionTrigger: 3}
}

func openStore(t *testing.T, dir string, opts Options) *testStore {
	t.Helper()
	if opts.LSM.MemtableSize == 0 {
		opts.LSM = smallLSM()
	}
	s, err := Open(dir, opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	return &testStore{Store: s, t: t, next: s.Applied() + 1, now: s.Clock()}
}

func newTestStore(t *testing.T) *testStore {
	t.Helper()
	ts := openStore(t, t.TempDir(), Options{})
	t.Cleanup(func() { ts.Close() })
	return ts
}

// do stamps cmd with the test clock and applies it as the next log entry.
func (ts *testStore) do(cmd *Command) *Response {
	ts.t.Helper()
	if cmd.Now == 0 {
		cmd.Now = ts.now
	}
	resp, err := DecodeResponse(ts.Apply(ts.next, cmd.Encode()))
	if err != nil {
		ts.t.Fatalf("decoding response: %v", err)
	}
	ts.next++
	return resp
}

// advance moves the test clock forward.
func (ts *testStore) advance(d time.Duration) { ts.now += d.Nanoseconds() }

func (ts *testStore) put(k, v string) *Response {
	ts.t.Helper()
	return ts.do(Put([]byte(k), []byte(v), 0))
}

func (ts *testStore) mustGet(k string) KV {
	ts.t.Helper()
	kv, ok, err := ts.Get([]byte(k))
	if err != nil || !ok {
		ts.t.Fatalf("Get(%s): ok=%v err=%v", k, ok, err)
	}
	return kv
}

func (ts *testStore) missing(k string) {
	ts.t.Helper()
	if kv, ok, err := ts.Get([]byte(k)); ok || err != nil {
		ts.t.Fatalf("Get(%s) = %+v ok=%v err=%v; want absent", k, kv, ok, err)
	}
}

func (ts *testStore) keys(rng KeyRange) []string {
	ts.t.Helper()
	res, err := ts.Range(rng, 0, true)
	if err != nil {
		ts.t.Fatal(err)
	}
	out := make([]string, len(res.KVs))
	for i, kv := range res.KVs {
		out[i] = string(kv.Key)
	}
	return out
}

func keyf(i int) string { return fmt.Sprintf("key-%04d", i) }
