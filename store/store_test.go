package store

import (
	"fmt"
	"reflect"
	"testing"
	"time"
)

func TestPutGetDelete(t *testing.T) {
	s := newTestStore(t)
	r := s.put("a", "1")
	if r.Code != CodeOK || !r.Succeeded || r.Revision != 1 {
		t.Fatalf("put response %+v", r)
	}
	kv := s.mustGet("a")
	if string(kv.Value) != "1" || kv.ModRev != 1 || kv.CreateRev != 1 {
		t.Fatalf("kv = %+v", kv)
	}
	r = s.do(Delete([]byte("a")))
	if r.Results[0].Deleted != 1 || string(r.Results[0].Prev) != "1" {
		t.Fatalf("delete result %+v", r.Results)
	}
	s.missing("a")
	r = s.do(Delete([]byte("a")))
	if r.Results[0].Deleted != 0 || r.Results[0].HadPrev {
		t.Fatalf("deleting a missing key: %+v", r.Results)
	}
}

func TestRevisions(t *testing.T) {
	s := newTestStore(t)
	s.put("k", "v1") // rev 1
	s.put("x", "x")  // rev 2
	s.put("k", "v2") // rev 3
	kv := s.mustGet("k")
	if kv.CreateRev != 1 || kv.ModRev != 3 {
		t.Fatalf("after overwrite: %+v", kv)
	}
	s.do(Delete([]byte("k"))) // rev 4
	s.put("k", "v3")          // rev 5: a new incarnation
	kv = s.mustGet("k")
	if kv.CreateRev != 5 || kv.ModRev != 5 {
		t.Fatalf("after recreate: %+v", kv)
	}
	if got := s.Applied(); got != 5 {
		t.Fatalf("applied = %d", got)
	}
}

func TestPutReturnsPrevious(t *testing.T) {
	s := newTestStore(t)
	if r := s.put("k", "v1"); r.Results[0].HadPrev {
		t.Fatal("first put reported a previous value")
	}
	r := s.put("k", "v2")
	if !r.Results[0].HadPrev || string(r.Results[0].Prev) != "v1" {
		t.Fatalf("prev = %+v", r.Results[0])
	}
}

func TestCompareAndSwap(t *testing.T) {
	s := newTestStore(t)
	s.put("k", "old")
	if r := s.do(CompareAndSwap([]byte("k"), []byte("wrong"), []byte("new"), true)); r.Succeeded {
		t.Fatal("CAS with the wrong expected value succeeded")
	}
	if got := string(s.mustGet("k").Value); got != "old" {
		t.Fatalf("failed CAS changed the value to %q", got)
	}
	if r := s.do(CompareAndSwap([]byte("k"), []byte("old"), []byte("new"), true)); !r.Succeeded {
		t.Fatal("CAS with the right expected value failed")
	}
	if got := string(s.mustGet("k").Value); got != "new" {
		t.Fatalf("value = %q", got)
	}
}

func TestCompareAndSwapIfAbsent(t *testing.T) {
	s := newTestStore(t)
	if r := s.do(CompareAndSwap([]byte("lock"), nil, []byte("owner-1"), false)); !r.Succeeded {
		t.Fatal("create-if-absent failed on an absent key")
	}
	if r := s.do(CompareAndSwap([]byte("lock"), nil, []byte("owner-2"), false)); r.Succeeded {
		t.Fatal("create-if-absent succeeded on an existing key")
	}
	if got := string(s.mustGet("lock").Value); got != "owner-1" {
		t.Fatalf("lock owner = %q", got)
	}
}

func TestCompareTargetsAndOperators(t *testing.T) {
	s := newTestStore(t)
	s.put("a", "x") // rev 1
	s.put("b", "y") // rev 2
	s.put("a", "z") // rev 3: a.create=1 a.mod=3
	pass := func(c Compare) bool {
		return s.do(&Command{Kind: CmdTxn, Compares: []Compare{c}, Then: []Mutation{{Kind: MutPut, Key: []byte("probe"), Value: []byte("1")}}}).Succeeded
	}
	cases := []struct {
		name string
		c    Compare
		want bool
	}{
		{"exists a", Compare{Key: []byte("a"), Target: TargetExists, Op: OpEq, Rev: 1}, true},
		{"absent a", Compare{Key: []byte("a"), Target: TargetExists, Op: OpEq, Rev: 0}, false},
		{"not exists q", Compare{Key: []byte("q"), Target: TargetExists, Op: OpNe, Rev: 1}, true},
		{"value eq", Compare{Key: []byte("a"), Target: TargetValue, Op: OpEq, Value: []byte("z")}, true},
		{"value ne", Compare{Key: []byte("a"), Target: TargetValue, Op: OpNe, Value: []byte("z")}, false},
		{"value of absent key ne", Compare{Key: []byte("q"), Target: TargetValue, Op: OpNe, Value: []byte("z")}, true},
		{"empty value is not absent", Compare{Key: []byte("q"), Target: TargetValue, Op: OpEq, Value: nil}, false},
		{"mod rev eq", Compare{Key: []byte("a"), Target: TargetModRev, Op: OpEq, Rev: 3}, true},
		{"mod rev lt", Compare{Key: []byte("a"), Target: TargetModRev, Op: OpLt, Rev: 3}, false},
		{"mod rev gt", Compare{Key: []byte("a"), Target: TargetModRev, Op: OpGt, Rev: 2}, true},
		{"create rev eq", Compare{Key: []byte("a"), Target: TargetCreateRev, Op: OpEq, Rev: 1}, true},
		{"create rev ne", Compare{Key: []byte("a"), Target: TargetCreateRev, Op: OpNe, Rev: 1}, false},
		{"absent key rev is 0", Compare{Key: []byte("q"), Target: TargetModRev, Op: OpEq, Rev: 0}, true},
	}
	for _, c := range cases {
		if got := pass(c.c); got != c.want {
			t.Errorf("%s: got %v, want %v", c.name, got, c.want)
		}
	}
}

func TestTxnElseBranchAndAllCompares(t *testing.T) {
	s := newTestStore(t)
	s.put("a", "1")
	cmd := &Command{
		Kind: CmdTxn,
		Compares: []Compare{
			{Key: []byte("a"), Target: TargetValue, Op: OpEq, Value: []byte("1")},
			{Key: []byte("b"), Target: TargetExists, Op: OpEq, Rev: 1}, // fails
		},
		Then: []Mutation{{Kind: MutPut, Key: []byte("then"), Value: []byte("1")}},
		Else: []Mutation{{Kind: MutPut, Key: []byte("else"), Value: []byte("1")}},
	}
	r := s.do(cmd)
	if r.Succeeded {
		t.Fatal("transaction reported success with a failing compare")
	}
	s.missing("then")
	s.mustGet("else")
}

func TestTxnSeesItsOwnWrites(t *testing.T) {
	s := newTestStore(t)
	s.put("keep", "1")
	r := s.do(&Command{Kind: CmdTxn, Then: []Mutation{
		{Kind: MutPut, Key: []byte("a"), Value: []byte("1")},
		{Kind: MutPut, Key: []byte("a"), Value: []byte("2"), WantPrev: true}, // sees its own first write
		{Kind: MutPut, Key: []byte("b"), Value: []byte("x")},
		{Kind: MutDelete, Key: []byte("b"), WantPrev: true},
		{Kind: MutDeleteRange, Key: []byte("a"), End: []byte("c")}, // removes a (pending) but not keep
		{Kind: MutPut, Key: []byte("c"), Value: []byte("3")},
	}})
	if string(r.Results[1].Prev) != "1" || !r.Results[1].HadPrev {
		t.Fatalf("second put prev = %+v", r.Results[1])
	}
	if string(r.Results[3].Prev) != "x" {
		t.Fatalf("delete prev = %+v", r.Results[3])
	}
	// a exists only as a pending write; b was already deleted by the txn itself,
	// so the range delete removes exactly one key.
	if r.Results[4].Deleted != 1 {
		t.Fatalf("range delete removed %d keys, want 1", r.Results[4].Deleted)
	}
	s.missing("a")
	s.missing("b")
	s.mustGet("c")
	s.mustGet("keep")
}

func TestDeleteRange(t *testing.T) {
	s := newTestStore(t)
	for i := 0; i < 20; i++ {
		s.put(keyf(i), "v")
	}
	r := s.do(DeleteRange([]byte(keyf(5)), []byte(keyf(15))))
	if r.Results[0].Deleted != 10 {
		t.Fatalf("deleted %d, want 10", r.Results[0].Deleted)
	}
	got := s.keys(All())
	if len(got) != 10 || got[4] != keyf(4) || got[5] != keyf(15) {
		t.Fatalf("remaining keys: %v", got)
	}
	// An empty end deletes everything from the start on.
	r = s.do(DeleteRange([]byte(keyf(17)), nil))
	if r.Results[0].Deleted != 3 {
		t.Fatalf("open-ended range delete removed %d", r.Results[0].Deleted)
	}
}

func TestRange(t *testing.T) {
	s := newTestStore(t)
	for i := 0; i < 30; i++ {
		s.put(keyf(i), fmt.Sprint("v", i))
	}
	res, err := s.Range(KeyRange{Start: []byte(keyf(10)), End: []byte(keyf(20))}, 0, false)
	if err != nil || len(res.KVs) != 10 || string(res.KVs[0].Value) != "v10" || res.More {
		t.Fatalf("bounded range: %d kvs more=%v err=%v", len(res.KVs), res.More, err)
	}
	res, _ = s.Range(All(), 7, true)
	if len(res.KVs) != 7 || !res.More || res.KVs[0].Value != nil {
		t.Fatalf("limited keys-only range: %d more=%v value=%q", len(res.KVs), res.More, res.KVs[0].Value)
	}
	if res.Revision != 30 {
		t.Fatalf("revision = %d", res.Revision)
	}
	if got := s.keys(Single([]byte(keyf(3)))); len(got) != 1 || got[0] != keyf(3) {
		t.Fatalf("single: %v", got)
	}
	if got := s.keys(Prefix([]byte("key-001"))); len(got) != 10 {
		t.Fatalf("prefix: %v", got)
	}
	if got := s.keys(KeyRange{Start: []byte("z")}); len(got) != 0 {
		t.Fatalf("past the end: %v", got)
	}
	if got := s.keys(KeyRange{Start: []byte("b"), End: []byte("a")}); len(got) != 0 {
		t.Fatalf("inverted range: %v", got)
	}
}

func TestKeysDoNotCollideWithMetadataSpaces(t *testing.T) {
	s := newTestStore(t)
	for _, k := range []string{"mapplied", "mclock", "s", "e", "d", "m"} {
		s.put(k, "user-data")
	}
	if got := s.keys(All()); len(got) != 6 {
		t.Fatalf("user keys: %v", got)
	}
	if s.Applied() != 6 {
		t.Fatalf("user key named like metadata disturbed the applied index: %d", s.Applied())
	}
}

func TestInvalidCommandIsRejectedButAdvancesApplied(t *testing.T) {
	s := newTestStore(t)
	resp, err := DecodeResponse(s.Apply(1, []byte("not a command")))
	if err != nil || resp.Code != CodeInvalid {
		t.Fatalf("response %+v err %v", resp, err)
	}
	if s.Applied() != 1 {
		t.Fatalf("applied = %d", s.Applied())
	}
	bad := &Command{Kind: CmdTxn, Then: []Mutation{{Kind: MutPut, Key: nil, Value: []byte("v")}}}
	resp, _ = DecodeResponse(s.Apply(2, bad.Encode()))
	if resp.Code != CodeInvalid || s.Applied() != 2 {
		t.Fatalf("empty key: %+v applied=%d", resp, s.Applied())
	}
}

func TestReopenKeepsEverything(t *testing.T) {
	dir := t.TempDir()
	s := openStore(t, dir, Options{})
	for i := 0; i < 200; i++ {
		s.put(keyf(i), fmt.Sprint("v", i))
	}
	s.do(Put([]byte("ttl"), []byte("x"), int64(time.Hour)))
	wantClock := s.Clock()
	_ = s.Close()

	s = openStore(t, dir, Options{})
	defer s.Close()
	if s.Applied() != 201 || s.Clock() != wantClock {
		t.Fatalf("applied=%d clock=%d", s.Applied(), s.Clock())
	}
	for i := 0; i < 200; i += 17 {
		if got := string(s.mustGet(keyf(i)).Value); got != fmt.Sprint("v", i) {
			t.Fatalf("key %d = %q", i, got)
		}
	}
	if kv := s.mustGet("ttl"); kv.ExpiresAt == 0 {
		t.Fatal("ttl lost across reopen")
	}
	if !reflect.DeepEqual(s.keys(Single([]byte("ttl"))), []string{"ttl"}) {
		t.Fatal("ttl key missing from range")
	}
}

func TestLargeValuesAndManyKeys(t *testing.T) {
	s := newTestStore(t)
	big := make([]byte, 200<<10)
	for i := range big {
		big[i] = byte(i * 7)
	}
	s.do(Put([]byte("big"), big, 0))
	for i := 0; i < 600; i++ {
		s.put(keyf(i), "payload-payload-payload")
	}
	kv := s.mustGet("big")
	if len(kv.Value) != len(big) || kv.Value[1000] != big[1000] {
		t.Fatal("large value corrupted")
	}
	if len(s.keys(All())) != 601 {
		t.Fatal("key count wrong")
	}
}
