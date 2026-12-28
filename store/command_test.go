package store

import (
	"reflect"
	"testing"
)

func sampleCommand() *Command {
	return &Command{
		Kind: CmdTxn, ClientID: 7, Seq: 42, Now: 1_700_000_000_123_456_789,
		Compares: []Compare{
			{Key: []byte("a"), Target: TargetExists, Op: OpEq, Rev: 1},
			{Key: []byte("b"), Target: TargetValue, Op: OpNe, Value: []byte("old")},
			{Key: []byte("c"), Target: TargetModRev, Op: OpLt, Rev: 99},
		},
		Then: []Mutation{
			{Kind: MutPut, Key: []byte("a"), Value: []byte("new"), TTLNanos: 5e9, WantPrev: true},
			{Kind: MutDelete, Key: []byte("b")},
			{Kind: MutDeleteRange, Key: []byte("x"), End: []byte("z")},
		},
		Else: []Mutation{{Kind: MutPut, Key: []byte("fallback"), Value: []byte("1")}},
	}
}

func TestCommandRoundTrip(t *testing.T) {
	c := sampleCommand()
	got, err := DecodeCommand(c.Encode())
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(c, got) {
		t.Fatalf("round trip mismatch:\n%+v\n%+v", c, got)
	}
	sweep := &Command{Kind: CmdSweep, Now: 5}
	got, err = DecodeCommand(sweep.Encode())
	if err != nil || got.Kind != CmdSweep || got.Now != 5 {
		t.Fatalf("sweep: %+v %v", got, err)
	}
}

func TestDecodeCommandRejectsDamage(t *testing.T) {
	enc := sampleCommand().Encode()
	for i := 0; i < len(enc); i++ {
		if _, err := DecodeCommand(enc[:i]); err == nil {
			t.Fatalf("truncation at %d accepted", i)
		}
	}
	if _, err := DecodeCommand(append(enc, 0)); err == nil {
		t.Fatal("trailing byte accepted")
	}
	bad := append([]byte(nil), enc...)
	bad[0] = 9
	if _, err := DecodeCommand(bad); err == nil {
		t.Fatal("bad version accepted")
	}
	bad = append([]byte(nil), enc...)
	bad[1] = 77
	if _, err := DecodeCommand(bad); err == nil {
		t.Fatal("bad kind accepted")
	}
}

func TestDecodeCommandLimits(t *testing.T) {
	c := &Command{Kind: CmdTxn}
	for i := 0; i <= MaxOpsPerTxn; i++ {
		c.Then = append(c.Then, Mutation{Kind: MutPut, Key: []byte("k"), Value: []byte("v")})
	}
	if _, err := DecodeCommand(c.Encode()); err == nil {
		t.Fatal("over-limit mutation count accepted")
	}
	c = &Command{Kind: CmdTxn}
	for i := 0; i <= MaxComparesPer; i++ {
		c.Compares = append(c.Compares, Compare{Key: []byte("k"), Target: TargetExists, Op: OpEq})
	}
	if _, err := DecodeCommand(c.Encode()); err == nil {
		t.Fatal("over-limit compare count accepted")
	}
}

func TestValidate(t *testing.T) {
	if err := sampleCommand().Validate(); err != nil {
		t.Fatalf("valid command rejected: %v", err)
	}
	cases := map[string]func(*Command){
		"empty key":         func(c *Command) { c.Then[0].Key = nil },
		"unknown mutation":  func(c *Command) { c.Then[0].Kind = 99 },
		"huge value":        func(c *Command) { c.Then[0].Value = make([]byte, MaxValueSize+1) },
		"empty compare key": func(c *Command) { c.Compares[0].Key = nil },
		"exists with <":     func(c *Command) { c.Compares[0].Op = OpLt },
		"value with >":      func(c *Command) { c.Compares[1].Op = OpGt },
		"unknown target":    func(c *Command) { c.Compares[2].Target = 50 },
		"unknown operator":  func(c *Command) { c.Compares[2].Op = 50 },
		"bad else mutation": func(c *Command) { c.Else[0].Key = nil },
	}
	for name, mutate := range cases {
		c := sampleCommand()
		mutate(c)
		if err := c.Validate(); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

func TestResponseRoundTrip(t *testing.T) {
	r := &Response{
		Code: CodeOK, Msg: "fine", Succeeded: true, Revision: 123, Swept: 4,
		Results: []MutationResult{
			{Kind: MutPut, Prev: []byte("old"), HadPrev: true},
			{Kind: MutDeleteRange, Deleted: 17},
			{Kind: MutDelete},
		},
	}
	got, err := DecodeResponse(r.Encode())
	if err != nil || !reflect.DeepEqual(r, got) {
		t.Fatalf("round trip: %+v, %v", got, err)
	}
	enc := r.Encode()
	for i := 0; i < len(enc); i++ {
		if _, err := DecodeResponse(enc[:i]); err == nil {
			t.Fatalf("truncated response at %d accepted", i)
		}
	}
}

func TestBuilders(t *testing.T) {
	if c := Put([]byte("k"), []byte("v"), 10); c.Then[0].Kind != MutPut || c.Then[0].TTLNanos != 10 || c.Validate() != nil {
		t.Fatalf("Put: %+v", c)
	}
	if c := Delete([]byte("k")); c.Then[0].Kind != MutDelete || c.Validate() != nil {
		t.Fatalf("Delete: %+v", c)
	}
	if c := DeleteRange([]byte("a"), []byte("b")); c.Then[0].End == nil || c.Validate() != nil {
		t.Fatalf("DeleteRange: %+v", c)
	}
	cas := CompareAndSwap([]byte("k"), []byte("old"), []byte("new"), true)
	if cas.Compares[0].Target != TargetValue || cas.Validate() != nil {
		t.Fatalf("CAS: %+v", cas)
	}
	absent := CompareAndSwap([]byte("k"), nil, []byte("new"), false)
	if absent.Compares[0].Target != TargetExists || absent.Compares[0].Rev != 0 {
		t.Fatalf("CAS absent: %+v", absent)
	}
}
