package store

import (
	"bytes"
	"fmt"
	"math/rand"
	"sort"
	"testing"
	"time"
)

// refModel is a deliberately naive reimplementation of the semantics.
type refModel struct {
	clock int64
	data  map[string]*refRec
}

type refRec struct {
	value             []byte
	modRev, createRev uint64
	expiry            int64
}

func newRef() *refModel { return &refModel{data: map[string]*refRec{}} }

func (m *refModel) live(k string) *refRec {
	r := m.data[k]
	if r == nil || (r.expiry != 0 && r.expiry <= m.clock) {
		return nil
	}
	return r
}

func (m *refModel) eval(c Compare) bool {
	r := m.live(string(c.Key))
	switch c.Target {
	case TargetExists:
		if c.Op == OpEq {
			return (r != nil) == (c.Rev == 1)
		}
		return (r != nil) != (c.Rev == 1)
	case TargetValue:
		eq := r != nil && bytes.Equal(r.value, c.Value)
		if c.Op == OpEq {
			return eq
		}
		return !eq
	}
	var have uint64
	if r != nil {
		have = r.modRev
		if c.Target == TargetCreateRev {
			have = r.createRev
		}
	}
	switch c.Op {
	case OpEq:
		return have == c.Rev
	case OpNe:
		return have != c.Rev
	case OpLt:
		return have < c.Rev
	}
	return have > c.Rev
}

func (m *refModel) apply(rev uint64, cmd *Command) {
	if cmd.Now > m.clock {
		m.clock = cmd.Now
	}
	if cmd.Kind == CmdSweep {
		for k, r := range m.data {
			if r.expiry != 0 && r.expiry <= m.clock {
				delete(m.data, k)
			}
		}
		return
	}
	ok := true
	for _, c := range cmd.Compares {
		if !m.eval(c) {
			ok = false
			break
		}
	}
	branch := cmd.Then
	if !ok {
		branch = cmd.Else
	}
	for _, mu := range branch {
		k := string(mu.Key)
		switch mu.Kind {
		case MutPut:
			rec := &refRec{value: mu.Value, modRev: rev, createRev: rev}
			if old := m.live(k); old != nil {
				rec.createRev = old.createRev
			}
			if mu.TTLNanos > 0 {
				rec.expiry = m.clock + mu.TTLNanos
			}
			m.data[k] = rec
		case MutDelete:
			delete(m.data, k)
		case MutDeleteRange:
			for key := range m.data {
				if bytes.Compare([]byte(key), mu.Key) >= 0 && (len(mu.End) == 0 || bytes.Compare([]byte(key), mu.End) < 0) {
					delete(m.data, key)
				}
			}
		}
	}
}

func (m *refModel) keys() []string {
	var out []string
	for k := range m.data {
		if m.live(k) != nil {
			out = append(out, k)
		}
	}
	sort.Strings(out)
	return out
}

func randomCommand(rnd *rand.Rand, now int64) *Command {
	key := func() []byte { return []byte(fmt.Sprintf("k%02d", rnd.Intn(25))) }
	val := func() []byte { return []byte(fmt.Sprintf("v%d", rnd.Intn(1000))) }
	if rnd.Intn(12) == 0 {
		return &Command{Kind: CmdSweep, Now: now}
	}
	c := &Command{Kind: CmdTxn, Now: now}
	for i := rnd.Intn(3); i > 0; i-- {
		cmp := Compare{Key: key()}
		switch rnd.Intn(4) {
		case 0:
			cmp.Target, cmp.Op, cmp.Rev = TargetExists, OpEq, uint64(rnd.Intn(2))
		case 1:
			cmp.Target, cmp.Op, cmp.Value = TargetValue, []CompareOp{OpEq, OpNe}[rnd.Intn(2)], val()
		case 2:
			cmp.Target, cmp.Op, cmp.Rev = TargetModRev, CompareOp(1+rnd.Intn(4)), uint64(rnd.Intn(40))
		default:
			cmp.Target, cmp.Op, cmp.Rev = TargetCreateRev, CompareOp(1+rnd.Intn(4)), uint64(rnd.Intn(40))
		}
		c.Compares = append(c.Compares, cmp)
	}
	for _, dst := range []*[]Mutation{&c.Then, &c.Else} {
		for i := rnd.Intn(4); i > 0; i-- {
			switch rnd.Intn(5) {
			case 0, 1:
				m := Mutation{Kind: MutPut, Key: key(), Value: val()}
				if rnd.Intn(4) == 0 {
					m.TTLNanos = int64(1+rnd.Intn(20)) * int64(time.Second)
				}
				*dst = append(*dst, m)
			case 2:
				*dst = append(*dst, Mutation{Kind: MutDelete, Key: key()})
			case 3:
				lo, hi := key(), key()
				if bytes.Compare(lo, hi) > 0 {
					lo, hi = hi, lo
				}
				*dst = append(*dst, Mutation{Kind: MutDeleteRange, Key: lo, End: hi})
			default:
				*dst = append(*dst, Mutation{Kind: MutPut, Key: key(), Value: val()})
			}
		}
	}
	return c
}

func TestRandomTransactionsAgainstReferenceModel(t *testing.T) {
	for seed := int64(1); seed <= 6; seed++ {
		seed := seed
		t.Run(fmt.Sprint("seed", seed), func(t *testing.T) {
			rnd := rand.New(rand.NewSource(seed))
			dir := t.TempDir()
			s := openStore(t, dir, Options{})
			ref := newRef()
			now := time.Second.Nanoseconds()
			for step := 1; step <= 1500; step++ {
				now += int64(rnd.Intn(3)) * int64(time.Second) / 2
				cmd := randomCommand(rnd, now)
				if err := cmd.Validate(); err != nil {
					continue
				}
				s.do(cmd)
				ref.apply(uint64(s.next-1), cmd)
				if step%100 == 0 {
					if got, want := s.keys(All()), ref.keys(); fmt.Sprint(got) != fmt.Sprint(want) {
						t.Fatalf("step %d: keys differ\n got  %v\n want %v", step, got, want)
					}
					for _, k := range ref.keys() {
						kv := s.mustGet(k)
						r := ref.data[k]
						if !bytes.Equal(kv.Value, r.value) || kv.ModRev != r.modRev || kv.CreateRev != r.createRev {
							t.Fatalf("step %d: %s = %+v, want %+v", step, k, kv, r)
						}
					}
				}
				if step%500 == 0 { // restart in the middle of the stream
					_ = s.Close()
					s = openStore(t, dir, Options{})
				}
			}
			_ = s.Close()
		})
	}
}

// TestReplicasStayIdentical applies one command stream to two stores that take
// different snapshot/restore/reopen detours; they must end byte-identical.
func TestReplicasStayIdentical(t *testing.T) {
	rnd := rand.New(rand.NewSource(99))
	a, b := newTestStore(t), newTestStore(t)
	now := time.Second.Nanoseconds()
	for step := 1; step <= 1200; step++ {
		now += int64(rnd.Intn(3)) * int64(time.Second) / 2
		cmd := randomCommand(rnd, now)
		a.do(cmd)
		b.do(cmd)
		if step%300 == 0 { // b rebuilds itself from a's snapshot
			data, err := a.Snapshot()
			if err != nil {
				t.Fatal(err)
			}
			if err := b.Restore(a.Applied(), data); err != nil {
				t.Fatal(err)
			}
		}
	}
	da, _ := a.Snapshot()
	db, _ := b.Snapshot()
	if !bytes.Equal(da, db) {
		t.Fatal("replicas diverged")
	}
}
