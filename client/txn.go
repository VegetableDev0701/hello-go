package client

import (
	"context"
	"net/http"
	"time"

	"github.com/VegetableDev0701/hello-go/api"
)

// Cmp is one condition of a transaction.
type Cmp struct{ c api.Compare }

// Absent requires that key does not exist.
func Absent(key []byte) Cmp {
	return Cmp{api.Compare{Key: key, Target: api.TargetExists, Op: api.OpEqual, Revision: 0}}
}

// Present requires that key exists.
func Present(key []byte) Cmp {
	return Cmp{api.Compare{Key: key, Target: api.TargetExists, Op: api.OpEqual, Revision: 1}}
}

// ValueEquals requires that key currently holds value.
func ValueEquals(key, value []byte) Cmp {
	return Cmp{api.Compare{Key: key, Target: api.TargetValue, Op: api.OpEqual, Value: value}}
}

// ValueNotEquals requires that key does not hold value (an absent key passes).
func ValueNotEquals(key, value []byte) Cmp {
	return Cmp{api.Compare{Key: key, Target: api.TargetValue, Op: api.OpNotEq, Value: value}}
}

// RevCmp builds revision comparisons for one key.
type RevCmp struct {
	key    []byte
	target string
}

// ModRevision compares the revision of the key's last write. Absent keys count as 0.
func ModRevision(key []byte) RevCmp { return RevCmp{key, api.TargetModRevision} }

// CreateRevision compares the revision at which the key's current incarnation was created.
func CreateRevision(key []byte) RevCmp { return RevCmp{key, api.TargetCreateRevision} }

func (r RevCmp) cmp(op string, rev uint64) Cmp {
	return Cmp{api.Compare{Key: r.key, Target: r.target, Op: op, Revision: rev}}
}

// Equal requires the revision to equal rev.
func (r RevCmp) Equal(rev uint64) Cmp { return r.cmp(api.OpEqual, rev) }

// NotEqual requires the revision to differ from rev.
func (r RevCmp) NotEqual(rev uint64) Cmp { return r.cmp(api.OpNotEq, rev) }

// Less requires the revision to be below rev.
func (r RevCmp) Less(rev uint64) Cmp { return r.cmp(api.OpLess, rev) }

// Greater requires the revision to be above rev.
func (r RevCmp) Greater(rev uint64) Cmp { return r.cmp(api.OpGreater, rev) }

// Op is one write of a transaction.
type Op struct{ m api.Mutation }

// OpPut writes a value.
func OpPut(key, value []byte) Op { return Op{api.Mutation{Type: api.MutPut, Key: key, Value: value}} }

// OpDelete removes a key.
func OpDelete(key []byte) Op { return Op{api.Mutation{Type: api.MutDelete, Key: key}} }

// OpDeleteRange removes the keys in [start, end).
func OpDeleteRange(start, end []byte) Op {
	return Op{api.Mutation{Type: api.MutDeleteRange, Key: start, End: end}}
}

// WithTTL makes a put expire after d.
func (o Op) WithTTL(d time.Duration) Op {
	o.m.TTLMillis = d.Milliseconds()
	return o
}

// WithPrev asks for the previous value in the result.
func (o Op) WithPrev() Op {
	o.m.Prev = true
	return o
}

// Txn builds a conditional batch of writes that the cluster applies atomically:
// if every If condition holds the Then operations run, otherwise the Else ones.
type Txn struct {
	c         *Client
	cmps      []Cmp
	then, els []Op
}

// Txn starts a transaction.
func (c *Client) Txn() *Txn { return &Txn{c: c} }

// If adds conditions.
func (t *Txn) If(cmps ...Cmp) *Txn { t.cmps = append(t.cmps, cmps...); return t }

// Then adds operations run when the conditions hold.
func (t *Txn) Then(ops ...Op) *Txn { t.then = append(t.then, ops...); return t }

// Else adds operations run when a condition fails.
func (t *Txn) Else(ops ...Op) *Txn { t.els = append(t.els, ops...); return t }

// OpResult is the outcome of one operation.
type OpResult struct {
	Deleted   uint64
	HadPrev   bool
	PrevValue []byte
}

// TxnResult is the outcome of a transaction.
type TxnResult struct {
	// Succeeded is true when the conditions held and the Then branch ran.
	Succeeded bool
	Revision  uint64
	Results   []OpResult
}

// Commit sends the transaction. It is safe to retry: the cluster applies it once.
func (t *Txn) Commit(ctx context.Context) (*TxnResult, error) {
	req := api.TxnRequest{}
	for _, c := range t.cmps {
		req.Compare = append(req.Compare, c.c)
	}
	for _, o := range t.then {
		req.Success = append(req.Success, o.m)
	}
	for _, o := range t.els {
		req.Failure = append(req.Failure, o.m)
	}
	var out api.TxnResponse
	err := t.c.withSession(ctx, func(s *session) error {
		req.ClientID, req.Seq = s.id, s.seq
		rq, err := t.c.jsonRequest(http.MethodPost, "/v1/txn", req)
		if err != nil {
			return err
		}
		resp, err := t.c.do(ctx, rq)
		if err != nil {
			return err
		}
		return decode(resp, &out)
	})
	if err != nil {
		return nil, err
	}
	res := &TxnResult{Succeeded: out.Succeeded, Revision: out.Revision}
	for _, r := range out.Results {
		res.Results = append(res.Results, OpResult{Deleted: r.Deleted, HadPrev: r.HadPrev, PrevValue: r.PrevValue})
	}
	return res, nil
}
