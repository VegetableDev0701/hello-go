package client

import (
	"context"
	"encoding/base64"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/VegetableDev0701/hello-go/api"
)

// KeyValue is a stored entry with its revisions.
type KeyValue struct {
	Key            []byte
	Value          []byte
	ModRevision    uint64
	CreateRevision uint64
	// ExpiresAt is the TTL deadline on the store's clock; zero when none.
	ExpiresAt time.Time
}

func fromAPI(kv api.KeyValue) KeyValue {
	out := KeyValue{Key: kv.Key, Value: kv.Value, ModRevision: kv.ModRevision, CreateRevision: kv.CreateRevision}
	if kv.ExpiresAtUnixNano != 0 {
		out.ExpiresAt = time.Unix(0, kv.ExpiresAtUnixNano)
	}
	return out
}

// kvPath builds the path of a simple key request. Keys with unusual bytes go
// through the base64 query form instead (see keyQuery).
func kvPath(key []byte) string {
	return "/v1/kv/" + (&url.URL{Path: string(key)}).EscapedPath()
}

// simpleKey reports whether key can travel in the URL path unchanged.
func simpleKey(key []byte) bool {
	if len(key) == 0 || key[0] == '/' {
		return false
	}
	for _, b := range key {
		if b < 0x20 || b >= 0x7f || b == '?' || b == '#' || b == '%' {
			return false
		}
	}
	return true
}

// ---- reads ----

// GetOption adjusts a read.
type GetOption func(*readOpts)

type readOpts struct {
	serializable bool
	limit        int
	keysOnly     bool
}

// Serializable allows a read to be served by any node from its local state,
// possibly slightly stale, instead of going through the leader.
func Serializable() GetOption { return func(o *readOpts) { o.serializable = true } }

// Limit caps the number of keys a range read returns.
func Limit(n int) GetOption { return func(o *readOpts) { o.limit = n } }

// KeysOnly omits values from a range read.
func KeysOnly() GetOption { return func(o *readOpts) { o.keysOnly = true } }

func (o readOpts) apply(q url.Values) {
	if o.serializable {
		q.Set("consistency", "serializable")
	}
	if o.limit > 0 {
		q.Set("limit", strconv.Itoa(o.limit))
	}
	if o.keysOnly {
		q.Set("keys_only", "true")
	}
}

func b64(b []byte) string { return base64.StdEncoding.EncodeToString(b) }

// Get reads one key. It returns ErrNotFound when the key is absent.
func (c *Client) Get(ctx context.Context, key []byte, opts ...GetOption) (*KeyValue, error) {
	var ro readOpts
	for _, o := range opts {
		o(&ro)
	}
	q := url.Values{}
	ro.apply(q)
	if !simpleKey(key) {
		// Binary or awkward keys: use a single-key range read.
		q.Set("key_b64", b64(key))
		res, err := c.rangeRead(ctx, q)
		if err != nil {
			return nil, err
		}
		if len(res.KVs) == 0 {
			return nil, ErrNotFound
		}
		kv := fromAPI(res.KVs[0])
		return &kv, nil
	}
	resp, err := c.do(ctx, request{method: http.MethodGet, path: kvPath(key), query: q})
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, statusError(resp)
	}
	val, err := readAll(resp.Body)
	if err != nil {
		return nil, err
	}
	kv := KeyValue{Key: key, Value: val}
	kv.ModRevision, _ = strconv.ParseUint(resp.Header.Get(api.HeaderModRevision), 10, 64)
	kv.CreateRevision, _ = strconv.ParseUint(resp.Header.Get(api.HeaderCreateRevision), 10, 64)
	if v := resp.Header.Get(api.HeaderExpiresAt); v != "" {
		if n, err := strconv.ParseInt(v, 10, 64); err == nil {
			kv.ExpiresAt = time.Unix(0, n)
		}
	}
	return &kv, nil
}

func (c *Client) rangeRead(ctx context.Context, q url.Values) (*api.RangeResponse, error) {
	resp, err := c.do(ctx, request{method: http.MethodGet, path: "/v1/range", query: q})
	if err != nil {
		return nil, err
	}
	var out api.RangeResponse
	if err := decode(resp, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// RangeResult is the answer to a range read.
type RangeResult struct {
	KVs []KeyValue
	// More is true when Limit cut the result short.
	More     bool
	Revision uint64
}

func toResult(r *api.RangeResponse) *RangeResult {
	out := &RangeResult{More: r.More, Revision: r.Revision, KVs: make([]KeyValue, len(r.KVs))}
	for i, kv := range r.KVs {
		out.KVs[i] = fromAPI(kv)
	}
	return out
}

// GetPrefix reads every key that begins with prefix.
func (c *Client) GetPrefix(ctx context.Context, prefix []byte, opts ...GetOption) (*RangeResult, error) {
	var ro readOpts
	for _, o := range opts {
		o(&ro)
	}
	q := url.Values{"prefix_b64": {b64(prefix)}}
	ro.apply(q)
	r, err := c.rangeRead(ctx, q)
	if err != nil {
		return nil, err
	}
	return toResult(r), nil
}

// GetRange reads the keys in [start, end). An empty end means no upper bound.
func (c *Client) GetRange(ctx context.Context, start, end []byte, opts ...GetOption) (*RangeResult, error) {
	var ro readOpts
	for _, o := range opts {
		o(&ro)
	}
	q := url.Values{}
	if len(start) > 0 {
		q.Set("start_b64", b64(start))
	}
	if len(end) > 0 {
		q.Set("end_b64", b64(end))
	}
	ro.apply(q)
	r, err := c.rangeRead(ctx, q)
	if err != nil {
		return nil, err
	}
	return toResult(r), nil
}

// ---- writes ----

// PutOption adjusts a write.
type PutOption func(*putOpts)

type putOpts struct {
	ttl      time.Duration
	ifAbsent bool
	ifModRev *uint64
}

// WithTTL makes the key expire after d.
func WithTTL(d time.Duration) PutOption { return func(o *putOpts) { o.ttl = d } }

// IfAbsent makes the write succeed only when the key does not exist.
func IfAbsent() PutOption { return func(o *putOpts) { o.ifAbsent = true } }

// IfModRevision makes the write succeed only when the key's last modification
// revision equals rev (0 means the key must be absent).
func IfModRevision(rev uint64) PutOption { return func(o *putOpts) { o.ifModRev = &rev } }

// PutResult describes a completed write.
type PutResult struct {
	Revision  uint64
	HadPrev   bool
	PrevValue []byte
}

// Put stores a value. A failed IfAbsent / IfModRevision condition returns
// ErrPreconditionFailed. The call is safe to retry: the cluster applies it once.
func (c *Client) Put(ctx context.Context, key, value []byte, opts ...PutOption) (*PutResult, error) {
	var po putOpts
	for _, o := range opts {
		o(&po)
	}
	if !simpleKey(key) || po.ifAbsent && po.ifModRev != nil {
		return c.putViaTxn(ctx, key, value, po)
	}
	q := url.Values{}
	if po.ttl > 0 {
		q.Set("ttl_ms", strconv.FormatInt(po.ttl.Milliseconds(), 10))
	}
	if po.ifAbsent {
		q.Set("if_absent", "true")
	}
	if po.ifModRev != nil {
		q.Set("if_mod_revision", strconv.FormatUint(*po.ifModRev, 10))
	}
	var out api.PutResponse
	err := c.withSession(ctx, func(s *session) error {
		resp, err := c.do(ctx, request{method: http.MethodPut, path: kvPath(key), query: q, body: value, session: s})
		if err != nil {
			return err
		}
		return decode(resp, &out)
	})
	if err != nil {
		return nil, err
	}
	return &PutResult{Revision: out.Revision, HadPrev: out.HadPrev, PrevValue: out.PrevValue}, nil
}

// putViaTxn handles keys that cannot travel in a URL and combined conditions.
func (c *Client) putViaTxn(ctx context.Context, key, value []byte, po putOpts) (*PutResult, error) {
	t := c.Txn()
	if po.ifAbsent {
		t.If(Absent(key))
	}
	if po.ifModRev != nil {
		t.If(ModRevision(key).Equal(*po.ifModRev))
	}
	op := OpPut(key, value)
	if po.ttl > 0 {
		op = op.WithTTL(po.ttl)
	}
	res, err := t.Then(op.WithPrev()).Commit(ctx)
	if err != nil {
		return nil, err
	}
	if !res.Succeeded {
		return nil, ErrPreconditionFailed
	}
	out := &PutResult{Revision: res.Revision}
	if len(res.Results) > 0 {
		out.HadPrev, out.PrevValue = res.Results[0].HadPrev, res.Results[0].PrevValue
	}
	return out, nil
}

// Delete removes a key and reports whether it existed.
func (c *Client) Delete(ctx context.Context, key []byte) (bool, error) {
	if !simpleKey(key) {
		res, err := c.Txn().Then(OpDelete(key)).Commit(ctx)
		if err != nil {
			return false, err
		}
		return len(res.Results) > 0 && res.Results[0].Deleted > 0, nil
	}
	var out api.DeleteResponse
	err := c.withSession(ctx, func(s *session) error {
		resp, err := c.do(ctx, request{method: http.MethodDelete, path: kvPath(key), session: s})
		if err != nil {
			return err
		}
		return decode(resp, &out)
	})
	return out.Deleted > 0, err
}

// DeletePrefix removes every key that begins with prefix and returns how many
// were deleted. Very large prefixes are removed in several rounds.
func (c *Client) DeletePrefix(ctx context.Context, prefix []byte) (uint64, error) {
	return c.deleteRange(ctx, api.DeleteRangeRequest{Start: prefix, Prefix: true})
}

// DeleteRange removes the keys in [start, end) and returns how many were deleted.
func (c *Client) DeleteRange(ctx context.Context, start, end []byte) (uint64, error) {
	return c.deleteRange(ctx, api.DeleteRangeRequest{Start: start, End: end})
}

func (c *Client) deleteRange(ctx context.Context, req api.DeleteRangeRequest) (uint64, error) {
	var total uint64
	for {
		var out api.DeleteResponse
		err := c.withSession(ctx, func(s *session) error {
			req.ClientID, req.Seq = s.id, s.seq
			rq, err := c.jsonRequest(http.MethodPost, "/v1/delete_range", req)
			if err != nil {
				return err
			}
			resp, err := c.do(ctx, rq)
			if err != nil {
				return err
			}
			return decode(resp, &out)
		})
		if err != nil {
			return total, err
		}
		total += out.Deleted
		if !out.More {
			return total, nil
		}
	}
}
