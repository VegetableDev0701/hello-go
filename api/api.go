// Package api defines the JSON wire types of the HTTP interface. Byte fields
// (keys and values) are base64 encoded by encoding/json, so arbitrary binary
// data is safe. The server and the client library both use these types.
package api

import "fmt"

// HTTP headers used by the simple key endpoints.
const (
	HeaderModRevision    = "X-KV-Mod-Revision"
	HeaderCreateRevision = "X-KV-Create-Revision"
	HeaderRevision       = "X-KV-Revision"
	HeaderExpiresAt      = "X-KV-Expires-At"
	HeaderClientID       = "X-KV-Client-ID"
	HeaderSeq            = "X-KV-Seq"
	HeaderStale          = "X-KV-Stale"
	HeaderRequestID      = "X-Request-ID"
)

// Error codes carried in Error.Code.
const (
	CodeNotLeader     = "not_leader"
	CodeNoLeader      = "no_leader"
	CodeInvalid       = "invalid"
	CodeUnauthorized  = "unauthorized"
	CodeForbidden     = "forbidden"
	CodeRateLimited   = "rate_limited"
	CodeTimeout       = "timeout"
	CodeStaleSequence = "stale_sequence"
	CodeCompacted     = "compacted"
	CodeNotFound      = "not_found"
	CodePrecondition  = "precondition_failed"
	CodeTooLarge      = "too_large"
	CodeUnavailable   = "unavailable"
	CodeInternal      = "internal"
)

// Error is the body of every non-2xx response.
type Error struct {
	Code    string `json:"code"`
	Message string `json:"message"`
	// Leader is the leader's client address when the request hit a follower.
	Leader string `json:"leader,omitempty"`
}

func (e *Error) Error() string {
	if e.Leader != "" {
		return fmt.Sprintf("%s: %s (leader %s)", e.Code, e.Message, e.Leader)
	}
	return fmt.Sprintf("%s: %s", e.Code, e.Message)
}

// KeyValue is one stored entry.
type KeyValue struct {
	Key            []byte `json:"key"`
	Value          []byte `json:"value,omitempty"`
	ModRevision    uint64 `json:"mod_revision"`
	CreateRevision uint64 `json:"create_revision"`
	// ExpiresAtUnixNano is the TTL deadline on the store's logical clock, 0 if none.
	ExpiresAtUnixNano int64 `json:"expires_at_unix_nano,omitempty"`
}

// RangeResponse answers a range read.
type RangeResponse struct {
	KVs      []KeyValue `json:"kvs"`
	More     bool       `json:"more"`
	Revision uint64     `json:"revision"`
}

// Compare targets and operators as they appear on the wire.
const (
	TargetExists         = "exists"
	TargetValue          = "value"
	TargetModRevision    = "mod_revision"
	TargetCreateRevision = "create_revision"

	OpEqual   = "="
	OpNotEq   = "!="
	OpLess    = "<"
	OpGreater = ">"
)

// Compare is one transaction condition. For "exists", Revision 1 means the key
// must exist and 0 that it must be absent.
type Compare struct {
	Key      []byte `json:"key"`
	Target   string `json:"target"`
	Op       string `json:"op"`
	Value    []byte `json:"value,omitempty"`
	Revision uint64 `json:"revision,omitempty"`
}

// Mutation types.
const (
	MutPut         = "put"
	MutDelete      = "delete"
	MutDeleteRange = "delete_range"
)

// Mutation is one write inside a transaction.
type Mutation struct {
	Type      string `json:"type"`
	Key       []byte `json:"key"`
	End       []byte `json:"end,omitempty"`
	Value     []byte `json:"value,omitempty"`
	TTLMillis int64  `json:"ttl_ms,omitempty"`
	// Prev asks for the previous value in the result.
	Prev bool `json:"prev,omitempty"`
}

// TxnRequest is a conditional batch of writes. ClientID and Seq, when set,
// make retries idempotent: the cluster applies a given (ClientID, Seq) once.
type TxnRequest struct {
	ClientID uint64     `json:"client_id,omitempty"`
	Seq      uint64     `json:"seq,omitempty"`
	Compare  []Compare  `json:"compare,omitempty"`
	Success  []Mutation `json:"success,omitempty"`
	Failure  []Mutation `json:"failure,omitempty"`
}

// MutationResult reports one mutation.
type MutationResult struct {
	Type      string `json:"type"`
	Deleted   uint64 `json:"deleted,omitempty"`
	HadPrev   bool   `json:"had_prev,omitempty"`
	PrevValue []byte `json:"prev_value,omitempty"`
}

// TxnResponse is the outcome of a transaction.
type TxnResponse struct {
	// Succeeded is true when the compares held and Success ran.
	Succeeded bool             `json:"succeeded"`
	Revision  uint64           `json:"revision"`
	Results   []MutationResult `json:"results,omitempty"`
}

// DeleteRangeRequest removes keys in [Start, End). An empty End means the
// single key Start unless Prefix is set.
type DeleteRangeRequest struct {
	ClientID uint64 `json:"client_id,omitempty"`
	Seq      uint64 `json:"seq,omitempty"`
	Start    []byte `json:"start"`
	End      []byte `json:"end,omitempty"`
	Prefix   bool   `json:"prefix,omitempty"`
}

// PutResponse answers a single-key write.
type PutResponse struct {
	Revision  uint64 `json:"revision"`
	HadPrev   bool   `json:"had_prev,omitempty"`
	PrevValue []byte `json:"prev_value,omitempty"`
}

// DeleteResponse answers a delete.
type DeleteResponse struct {
	Revision uint64 `json:"revision"`
	Deleted  uint64 `json:"deleted"`
	// More is true when a range delete hit the per-command cap and keys in the
	// range may remain; repeat the request.
	More bool `json:"more,omitempty"`
}

// Event types on the watch stream.
const (
	EventPut    = "put"
	EventDelete = "delete"
	EventExpire = "expire"
)

// Event is one change delivered by a watch.
type Event struct {
	Type           string `json:"type"`
	Key            []byte `json:"key"`
	Value          []byte `json:"value,omitempty"`
	Revision       uint64 `json:"revision"`
	ModRevision    uint64 `json:"mod_revision,omitempty"`
	CreateRevision uint64 `json:"create_revision,omitempty"`
}

// Member describes one node of the cluster.
type Member struct {
	ID         uint64 `json:"id"`
	RaftAddr   string `json:"raft_addr"`
	ClientAddr string `json:"client_addr"`
}

// MemberList is the cluster membership.
type MemberList struct {
	Members []Member `json:"members"`
	Leader  uint64   `json:"leader"`
}

// AddMemberRequest adds a node to the cluster.
type AddMemberRequest struct {
	ID         uint64 `json:"id"`
	RaftAddr   string `json:"raft_addr"`
	ClientAddr string `json:"client_addr"`
}

// TransferRequest moves leadership to another node.
type TransferRequest struct {
	To uint64 `json:"to"`
}

// Status describes one node.
type Status struct {
	NodeID    uint64   `json:"node_id"`
	State     string   `json:"state"`
	Leader    uint64   `json:"leader"`
	Term      uint64   `json:"term"`
	Applied   uint64   `json:"applied"`
	Commit    uint64   `json:"commit"`
	LastIndex uint64   `json:"last_index"`
	Peers     []uint64 `json:"peers"`
	Keys      int      `json:"keys,omitempty"`
	LSMFiles  []int    `json:"lsm_files_per_level,omitempty"`
	LSMBytes  int64    `json:"lsm_bytes,omitempty"`
	Version   string   `json:"version"`
	ReadOnly  bool     `json:"read_only,omitempty"`
}

// CompactResponse reports the result of a local compaction.
type CompactResponse struct {
	ElapsedMillis int64 `json:"elapsed_ms"`
	LSMBytes      int64 `json:"lsm_bytes"`
	LSMFiles      []int `json:"lsm_files_per_level"`
}
