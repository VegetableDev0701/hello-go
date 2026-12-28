// Package store is the replicated key-value state machine: it executes
// commands that Raft committed, keeps them in an LSM database, and serves
// reads. Everything about how a command changes state is deterministic, so
// every replica ends in the same state.
package store

import (
	"errors"
	"fmt"

	"github.com/VegetableDev0701/hello-go/internal/codec"
)

// Limits enforced when commands are built and again when they are applied.
const (
	MaxOpsPerTxn   = 256
	MaxComparesPer = 64
)

// CompareTarget selects which property of a key a Compare looks at.
type CompareTarget byte

// Compare targets.
const (
	TargetExists    CompareTarget = iota + 1 // Rev: 1 requires the key to exist, 0 requires it to be absent
	TargetValue                              // the stored bytes
	TargetModRev                             // revision of the last write
	TargetCreateRev                          // revision of the first write of the current incarnation
)

// CompareOp is the comparison operator.
type CompareOp byte

// Compare operators.
const (
	OpEq CompareOp = iota + 1
	OpNe
	OpLt
	OpGt
)

// Compare is one condition of a transaction.
type Compare struct {
	Key    []byte
	Target CompareTarget
	Op     CompareOp
	Value  []byte // for TargetValue
	Rev    uint64 // for the revision targets and TargetExists
}

// MutationKind is the type of one write.
type MutationKind byte

// Mutation kinds.
const (
	MutPut MutationKind = iota + 1
	MutDelete
	MutDeleteRange // deletes [Key, End); an empty End means every key from Key on
)

// Mutation is one write inside a transaction.
type Mutation struct {
	Kind  MutationKind
	Key   []byte
	End   []byte
	Value []byte
	// TTLNanos, when positive, expires the key that long after the command's
	// timestamp.
	TTLNanos int64
	// WantPrev asks for the previous value in the result.
	WantPrev bool
}

// CommandKind distinguishes what a Command does.
type CommandKind byte

// Command kinds.
const (
	CmdTxn   CommandKind = iota + 1 // conditional batch of mutations
	CmdSweep                        // advance the clock; expire keys and idle sessions
)

// Command is the unit replicated through Raft.
type Command struct {
	Kind CommandKind
	// ClientID and Seq give exactly-once semantics for retried commands. A
	// zero ClientID disables deduplication.
	ClientID uint64
	Seq      uint64
	// Now is the proposer's wall clock in unix nanoseconds. The state machine
	// takes the maximum of the timestamps it has seen as its logical clock.
	Now int64

	Compares []Compare
	Then     []Mutation
	Else     []Mutation
}

// Result codes carried in a Response.
const (
	CodeOK         = 0
	CodeInvalid    = 1 // the command was malformed or over a limit
	CodeStaleSeq   = 2 // the client already moved past this sequence number
	CodeTooManyOps = 3
)

// MutationResult reports what one mutation did.
type MutationResult struct {
	Kind    MutationKind
	Deleted uint64 // keys removed (deletes and range deletes)
	Prev    []byte // previous value, if requested and present
	HadPrev bool
}

// Response is the outcome of applying a command.
type Response struct {
	Code uint32
	Msg  string
	// Succeeded is true when every compare held (or there were none), so the
	// Then branch ran; false means the Else branch ran.
	Succeeded bool
	// Revision is the Raft index at which the command was applied.
	Revision uint64
	Results  []MutationResult
	// Swept counts keys and sessions removed by a sweep.
	Swept uint64
}

// ---- encoding ----

const cmdVersion = 1

var errBadCommand = errors.New("store: malformed command")

func appendCompare(b []byte, c Compare) []byte {
	b = codec.AppendBytes(b, c.Key)
	b = append(b, byte(c.Target), byte(c.Op))
	b = codec.AppendBytes(b, c.Value)
	return codec.AppendUvarint(b, c.Rev)
}

func readCompare(r *codec.Reader) Compare {
	c := Compare{Key: dup(r.Bytes())}
	c.Target, c.Op = CompareTarget(r.Byte()), CompareOp(r.Byte())
	c.Value = dup(r.Bytes())
	c.Rev = r.Uvarint()
	return c
}

func appendMutation(b []byte, m Mutation) []byte {
	b = append(b, byte(m.Kind))
	b = codec.AppendBytes(b, m.Key)
	b = codec.AppendBytes(b, m.End)
	b = codec.AppendBytes(b, m.Value)
	b = codec.AppendUvarint(b, uint64(max(m.TTLNanos, 0)))
	if m.WantPrev {
		return append(b, 1)
	}
	return append(b, 0)
}

func readMutation(r *codec.Reader) Mutation {
	m := Mutation{Kind: MutationKind(r.Byte())}
	m.Key, m.End, m.Value = dup(r.Bytes()), dup(r.Bytes()), dup(r.Bytes())
	m.TTLNanos = int64(r.Uvarint())
	m.WantPrev = r.Byte() == 1
	return m
}

func dup(b []byte) []byte {
	if len(b) == 0 {
		return nil
	}
	return append([]byte(nil), b...)
}

// Encode serialises the command.
func (c *Command) Encode() []byte {
	b := []byte{cmdVersion, byte(c.Kind)}
	b = codec.AppendUvarint(b, c.ClientID)
	b = codec.AppendUvarint(b, c.Seq)
	b = codec.AppendUint64(b, uint64(c.Now))
	b = codec.AppendUvarint(b, uint64(len(c.Compares)))
	for _, cmp := range c.Compares {
		b = appendCompare(b, cmp)
	}
	for _, branch := range [][]Mutation{c.Then, c.Else} {
		b = codec.AppendUvarint(b, uint64(len(branch)))
		for _, m := range branch {
			b = appendMutation(b, m)
		}
	}
	return b
}

// DecodeCommand parses the output of Encode and validates its shape.
func DecodeCommand(data []byte) (*Command, error) {
	r := codec.NewReader(data)
	if v := r.Byte(); v != cmdVersion {
		return nil, fmt.Errorf("%w: version %d", errBadCommand, v)
	}
	c := &Command{Kind: CommandKind(r.Byte())}
	c.ClientID, c.Seq = r.Uvarint(), r.Uvarint()
	c.Now = int64(r.Uint64())
	n := r.Uvarint()
	if r.Err() != nil || n > MaxComparesPer {
		return nil, fmt.Errorf("%w: %d compares", errBadCommand, n)
	}
	for i := uint64(0); i < n; i++ {
		c.Compares = append(c.Compares, readCompare(r))
	}
	for _, dst := range []*[]Mutation{&c.Then, &c.Else} {
		n := r.Uvarint()
		if r.Err() != nil || n > MaxOpsPerTxn {
			return nil, fmt.Errorf("%w: %d mutations", errBadCommand, n)
		}
		for i := uint64(0); i < n; i++ {
			*dst = append(*dst, readMutation(r))
		}
	}
	if r.Err() != nil || r.Len() != 0 {
		return nil, errBadCommand
	}
	if c.Kind != CmdTxn && c.Kind != CmdSweep {
		return nil, fmt.Errorf("%w: kind %d", errBadCommand, c.Kind)
	}
	return c, nil
}

// Validate checks the semantic limits of a transaction.
func (c *Command) Validate() error {
	if c.Kind != CmdTxn {
		return nil
	}
	check := func(branch []Mutation) error {
		for _, m := range branch {
			switch m.Kind {
			case MutPut, MutDelete, MutDeleteRange:
			default:
				return fmt.Errorf("unknown mutation kind %d", m.Kind)
			}
			if len(m.Key) == 0 {
				return errors.New("empty key")
			}
			if len(m.Key) > MaxKeySize || len(m.Value) > MaxValueSize {
				return errors.New("key or value too large")
			}
		}
		return nil
	}
	if err := check(c.Then); err != nil {
		return err
	}
	if err := check(c.Else); err != nil {
		return err
	}
	for _, cmp := range c.Compares {
		if len(cmp.Key) == 0 {
			return errors.New("empty key in compare")
		}
		switch cmp.Target {
		case TargetExists:
			if cmp.Op != OpEq && cmp.Op != OpNe {
				return errors.New("exists compares support only = and !=")
			}
		case TargetValue:
			if cmp.Op != OpEq && cmp.Op != OpNe {
				return errors.New("value compares support only = and !=")
			}
		case TargetModRev, TargetCreateRev:
			if cmp.Op < OpEq || cmp.Op > OpGt {
				return errors.New("unknown compare operator")
			}
		default:
			return fmt.Errorf("unknown compare target %d", cmp.Target)
		}
	}
	return nil
}

// Key and value size limits (the LSM adds its own).
const (
	MaxKeySize   = 4 << 10
	MaxValueSize = 1 << 20
)

// Encode serialises the response.
func (r *Response) Encode() []byte {
	b := codec.AppendUvarint(nil, uint64(r.Code))
	b = codec.AppendBytes(b, []byte(r.Msg))
	if r.Succeeded {
		b = append(b, 1)
	} else {
		b = append(b, 0)
	}
	b = codec.AppendUvarint(b, r.Revision)
	b = codec.AppendUvarint(b, r.Swept)
	b = codec.AppendUvarint(b, uint64(len(r.Results)))
	for _, m := range r.Results {
		b = append(b, byte(m.Kind))
		b = codec.AppendUvarint(b, m.Deleted)
		if m.HadPrev {
			b = append(b, 1)
		} else {
			b = append(b, 0)
		}
		b = codec.AppendBytes(b, m.Prev)
	}
	return b
}

// DecodeResponse parses the output of Response.Encode.
func DecodeResponse(data []byte) (*Response, error) {
	r := codec.NewReader(data)
	out := &Response{Code: uint32(r.Uvarint())}
	out.Msg = string(r.Bytes())
	out.Succeeded = r.Byte() == 1
	out.Revision = r.Uvarint()
	out.Swept = r.Uvarint()
	n := r.Uvarint()
	if r.Err() != nil || n > uint64(len(data)) {
		return nil, errors.New("store: malformed response")
	}
	for i := uint64(0); i < n; i++ {
		m := MutationResult{Kind: MutationKind(r.Byte()), Deleted: r.Uvarint()}
		m.HadPrev = r.Byte() == 1
		m.Prev = dup(r.Bytes())
		out.Results = append(out.Results, m)
	}
	if r.Err() != nil || r.Len() != 0 {
		return nil, errors.New("store: malformed response")
	}
	return out, nil
}

// ---- builders for the common single-key commands ----

// Put builds an unconditional write.
func Put(key, value []byte, ttlNanos int64) *Command {
	return &Command{Kind: CmdTxn, Then: []Mutation{{Kind: MutPut, Key: key, Value: value, TTLNanos: ttlNanos, WantPrev: true}}}
}

// Delete builds an unconditional delete.
func Delete(key []byte) *Command {
	return &Command{Kind: CmdTxn, Then: []Mutation{{Kind: MutDelete, Key: key, WantPrev: true}}}
}

// DeleteRange builds a range delete over [start, end).
func DeleteRange(start, end []byte) *Command {
	return &Command{Kind: CmdTxn, Then: []Mutation{{Kind: MutDeleteRange, Key: start, End: end}}}
}

// CompareAndSwap writes value only if the key currently holds expected. An
// empty expected with mustExist false means "only if absent".
func CompareAndSwap(key, expected, value []byte, mustExist bool) *Command {
	cmp := Compare{Key: key, Target: TargetValue, Op: OpEq, Value: expected}
	if !mustExist {
		cmp = Compare{Key: key, Target: TargetExists, Op: OpEq, Rev: 0}
	}
	return &Command{
		Kind:     CmdTxn,
		Compares: []Compare{cmp},
		Then:     []Mutation{{Kind: MutPut, Key: key, Value: value, WantPrev: true}},
	}
}
