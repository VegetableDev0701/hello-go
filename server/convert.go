package server

import (
	"fmt"
	"time"

	"github.com/VegetableDev0701/hello-go/api"
	"github.com/VegetableDev0701/hello-go/store"
)

func toStoreCompare(c api.Compare) (store.Compare, error) {
	out := store.Compare{Key: c.Key, Value: c.Value, Rev: c.Revision}
	switch c.Target {
	case api.TargetExists:
		out.Target = store.TargetExists
	case api.TargetValue:
		out.Target = store.TargetValue
	case api.TargetModRevision:
		out.Target = store.TargetModRev
	case api.TargetCreateRevision:
		out.Target = store.TargetCreateRev
	default:
		return out, fmt.Errorf("unknown compare target %q", c.Target)
	}
	switch c.Op {
	case api.OpEqual, "":
		out.Op = store.OpEq
	case api.OpNotEq:
		out.Op = store.OpNe
	case api.OpLess:
		out.Op = store.OpLt
	case api.OpGreater:
		out.Op = store.OpGt
	default:
		return out, fmt.Errorf("unknown compare operator %q", c.Op)
	}
	return out, nil
}

func toStoreMutation(m api.Mutation) (store.Mutation, error) {
	out := store.Mutation{Key: m.Key, End: m.End, Value: m.Value, WantPrev: m.Prev}
	if m.TTLMillis < 0 {
		return out, fmt.Errorf("negative ttl")
	}
	out.TTLNanos = m.TTLMillis * int64(time.Millisecond)
	switch m.Type {
	case api.MutPut:
		out.Kind = store.MutPut
	case api.MutDelete:
		out.Kind = store.MutDelete
	case api.MutDeleteRange:
		out.Kind = store.MutDeleteRange
	default:
		return out, fmt.Errorf("unknown mutation type %q", m.Type)
	}
	return out, nil
}

func toStoreMutations(ms []api.Mutation) ([]store.Mutation, error) {
	out := make([]store.Mutation, 0, len(ms))
	for i, m := range ms {
		sm, err := toStoreMutation(m)
		if err != nil {
			return nil, fmt.Errorf("mutation %d: %w", i, err)
		}
		out = append(out, sm)
	}
	return out, nil
}

func toStoreTxn(req *api.TxnRequest) (*store.Command, error) {
	cmd := &store.Command{Kind: store.CmdTxn, ClientID: req.ClientID, Seq: req.Seq}
	for i, c := range req.Compare {
		sc, err := toStoreCompare(c)
		if err != nil {
			return nil, fmt.Errorf("compare %d: %w", i, err)
		}
		cmd.Compares = append(cmd.Compares, sc)
	}
	var err error
	if cmd.Then, err = toStoreMutations(req.Success); err != nil {
		return nil, fmt.Errorf("success: %w", err)
	}
	if cmd.Else, err = toStoreMutations(req.Failure); err != nil {
		return nil, fmt.Errorf("failure: %w", err)
	}
	return cmd, nil
}

func fromStoreKV(kv store.KV, withValue bool) api.KeyValue {
	out := api.KeyValue{Key: kv.Key, ModRevision: kv.ModRev, CreateRevision: kv.CreateRev, ExpiresAtUnixNano: kv.ExpiresAt}
	if withValue {
		out.Value = kv.Value
	}
	return out
}

func mutationName(k store.MutationKind) string {
	switch k {
	case store.MutPut:
		return api.MutPut
	case store.MutDelete:
		return api.MutDelete
	}
	return api.MutDeleteRange
}

func fromStoreResponse(r *store.Response) api.TxnResponse {
	out := api.TxnResponse{Succeeded: r.Succeeded, Revision: r.Revision}
	for _, m := range r.Results {
		out.Results = append(out.Results, api.MutationResult{
			Type: mutationName(m.Kind), Deleted: m.Deleted, HadPrev: m.HadPrev, PrevValue: m.Prev,
		})
	}
	return out
}

func toAPIEvent(ev store.Event) api.Event {
	return api.Event{
		Type: ev.Type.String(), Key: ev.Key, Value: ev.Value,
		Revision: ev.Rev, ModRevision: ev.ModRev, CreateRevision: ev.CreateRev,
	}
}
