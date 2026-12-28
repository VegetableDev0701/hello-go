package server

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"time"

	"github.com/VegetableDev0701/hello-go/api"
	"github.com/VegetableDev0701/hello-go/store"
)

// bytesParam reads a query parameter that may also be given base64 encoded as
// name_b64, which is how binary keys are passed.
func bytesParam(r *http.Request, name string) ([]byte, bool, error) {
	q := r.URL.Query()
	if q.Has(name + "_b64") {
		b, err := base64.StdEncoding.DecodeString(q.Get(name + "_b64"))
		if err != nil {
			b, err = base64.RawURLEncoding.DecodeString(q.Get(name + "_b64"))
		}
		if err != nil {
			return nil, true, fmt.Errorf("%s_b64 is not valid base64", name)
		}
		return b, true, nil
	}
	if q.Has(name) {
		return []byte(q.Get(name)), true, nil
	}
	return nil, false, nil
}

// parseKeyRange builds the range a request addresses: key, prefix, or
// start/end; with none of them, every key.
func parseKeyRange(r *http.Request) (store.KeyRange, error) {
	if k, ok, err := bytesParam(r, "key"); err != nil {
		return store.KeyRange{}, err
	} else if ok {
		return store.Single(k), nil
	}
	if p, ok, err := bytesParam(r, "prefix"); err != nil {
		return store.KeyRange{}, err
	} else if ok {
		return store.Prefix(p), nil
	}
	start, _, err := bytesParam(r, "start")
	if err != nil {
		return store.KeyRange{}, err
	}
	end, _, err := bytesParam(r, "end")
	if err != nil {
		return store.KeyRange{}, err
	}
	return store.KeyRange{Start: start, End: end}, nil
}

// readGate applies the consistency level of a read. A linearizable read waits
// for a leadership-confirmed barrier; followers redirect to the leader.
func (s *Server) readGate(w http.ResponseWriter, r *http.Request) bool {
	switch r.URL.Query().Get("consistency") {
	case "", "linearizable":
		ctx, cancel := context.WithTimeout(r.Context(), s.cfg.ReadTimeout)
		defer cancel()
		if err := s.cfg.Replica.ReadBarrier(ctx); err != nil {
			s.failure(w, r, err)
			return false
		}
	case "serializable", "stale":
		w.Header().Set(api.HeaderStale, "true")
	default:
		writeError(w, http.StatusBadRequest, api.CodeInvalid, "consistency must be linearizable or serializable", "")
		return false
	}
	return true
}

func (s *Server) handleGet(w http.ResponseWriter, r *http.Request) {
	key := r.PathValue("key")
	if key == "" {
		writeError(w, http.StatusBadRequest, api.CodeInvalid, "empty key", "")
		return
	}
	if !s.readGate(w, r) {
		return
	}
	kv, ok, err := s.cfg.Store.Get([]byte(key))
	if err != nil {
		s.failure(w, r, err)
		return
	}
	w.Header().Set(api.HeaderRevision, strconv.FormatUint(s.cfg.Store.Applied(), 10))
	if !ok {
		writeError(w, http.StatusNotFound, api.CodeNotFound, "key not found", "")
		return
	}
	h := w.Header()
	h.Set("Content-Type", "application/octet-stream")
	h.Set("Content-Length", strconv.Itoa(len(kv.Value)))
	h.Set(api.HeaderModRevision, strconv.FormatUint(kv.ModRev, 10))
	h.Set(api.HeaderCreateRevision, strconv.FormatUint(kv.CreateRev, 10))
	if kv.ExpiresAt != 0 {
		h.Set(api.HeaderExpiresAt, strconv.FormatInt(kv.ExpiresAt, 10))
	}
	w.WriteHeader(http.StatusOK)
	if r.Method != http.MethodHead {
		_, _ = w.Write(kv.Value)
	}
}

// sessionFromHeaders reads the optional exactly-once identifiers.
func sessionFromHeaders(r *http.Request) (client, seq uint64, err error) {
	if v := r.Header.Get(api.HeaderClientID); v != "" {
		if client, err = strconv.ParseUint(v, 10, 64); err != nil {
			return 0, 0, fmt.Errorf("%s: %w", api.HeaderClientID, err)
		}
	}
	if v := r.Header.Get(api.HeaderSeq); v != "" {
		if seq, err = strconv.ParseUint(v, 10, 64); err != nil {
			return 0, 0, fmt.Errorf("%s: %w", api.HeaderSeq, err)
		}
	}
	return client, seq, nil
}

func parseTTL(r *http.Request) (time.Duration, error) {
	q := r.URL.Query()
	if v := q.Get("ttl"); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil || d < 0 {
			return 0, fmt.Errorf("ttl must be a positive duration such as 30s")
		}
		return d, nil
	}
	if v := q.Get("ttl_ms"); v != "" {
		n, err := strconv.ParseInt(v, 10, 64)
		if err != nil || n < 0 {
			return 0, fmt.Errorf("ttl_ms must be a non-negative integer")
		}
		return time.Duration(n) * time.Millisecond, nil
	}
	return 0, nil
}

func (s *Server) handlePut(w http.ResponseWriter, r *http.Request) {
	key := r.PathValue("key")
	if key == "" {
		writeError(w, http.StatusBadRequest, api.CodeInvalid, "empty key", "")
		return
	}
	if len(key) > store.MaxKeySize {
		writeError(w, http.StatusRequestEntityTooLarge, api.CodeTooLarge, "key too large", "")
		return
	}
	ttl, err := parseTTL(r)
	if err != nil {
		writeError(w, http.StatusBadRequest, api.CodeInvalid, err.Error(), "")
		return
	}
	client, seq, err := sessionFromHeaders(r)
	if err != nil {
		writeError(w, http.StatusBadRequest, api.CodeInvalid, err.Error(), "")
		return
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, store.MaxValueSize+1))
	if err != nil || len(body) > store.MaxValueSize {
		writeError(w, http.StatusRequestEntityTooLarge, api.CodeTooLarge, fmt.Sprintf("value larger than %d bytes", store.MaxValueSize), "")
		return
	}

	cmd := store.Put([]byte(key), body, ttl.Nanoseconds())
	cmd.ClientID, cmd.Seq = client, seq
	q := r.URL.Query()
	if q.Get("if_absent") == "true" {
		cmd.Compares = append(cmd.Compares, store.Compare{Key: []byte(key), Target: store.TargetExists, Op: store.OpEq, Rev: 0})
	}
	if v := q.Get("if_mod_revision"); v != "" {
		rev, err := strconv.ParseUint(v, 10, 64)
		if err != nil {
			writeError(w, http.StatusBadRequest, api.CodeInvalid, "if_mod_revision must be an unsigned integer", "")
			return
		}
		cmd.Compares = append(cmd.Compares, store.Compare{Key: []byte(key), Target: store.TargetModRev, Op: store.OpEq, Rev: rev})
	}
	s.respondWrite(w, r, cmd, func(resp *store.Response) any {
		out := api.PutResponse{Revision: resp.Revision}
		if len(resp.Results) > 0 {
			out.HadPrev, out.PrevValue = resp.Results[0].HadPrev, resp.Results[0].Prev
		}
		return out
	})
}

func (s *Server) handleDelete(w http.ResponseWriter, r *http.Request) {
	key := r.PathValue("key")
	if key == "" {
		writeError(w, http.StatusBadRequest, api.CodeInvalid, "empty key", "")
		return
	}
	client, seq, err := sessionFromHeaders(r)
	if err != nil {
		writeError(w, http.StatusBadRequest, api.CodeInvalid, err.Error(), "")
		return
	}
	cmd := store.Delete([]byte(key))
	cmd.ClientID, cmd.Seq = client, seq
	s.respondWrite(w, r, cmd, func(resp *store.Response) any {
		out := api.DeleteResponse{Revision: resp.Revision}
		if len(resp.Results) > 0 {
			out.Deleted = resp.Results[0].Deleted
		}
		return out
	})
}

// respondWrite proposes cmd and writes the outcome. A failed precondition is
// reported as 412 so clients can tell it from an error.
func (s *Server) respondWrite(w http.ResponseWriter, r *http.Request, cmd *store.Command, render func(*store.Response) any) {
	resp, err := s.propose(r.Context(), cmd)
	if err != nil {
		var br *badRequest
		if errors.As(err, &br) {
			writeError(w, http.StatusBadRequest, api.CodeInvalid, br.Error(), "")
			return
		}
		s.failure(w, r, err)
		return
	}
	if !s.storeResponseOK(w, resp) {
		return
	}
	if !resp.Succeeded {
		writeError(w, http.StatusPreconditionFailed, api.CodePrecondition, "the precondition did not hold", "")
		return
	}
	w.Header().Set(api.HeaderRevision, strconv.FormatUint(resp.Revision, 10))
	writeJSON(w, http.StatusOK, render(resp))
}

// storeResponseOK turns the state machine's own error codes into HTTP errors.
func (s *Server) storeResponseOK(w http.ResponseWriter, resp *store.Response) bool {
	switch resp.Code {
	case store.CodeOK:
		return true
	case store.CodeStaleSeq:
		writeError(w, http.StatusConflict, api.CodeStaleSequence, resp.Msg, "")
	default:
		writeError(w, http.StatusBadRequest, api.CodeInvalid, resp.Msg, "")
	}
	return false
}

func (s *Server) handleRange(w http.ResponseWriter, r *http.Request) {
	rng, err := parseKeyRange(r)
	if err != nil {
		writeError(w, http.StatusBadRequest, api.CodeInvalid, err.Error(), "")
		return
	}
	limit := 0
	if v := r.URL.Query().Get("limit"); v != "" {
		if limit, err = strconv.Atoi(v); err != nil || limit < 0 {
			writeError(w, http.StatusBadRequest, api.CodeInvalid, "limit must be a non-negative integer", "")
			return
		}
	}
	keysOnly := r.URL.Query().Get("keys_only") == "true"
	if !s.readGate(w, r) {
		return
	}
	res, err := s.cfg.Store.Range(rng, limit, keysOnly)
	if err != nil {
		s.failure(w, r, err)
		return
	}
	out := api.RangeResponse{More: res.More, Revision: res.Revision, KVs: make([]api.KeyValue, 0, len(res.KVs))}
	for _, kv := range res.KVs {
		out.KVs = append(out.KVs, fromStoreKV(kv, !keysOnly))
	}
	writeJSON(w, http.StatusOK, out)
}

func (s *Server) handleTxn(w http.ResponseWriter, r *http.Request) {
	var req api.TxnRequest
	if !decodeBody(w, r, &req) {
		return
	}
	cmd, err := toStoreTxn(&req)
	if err != nil {
		writeError(w, http.StatusBadRequest, api.CodeInvalid, err.Error(), "")
		return
	}
	resp, err := s.propose(r.Context(), cmd)
	if err != nil {
		var br *badRequest
		if errors.As(err, &br) {
			writeError(w, http.StatusBadRequest, api.CodeInvalid, br.Error(), "")
			return
		}
		s.failure(w, r, err)
		return
	}
	if !s.storeResponseOK(w, resp) {
		return
	}
	w.Header().Set(api.HeaderRevision, strconv.FormatUint(resp.Revision, 10))
	writeJSON(w, http.StatusOK, fromStoreResponse(resp))
}

func (s *Server) handleDeleteRange(w http.ResponseWriter, r *http.Request) {
	var req api.DeleteRangeRequest
	if !decodeBody(w, r, &req) {
		return
	}
	var rng store.KeyRange
	switch {
	case req.Prefix:
		rng = store.Prefix(req.Start)
	case len(req.End) == 0:
		rng = store.Single(req.Start)
	default:
		rng = store.KeyRange{Start: req.Start, End: req.End}
	}
	start := rng.Start
	if len(start) == 0 {
		start = []byte{0} // the smallest possible key
	}
	cmd := &store.Command{
		Kind: store.CmdTxn, ClientID: req.ClientID, Seq: req.Seq,
		Then: []store.Mutation{{Kind: store.MutDeleteRange, Key: start, End: rng.End}},
	}
	s.respondWrite(w, r, cmd, func(resp *store.Response) any {
		out := api.DeleteResponse{Revision: resp.Revision}
		if len(resp.Results) > 0 {
			out.Deleted = resp.Results[0].Deleted
			out.More = out.Deleted >= store.MaxRangeDelete
		}
		return out
	})
}
