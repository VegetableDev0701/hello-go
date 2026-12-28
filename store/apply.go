package store

import (
	"bytes"
	"errors"
	"fmt"
	"sort"

	"github.com/VegetableDev0701/hello-go/lsm"
)

// MaxRangeDelete bounds how many keys one range delete removes, so a single
// command cannot stall the apply loop. Clients repeat until Deleted is smaller.
const MaxRangeDelete = 100_000

// maxCachedResponse bounds the response bytes remembered per client session.
const maxCachedResponse = 8 << 10

// Apply executes the command stored at the given log index. It implements
// replica.StateMachine and must be deterministic: it may use only the command,
// the database contents and the logical clock.
func (s *Store) Apply(index uint64, data []byte) []byte {
	s.mu.Lock()
	defer s.mu.Unlock()
	resp, events := s.applyLocked(index, data)
	s.events.append(events)
	s.events.advance(index)
	return resp.Encode()
}

func (s *Store) applyLocked(index uint64, data []byte) (*Response, []Event) {
	var batch lsm.Batch
	finish := func(resp *Response, events []Event) (*Response, []Event) {
		putUint64(&batch, metaApplied, index)
		putUint64(&batch, metaClock, uint64(s.clock))
		if err := s.db.Write(&batch); err != nil {
			// The state machine cannot continue without its database; a
			// restart replays from the last durable applied index.
			panic(fmt.Sprintf("store: writing applied batch at index %d: %v", index, err))
		}
		s.applied = index
		return resp, events
	}

	cmd, err := DecodeCommand(data)
	if err != nil {
		return finish(&Response{Code: CodeInvalid, Msg: err.Error(), Revision: index}, nil)
	}
	if cmd.Now > s.clock {
		s.clock = cmd.Now
	}
	switch cmd.Kind {
	case CmdSweep:
		resp, events := s.sweep(index, &batch)
		return finish(resp, events)
	default:
		if err := cmd.Validate(); err != nil {
			return finish(&Response{Code: CodeInvalid, Msg: err.Error(), Revision: index}, nil)
		}
	}

	// Retried commands: answer from the session instead of running twice.
	var sess session
	if cmd.ClientID != 0 && cmd.Seq != 0 {
		sess, _, err = s.loadSession(cmd.ClientID)
		if err != nil {
			panic(fmt.Sprintf("store: reading session: %v", err))
		}
		switch {
		case cmd.Seq == sess.LastSeq && sess.Response != nil:
			if cached, err := DecodeResponse(sess.Response); err == nil {
				return finish(cached, nil)
			}
		case cmd.Seq < sess.LastSeq:
			return finish(&Response{Code: CodeStaleSeq, Msg: "sequence number already superseded", Revision: index}, nil)
		}
	}

	resp, events := s.execTxn(index, cmd, &batch)

	if cmd.ClientID != 0 && cmd.Seq != 0 {
		cached := resp.Encode()
		if len(cached) > maxCachedResponse {
			cached = (&Response{Code: resp.Code, Succeeded: resp.Succeeded, Revision: resp.Revision}).Encode()
		}
		batch.Put(sessionKey(cmd.ClientID), session{LastSeq: cmd.Seq, LastTime: s.clock, Response: cached}.encode())
	}
	return finish(resp, events)
}

// ---- transaction execution ----

type pendingWrite struct {
	rec     record
	deleted bool
}

// view lets a transaction read its own uncommitted writes.
type view struct {
	s      *Store
	writes map[string]*pendingWrite
	orig   map[string]*record // records as stored before the transaction, expired ones included
}

func newView(s *Store) *view {
	return &view{s: s, writes: map[string]*pendingWrite{}, orig: map[string]*record{}}
}

// raw reads the stored record regardless of expiry and remembers it as the
// original of this key.
func (v *view) raw(key []byte) *record {
	k := string(key)
	if r, ok := v.orig[k]; ok {
		return r
	}
	b, err := v.s.db.Get(dataKey(key))
	var r *record
	switch {
	case err == nil:
		rec, derr := decodeRecord(b)
		if derr != nil {
			panic(fmt.Sprintf("store: corrupt record for %q: %v", key, derr))
		}
		r = &rec
	case errors.Is(err, lsm.ErrNotFound):
	default:
		panic(fmt.Sprintf("store: reading %q: %v", key, err))
	}
	v.orig[k] = r
	return r
}

// get returns the live record as seen by the transaction.
func (v *view) get(key []byte) (record, bool) {
	if w, ok := v.writes[string(key)]; ok {
		if w.deleted {
			return record{}, false
		}
		return w.rec, true
	}
	r := v.raw(key)
	if r == nil || r.expired(v.s.clock) {
		return record{}, false
	}
	return *r, true
}

func (v *view) put(key []byte, rec record) { v.writes[string(key)] = &pendingWrite{rec: rec} }
func (v *view) del(key []byte)             { v.writes[string(key)] = &pendingWrite{deleted: true} }

// keysIn lists the keys of a range visible to the transaction, sorted, up to limit.
func (v *view) keysIn(start, end []byte, limit int) [][]byte {
	hi := prefixEnd(spaceData)
	if len(end) > 0 {
		hi = dataKey(end)
	}
	seen := map[string]bool{}
	var keys [][]byte
	it, err := v.s.db.NewIterator(dataKey(start), hi)
	if err != nil {
		panic(fmt.Sprintf("store: iterating for range delete: %v", err))
	}
	for it.Next() {
		k := userKey(it.Entry().Key)
		seen[string(k)] = true
		keys = append(keys, dup(k))
	}
	if err := it.Err(); err != nil {
		panic(fmt.Sprintf("store: iterating for range delete: %v", err))
	}
	it.Close()
	for k, w := range v.writes {
		if !seen[k] && !w.deleted && (len(start) == 0 || bytes.Compare([]byte(k), start) >= 0) && (len(end) == 0 || bytes.Compare([]byte(k), end) < 0) {
			keys = append(keys, []byte(k))
		}
	}
	sort.Slice(keys, func(i, j int) bool { return bytes.Compare(keys[i], keys[j]) < 0 })
	if limit > 0 && len(keys) > limit {
		keys = keys[:limit]
	}
	return keys
}

func (s *Store) evalCompare(v *view, c Compare) bool {
	rec, ok := v.get(c.Key)
	switch c.Target {
	case TargetExists:
		want := c.Rev == 1
		if c.Op == OpEq {
			return ok == want
		}
		return ok != want
	case TargetValue:
		eq := ok && bytes.Equal(rec.Value, c.Value)
		if c.Op == OpEq {
			return eq
		}
		return !eq
	}
	var have uint64
	if ok {
		have = rec.ModRev
		if c.Target == TargetCreateRev {
			have = rec.CreateRev
		}
	}
	switch c.Op {
	case OpEq:
		return have == c.Rev
	case OpNe:
		return have != c.Rev
	case OpLt:
		return have < c.Rev
	default:
		return have > c.Rev
	}
}

func (s *Store) execTxn(index uint64, cmd *Command, batch *lsm.Batch) (*Response, []Event) {
	v := newView(s)
	ok := true
	for _, c := range cmd.Compares {
		if !s.evalCompare(v, c) {
			ok = false
			break
		}
	}
	branch := cmd.Then
	if !ok {
		branch = cmd.Else
	}
	resp := &Response{Succeeded: ok, Revision: index}
	var events []Event
	for _, m := range branch {
		res := MutationResult{Kind: m.Kind}
		switch m.Kind {
		case MutPut:
			prev, had := v.get(m.Key)
			if m.WantPrev && had {
				res.Prev, res.HadPrev = prev.Value, true
			}
			rec := record{ModRev: index, CreateRev: index, Value: m.Value}
			if had {
				rec.CreateRev = prev.CreateRev
			}
			if m.TTLNanos > 0 {
				rec.Expiry = s.clock + m.TTLNanos
			}
			v.put(m.Key, rec)
			events = append(events, Event{Rev: index, Type: EventPut, Key: m.Key, Value: m.Value, ModRev: rec.ModRev, CreateRev: rec.CreateRev})
		case MutDelete:
			prev, had := v.get(m.Key)
			if had {
				res.Deleted = 1
				if m.WantPrev {
					res.Prev, res.HadPrev = prev.Value, true
				}
				v.del(m.Key)
				events = append(events, Event{Rev: index, Type: EventDelete, Key: m.Key})
			}
		case MutDeleteRange:
			for _, k := range v.keysIn(m.Key, m.End, MaxRangeDelete) {
				if _, had := v.get(k); had {
					res.Deleted++
					events = append(events, Event{Rev: index, Type: EventDelete, Key: k})
				}
				v.del(k)
			}
		}
		resp.Results = append(resp.Results, res)
	}
	v.flush(batch)
	return resp, events
}

// flush writes the transaction's effects, keeping the expiry index in step.
func (v *view) flush(b *lsm.Batch) {
	keys := make([]string, 0, len(v.writes))
	for k := range v.writes {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		w := v.writes[k]
		key := []byte(k)
		old := v.raw(key)
		if old != nil && old.Expiry != 0 {
			b.Delete(expiryKey(old.Expiry, key))
		}
		if w.deleted {
			if old != nil {
				b.Delete(dataKey(key))
			}
			continue
		}
		b.Put(dataKey(key), w.rec.encode())
		if w.rec.Expiry != 0 {
			b.Put(expiryKey(w.rec.Expiry, key), nil)
		}
	}
}

// ---- sessions ----

func (s *Store) loadSession(client uint64) (session, bool, error) {
	raw, err := s.db.Get(sessionKey(client))
	if errors.Is(err, lsm.ErrNotFound) {
		return session{}, false, nil
	}
	if err != nil {
		return session{}, false, err
	}
	sess, err := decodeSession(raw)
	return sess, err == nil, err
}

// ---- expiry ----

// sweep removes keys whose TTL has passed and sessions that went idle.
func (s *Store) sweep(index uint64, batch *lsm.Batch) (*Response, []Event) {
	resp := &Response{Succeeded: true, Revision: index}
	var events []Event

	// Expired keys: the index is ordered by deadline.
	lo := []byte{spaceExpiry}
	hi := expiryKey(s.clock+1, nil)
	it, err := s.db.NewIterator(lo, hi)
	if err != nil {
		panic(fmt.Sprintf("store: sweep iterator: %v", err))
	}
	for n := 0; it.Next() && n < s.opts.SweepBatch; n++ {
		expiry, key, ok := parseExpiryKey(it.Entry().Key)
		if !ok {
			continue
		}
		key = dup(key)
		batch.Delete(expiryKey(expiry, key))
		raw, err := s.db.Get(dataKey(key))
		if err != nil {
			continue // already gone
		}
		rec, err := decodeRecord(raw)
		if err != nil || rec.Expiry != expiry {
			continue // overwritten with a different deadline since
		}
		batch.Delete(dataKey(key))
		events = append(events, Event{Rev: index, Type: EventExpire, Key: key})
		resp.Swept++
	}
	if err := it.Err(); err != nil {
		panic(fmt.Sprintf("store: sweep iterator: %v", err))
	}
	it.Close()

	// Idle sessions.
	cutoff := s.clock - s.opts.SessionTTL.Nanoseconds()
	sit, err := s.db.NewIterator([]byte{spaceSession}, prefixEnd(spaceSession))
	if err != nil {
		panic(fmt.Sprintf("store: session iterator: %v", err))
	}
	for n := 0; sit.Next() && n < s.opts.SweepBatch; n++ {
		sess, err := decodeSession(sit.Entry().Value)
		if err == nil && sess.LastTime >= cutoff {
			continue
		}
		batch.Delete(dup(sit.Entry().Key))
		resp.Swept++
	}
	sit.Close()
	return resp, events
}
