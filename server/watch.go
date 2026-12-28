package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"time"

	"github.com/VegetableDev0701/hello-go/api"
	"github.com/VegetableDev0701/hello-go/store"
)

// handleWatch streams changes as server-sent events. Each event carries its
// revision as the SSE id, so a client that reconnects with Last-Event-ID
// resumes without gaps (or learns the history was compacted).
func (s *Server) handleWatch(w http.ResponseWriter, r *http.Request) {
	rng, err := parseKeyRange(r)
	if err != nil {
		writeError(w, http.StatusBadRequest, api.CodeInvalid, err.Error(), "")
		return
	}
	var from uint64
	if v := r.URL.Query().Get("from"); v != "" {
		if from, err = strconv.ParseUint(v, 10, 64); err != nil {
			writeError(w, http.StatusBadRequest, api.CodeInvalid, "from must be a revision number", "")
			return
		}
	}
	if v := r.Header.Get("Last-Event-ID"); v != "" {
		last, err := strconv.ParseUint(v, 10, 64)
		if err != nil {
			writeError(w, http.StatusBadRequest, api.CodeInvalid, "Last-Event-ID must be a revision number", "")
			return
		}
		from = last + 1
	}
	wt, err := s.cfg.Store.Watch(rng, from)
	if err != nil {
		s.failure(w, r, err)
		return
	}
	rc := http.NewResponseController(w)
	// Streams outlive the server's normal write timeout.
	_ = rc.SetWriteDeadline(time.Time{})

	h := w.Header()
	h.Set("Content-Type", "text/event-stream")
	h.Set("Cache-Control", "no-cache")
	h.Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)
	if _, err := fmt.Fprint(w, ": watching\n\n"); err != nil {
		return
	}
	_ = rc.Flush()

	s.watches.Inc()
	defer s.watches.Dec()
	ctx := r.Context()
	for {
		wctx, cancel := context.WithTimeout(ctx, s.cfg.Heartbeat)
		evs, err := wt.Next(wctx, 256)
		cancel()
		switch {
		case err == nil:
			for _, ev := range evs {
				body, _ := json.Marshal(toAPIEvent(ev))
				if _, err := fmt.Fprintf(w, "id: %d\nevent: %s\ndata: %s\n\n", ev.Rev, ev.Type, body); err != nil {
					return
				}
			}
		case ctx.Err() != nil:
			return // the client went away
		case errors.Is(err, context.DeadlineExceeded):
			if _, err := fmt.Fprint(w, ": ping\n\n"); err != nil {
				return
			}
		case errors.Is(err, store.ErrCompacted):
			body, _ := json.Marshal(&api.Error{Code: api.CodeCompacted, Message: "the watcher fell behind the retained history"})
			fmt.Fprintf(w, "event: compacted\ndata: %s\n\n", body)
			_ = rc.Flush()
			return
		default:
			return
		}
		if err := rc.Flush(); err != nil {
			return
		}
	}
}
