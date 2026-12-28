package server

import (
	"context"
	"errors"
	"net/http"
	"sort"
	"strconv"
	"time"

	"github.com/VegetableDev0701/hello-go/api"
	"github.com/VegetableDev0701/hello-go/replica"
)

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	if err := s.cfg.Replica.Failed(); err != nil {
		writeError(w, http.StatusServiceUnavailable, api.CodeInternal, "replica failed: "+err.Error(), "")
		return
	}
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	_, _ = w.Write([]byte("ok\n"))
}

// handleReady reports whether the node can serve: it knows a leader.
func (s *Server) handleReady(w http.ResponseWriter, r *http.Request) {
	if s.cfg.Replica.Failed() != nil || s.cfg.Replica.Leader() == 0 {
		writeError(w, http.StatusServiceUnavailable, api.CodeNoLeader, "no leader is known", "")
		return
	}
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	_, _ = w.Write([]byte("ready\n"))
}

func (s *Server) handleStatus(w http.ResponseWriter, r *http.Request) {
	st, err := s.cfg.Replica.Status(r.Context())
	if err != nil {
		s.failure(w, r, err)
		return
	}
	stats := s.cfg.Store.Stats()
	out := api.Status{
		NodeID: st.ID, State: st.State.String(), Leader: st.Lead, Term: st.Term,
		Applied: st.Applied, Commit: st.Commit, LastIndex: st.LastIdx, Peers: st.Peers,
		Version: s.cfg.Version,
	}
	for _, n := range stats.LSM.LevelFiles {
		out.LSMFiles = append(out.LSMFiles, n)
	}
	for _, b := range stats.LSM.LevelBytes {
		out.LSMBytes += b
	}
	writeJSON(w, http.StatusOK, out)
}

func (s *Server) memberList(ctx context.Context) (api.MemberList, error) {
	st, err := s.cfg.Replica.Status(ctx)
	if err != nil {
		return api.MemberList{}, err
	}
	out := api.MemberList{Leader: st.Lead}
	for _, id := range st.Peers {
		m := st.Addrs[id]
		out.Members = append(out.Members, api.Member{ID: id, RaftAddr: m.RaftAddr, ClientAddr: m.ClientAddr})
	}
	sort.Slice(out.Members, func(i, j int) bool { return out.Members[i].ID < out.Members[j].ID })
	return out, nil
}

func (s *Server) handleMembers(w http.ResponseWriter, r *http.Request) {
	list, err := s.memberList(r.Context())
	if err != nil {
		s.failure(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, list)
}

func (s *Server) handleAddMember(w http.ResponseWriter, r *http.Request) {
	var req api.AddMemberRequest
	if !decodeBody(w, r, &req) {
		return
	}
	if req.ID == 0 || req.RaftAddr == "" || req.ClientAddr == "" {
		writeError(w, http.StatusBadRequest, api.CodeInvalid, "id, raft_addr and client_addr are required", "")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), s.cfg.ProposeTimeout)
	defer cancel()
	err := s.cfg.Replica.AddMember(ctx, req.ID, replica.Member{RaftAddr: req.RaftAddr, ClientAddr: req.ClientAddr})
	if err != nil {
		s.failure(w, r, err)
		return
	}
	list, err := s.memberList(r.Context())
	if err != nil {
		s.failure(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, list)
}

func (s *Server) handleRemoveMember(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseUint(r.PathValue("id"), 10, 64)
	if err != nil || id == 0 {
		writeError(w, http.StatusBadRequest, api.CodeInvalid, "member id must be a positive integer", "")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), s.cfg.ProposeTimeout)
	defer cancel()
	if err := s.cfg.Replica.RemoveMember(ctx, id); err != nil {
		s.failure(w, r, err)
		return
	}
	list, err := s.memberList(r.Context())
	if err != nil {
		s.failure(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, list)
}

func (s *Server) handleTransfer(w http.ResponseWriter, r *http.Request) {
	var req api.TransferRequest
	if !decodeBody(w, r, &req) {
		return
	}
	if req.To == 0 {
		writeError(w, http.StatusBadRequest, api.CodeInvalid, "to must be a node id", "")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), s.cfg.ProposeTimeout)
	defer cancel()
	if err := s.cfg.Replica.TransferLeadership(ctx, req.To); err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			writeError(w, http.StatusGatewayTimeout, api.CodeTimeout, "the target did not take over in time", "")
			return
		}
		s.failure(w, r, err)
		return
	}
	list, err := s.memberList(r.Context())
	if err != nil {
		s.failure(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, list)
}

// handleCompact flushes and compacts this node's storage engine. It is local
// maintenance: it changes no replicated state and runs on whichever node
// receives it.
func (s *Server) handleCompact(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	if err := s.cfg.Store.Compact(); err != nil {
		s.failure(w, r, err)
		return
	}
	stats := s.cfg.Store.Stats()
	var bytes int64
	for _, b := range stats.LSM.LevelBytes {
		bytes += b
	}
	writeJSON(w, http.StatusOK, api.CompactResponse{
		ElapsedMillis: time.Since(start).Milliseconds(), LSMBytes: bytes, LSMFiles: stats.LSM.LevelFiles[:],
	})
}
