package server

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"
)

// auditRecord is one line of the audit log. It records who did what and what
// the result was, never keys or values (unless AuditKeys is set), so the log
// is safe to ship to a log aggregator.
type auditRecord struct {
	Time      time.Time `json:"time"`
	RequestID string    `json:"request_id"`
	Remote    string    `json:"remote"`
	Principal string    `json:"principal,omitempty"`
	Role      string    `json:"role,omitempty"`
	Method    string    `json:"method"`
	Route     string    `json:"route"`
	Path      string    `json:"path,omitempty"`
	Status    int       `json:"status"`
	DurMicros int64     `json:"duration_us"`
}

// auditInfo travels in the request context so the auth layer can tell the audit
// layer who made the call.
type auditInfo struct {
	principal string
	role      Role
}

type auditKey struct{}

// principalOf returns a short, stable, non-reversible identifier for a token.
func principalOf(token string) string {
	sum := sha256.Sum256([]byte(token))
	return "tok-" + hex.EncodeToString(sum[:4])
}

type auditor struct {
	mu   sync.Mutex
	w    io.Writer
	keys bool
}

func (a *auditor) log(r auditRecord) {
	b, err := json.Marshal(r)
	if err != nil {
		return
	}
	a.mu.Lock()
	_, _ = a.w.Write(append(b, '\n'))
	a.mu.Unlock()
}

// worthAuditing selects the requests that change state or manage the cluster,
// plus every authentication failure. Plain reads are not logged.
func worthAuditing(method, route string, status int) bool {
	if status == http.StatusUnauthorized || status == http.StatusForbidden {
		return true
	}
	if strings.Contains(route, "/v1/members") || strings.Contains(route, "/v1/transfer-leader") || strings.Contains(route, "/v1/admin/") {
		return true
	}
	switch method {
	case http.MethodPut, http.MethodDelete, http.MethodPost:
		return true
	}
	return false
}

// withAudit wraps next so qualifying requests are logged after they finish.
func (s *Server) withAudit(next http.Handler) http.Handler {
	if s.audit == nil {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		info := &auditInfo{}
		r = r.WithContext(context.WithValue(r.Context(), auditKey{}, info))
		start := time.Now()
		rec := &statusRecorder{ResponseWriter: w, code: http.StatusOK}
		next.ServeHTTP(rec, r)
		route := r.Pattern
		if route == "" {
			route = "unmatched"
		}
		if !worthAuditing(r.Method, route, rec.code) {
			return
		}
		entry := auditRecord{
			Time: start.UTC(), RequestID: w.Header().Get("X-Request-ID"), Remote: clientAddr(r),
			Principal: info.principal, Method: r.Method, Route: route, Status: rec.code,
			DurMicros: time.Since(start).Microseconds(),
		}
		if info.principal != "" {
			entry.Role = info.role.String()
		}
		if s.audit.keys {
			entry.Path = r.URL.Path
		}
		s.audit.log(entry)
	})
}

// noteAuth lets the auth layer record the caller for the audit log.
func noteAuth(r *http.Request, token string, role Role) {
	if info, ok := r.Context().Value(auditKey{}).(*auditInfo); ok {
		info.principal, info.role = principalOf(token), role
	}
}
