// Package server exposes the replicated store over HTTP: key reads and writes,
// transactions, range queries, server-sent-event watches, cluster management
// and metrics.
package server

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/VegetableDev0701/hello-go/api"
	"github.com/VegetableDev0701/hello-go/internal/metrics"
	"github.com/VegetableDev0701/hello-go/internal/ratelimit"
	"github.com/VegetableDev0701/hello-go/replica"
	"github.com/VegetableDev0701/hello-go/store"
)

// Role is an access level. Higher roles include the lower ones.
type Role int

// Roles.
const (
	RoleNone Role = iota
	RoleRead
	RoleWrite
	RoleAdmin
)

func (r Role) String() string {
	return [...]string{"none", "read", "write", "admin"}[r]
}

// ParseRole converts a name to a Role.
func ParseRole(s string) (Role, error) {
	switch strings.ToLower(s) {
	case "read":
		return RoleRead, nil
	case "write":
		return RoleWrite, nil
	case "admin":
		return RoleAdmin, nil
	}
	return RoleNone, fmt.Errorf("unknown role %q (want read, write or admin)", s)
}

// Config configures a Server.
type Config struct {
	Replica *replica.Replica
	Store   *store.Store
	// Tokens maps bearer tokens to roles. With no tokens the API is open.
	Tokens map[string]Role
	// RateLimit is the sustained requests per second allowed per client
	// address; 0 disables limiting. RateBurst is the bucket size.
	RateLimit float64
	RateBurst int
	// ProposeTimeout bounds a write; ReadTimeout bounds a linearizable read
	// barrier. Defaults 5s.
	ProposeTimeout time.Duration
	ReadTimeout    time.Duration
	// SweepInterval is how often the leader proposes a clock tick that expires
	// TTL keys and idle sessions. Default 1s; negative disables.
	SweepInterval time.Duration
	// Heartbeat is the keep-alive period of watch streams. Default 15s.
	Heartbeat time.Duration
	Version   string
	// Scheme is "http" or "https"; it builds the leader URLs in redirects.
	Scheme   string
	Logger   *slog.Logger
	Registry *metrics.Registry
	// Now supplies timestamps for commands. Default time.Now.
	Now func() time.Time
	// Audit, when set, receives one JSON line per state-changing or
	// administrative request and per authentication failure.
	Audit io.Writer
	// AuditKeys also records the request path (which contains the key).
	AuditKeys bool
}

func (c *Config) fill() {
	if c.ProposeTimeout <= 0 {
		c.ProposeTimeout = 5 * time.Second
	}
	if c.ReadTimeout <= 0 {
		c.ReadTimeout = 5 * time.Second
	}
	if c.SweepInterval == 0 {
		c.SweepInterval = time.Second
	}
	if c.Heartbeat <= 0 {
		c.Heartbeat = 15 * time.Second
	}
	if c.RateBurst <= 0 {
		c.RateBurst = 100
	}
	if c.Logger == nil {
		c.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	if c.Registry == nil {
		c.Registry = metrics.NewRegistry()
	}
	if c.Now == nil {
		c.Now = time.Now
	}
	if c.Version == "" {
		c.Version = "dev"
	}
	if c.Scheme == "" {
		c.Scheme = "http"
	}
}

// Server is the HTTP front end of one node.
type Server struct {
	cfg     Config
	mux     *http.ServeMux
	limiter *ratelimit.Keyed
	audit   *auditor

	reqs     *metrics.CounterVec
	latency  *metrics.HistogramVec
	proposes *metrics.CounterVec
	watches  *metrics.Gauge

	closeOnce sync.Once
	stop      chan struct{}
	wg        sync.WaitGroup
}

// maxBody bounds request bodies: a value plus room for JSON framing.
const maxBody = store.MaxValueSize + 256<<10

// New builds the server and starts its background clock-tick loop.
func New(cfg Config) (*Server, error) {
	cfg.fill()
	if cfg.Replica == nil || cfg.Store == nil {
		return nil, errors.New("server: Replica and Store are required")
	}
	s := &Server{cfg: cfg, mux: http.NewServeMux(), stop: make(chan struct{})}
	if cfg.Audit != nil {
		s.audit = &auditor{w: cfg.Audit, keys: cfg.AuditKeys}
	}
	if cfg.RateLimit > 0 {
		s.limiter = ratelimit.NewKeyed(cfg.RateLimit, cfg.RateBurst, 10000, cfg.Now)
	}
	r := cfg.Registry
	s.reqs = r.NewCounterVec("kv_http_requests_total", "HTTP requests by route and status code.", "route", "code")
	s.latency = r.NewHistogramVec("kv_http_request_duration_seconds", "HTTP request latency by route.", nil, "route")
	s.proposes = r.NewCounterVec("kv_proposals_total", "Raft proposals by outcome.", "outcome")
	s.watches = r.NewGauge("kv_watch_streams", "Open watch streams.")
	r.NewGaugeFunc("kv_applied_index", "Highest applied Raft index.", func() float64 { return float64(cfg.Store.Applied()) })
	r.NewGaugeFunc("kv_raft_term", "Current Raft term.", func() float64 { return float64(cfg.Replica.Term()) })
	r.NewGaugeFunc("kv_is_leader", "1 when this node leads.", func() float64 {
		if cfg.Replica.IsLeader() {
			return 1
		}
		return 0
	})
	r.NewGaugeFunc("kv_lsm_flushes_total", "Memtable flushes.", func() float64 { return float64(cfg.Store.Stats().LSM.Flushes) })
	r.NewGaugeFunc("kv_lsm_compactions_total", "Compactions run.", func() float64 { return float64(cfg.Store.Stats().LSM.Compactions) })
	r.NewGaugeFunc("kv_block_cache_hits_total", "Block cache hits.", func() float64 { return float64(cfg.Store.Stats().LSM.CacheHits) })
	r.NewGaugeFunc("kv_block_cache_misses_total", "Block cache misses.", func() float64 { return float64(cfg.Store.Stats().LSM.CacheMisses) })
	r.NewGaugeFunc("kv_block_cache_bytes", "Bytes held by the block cache.", func() float64 { return float64(cfg.Store.Stats().LSM.CacheBytes) })
	r.NewGaugeFunc("kv_lsm_bytes", "Bytes in sstables.", func() float64 {
		var n int64
		for _, b := range cfg.Store.Stats().LSM.LevelBytes {
			n += b
		}
		return float64(n)
	})

	s.routes()
	if cfg.SweepInterval > 0 {
		s.wg.Add(1)
		go s.sweepLoop()
	}
	return s, nil
}

// Handler returns the full HTTP handler with all middleware installed.
func (s *Server) Handler() http.Handler {
	return s.instrument(s.withAudit(s.rateLimit(strictQuery(s.mux))))
}

// strictQuery rejects malformed query strings. Go's r.URL.Query silently drops
// pairs it cannot parse, which would turn a damaged filter into "no filter".
func strictQuery(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.RawQuery != "" {
			if _, err := url.ParseQuery(r.URL.RawQuery); err != nil {
				writeError(w, http.StatusBadRequest, api.CodeInvalid, "malformed query string: "+err.Error(), "")
				return
			}
		}
		next.ServeHTTP(w, r)
	})
}

// Close stops background work. It does not stop the replica.
func (s *Server) Close() {
	s.closeOnce.Do(func() { close(s.stop) })
	s.wg.Wait()
}

func (s *Server) routes() {
	m := s.mux
	m.HandleFunc("GET /healthz", s.handleHealth)
	m.HandleFunc("GET /readyz", s.handleReady)
	m.Handle("GET /metrics", s.auth(RoleRead, s.cfg.Registry.Handler()))

	m.Handle("GET /v1/kv/{key...}", s.auth(RoleRead, http.HandlerFunc(s.handleGet)))
	m.Handle("HEAD /v1/kv/{key...}", s.auth(RoleRead, http.HandlerFunc(s.handleGet)))
	m.Handle("PUT /v1/kv/{key...}", s.auth(RoleWrite, http.HandlerFunc(s.handlePut)))
	m.Handle("DELETE /v1/kv/{key...}", s.auth(RoleWrite, http.HandlerFunc(s.handleDelete)))
	m.Handle("GET /v1/range", s.auth(RoleRead, http.HandlerFunc(s.handleRange)))
	m.Handle("POST /v1/txn", s.auth(RoleWrite, http.HandlerFunc(s.handleTxn)))
	m.Handle("POST /v1/delete_range", s.auth(RoleWrite, http.HandlerFunc(s.handleDeleteRange)))
	m.Handle("GET /v1/watch", s.auth(RoleRead, http.HandlerFunc(s.handleWatch)))

	m.Handle("GET /v1/status", s.auth(RoleRead, http.HandlerFunc(s.handleStatus)))
	m.Handle("GET /v1/members", s.auth(RoleRead, http.HandlerFunc(s.handleMembers)))
	m.Handle("POST /v1/members", s.auth(RoleAdmin, http.HandlerFunc(s.handleAddMember)))
	m.Handle("DELETE /v1/members/{id}", s.auth(RoleAdmin, http.HandlerFunc(s.handleRemoveMember)))
	m.Handle("POST /v1/transfer-leader", s.auth(RoleAdmin, http.HandlerFunc(s.handleTransfer)))
	m.Handle("POST /v1/admin/compact", s.auth(RoleAdmin, http.HandlerFunc(s.handleCompact)))
}

// ---- middleware ----

type statusRecorder struct {
	http.ResponseWriter
	code  int
	wrote bool
}

func (w *statusRecorder) WriteHeader(code int) {
	if !w.wrote {
		w.code, w.wrote = code, true
	}
	w.ResponseWriter.WriteHeader(code)
}

func (w *statusRecorder) Write(b []byte) (int, error) {
	if !w.wrote {
		w.code, w.wrote = http.StatusOK, true
	}
	return w.ResponseWriter.Write(b)
}

// Flush lets streaming handlers push data through the recorder.
func (w *statusRecorder) Flush() {
	if f, ok := w.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

func (w *statusRecorder) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (s *Server) instrument(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		id := r.Header.Get(api.HeaderRequestID)
		if id == "" {
			id = newRequestID()
		}
		w.Header().Set(api.HeaderRequestID, id)
		rec := &statusRecorder{ResponseWriter: w, code: http.StatusOK}
		next.ServeHTTP(rec, r)
		route := r.Pattern
		if route == "" {
			route = "unmatched"
		}
		s.reqs.With(route, fmt.Sprint(rec.code)).Inc()
		s.latency.With(route).Observe(time.Since(start).Seconds())
		s.cfg.Logger.Debug("request", "id", id, "method", r.Method, "path", r.URL.Path, "code", rec.code, "dur", time.Since(start))
	})
}

func (s *Server) rateLimit(next http.Handler) http.Handler {
	if s.limiter == nil {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/healthz" && !s.limiter.Allow(clientAddr(r)) {
			w.Header().Set("Retry-After", "1")
			writeError(w, http.StatusTooManyRequests, api.CodeRateLimited, "too many requests", "")
			return
		}
		next.ServeHTTP(w, r)
	})
}

func clientAddr(r *http.Request) string {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return r.RemoteAddr
	}
	return host
}

// auth enforces a minimum role. With no tokens configured everything is allowed.
func (s *Server) auth(min Role, next http.Handler) http.Handler {
	if len(s.cfg.Tokens) == 0 {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		tok, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		if !ok || tok == "" {
			w.Header().Set("WWW-Authenticate", `Bearer realm="kv"`)
			writeError(w, http.StatusUnauthorized, api.CodeUnauthorized, "missing bearer token", "")
			return
		}
		role := s.roleFor(tok)
		if role == RoleNone {
			w.Header().Set("WWW-Authenticate", `Bearer realm="kv"`)
			writeError(w, http.StatusUnauthorized, api.CodeUnauthorized, "unknown token", "")
			return
		}
		noteAuth(r, tok, role)
		if role < min {
			writeError(w, http.StatusForbidden, api.CodeForbidden, fmt.Sprintf("this endpoint needs the %s role", min), "")
			return
		}
		next.ServeHTTP(w, r)
	})
}

// roleFor looks a token up without leaking, through timing, which prefix matched.
func (s *Server) roleFor(tok string) Role {
	role := RoleNone
	for known, r := range s.cfg.Tokens {
		if subtle.ConstantTimeCompare([]byte(known), []byte(tok)) == 1 {
			role = r
		}
	}
	return role
}

// ---- helpers ----

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, code, msg, leader string) {
	writeJSON(w, status, &api.Error{Code: code, Message: msg, Leader: leader})
}

func decodeBody(w http.ResponseWriter, r *http.Request, v any) bool {
	r.Body = http.MaxBytesReader(w, r.Body, maxBody)
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		var mbe *http.MaxBytesError
		if errors.As(err, &mbe) {
			writeError(w, http.StatusRequestEntityTooLarge, api.CodeTooLarge, "request body too large", "")
		} else {
			writeError(w, http.StatusBadRequest, api.CodeInvalid, "malformed JSON body: "+err.Error(), "")
		}
		return false
	}
	return true
}

// failure maps an internal error to an HTTP response. Followers redirect
// requests they cannot serve to the leader when they know it.
func (s *Server) failure(w http.ResponseWriter, r *http.Request, err error) {
	var nl *replica.NotLeaderError
	switch {
	case errors.As(err, &nl):
		if nl.LeaderAddr != "" {
			loc := s.cfg.Scheme + "://" + nl.LeaderAddr + r.URL.RequestURI()
			w.Header().Set("Location", loc)
			writeError(w, http.StatusTemporaryRedirect, api.CodeNotLeader, "this node is not the leader", nl.LeaderAddr)
			return
		}
		w.Header().Set("Retry-After", "1")
		writeError(w, http.StatusServiceUnavailable, api.CodeNoLeader, "no leader is known yet", "")
	case errors.Is(err, context.DeadlineExceeded):
		writeError(w, http.StatusGatewayTimeout, api.CodeTimeout, "the request timed out", "")
	case errors.Is(err, context.Canceled):
		writeError(w, 499, api.CodeTimeout, "the client went away", "")
	case errors.Is(err, replica.ErrDropped):
		w.Header().Set("Retry-After", "1")
		writeError(w, http.StatusServiceUnavailable, api.CodeUnavailable, "leadership changed before the write committed; retry with the same client id and sequence number", "")
	case errors.Is(err, replica.ErrStopped):
		writeError(w, http.StatusServiceUnavailable, api.CodeUnavailable, "node is shutting down", "")
	case errors.Is(err, store.ErrCompacted):
		writeError(w, http.StatusGone, api.CodeCompacted, "that revision is no longer retained; re-read and watch from the latest revision", "")
	default:
		s.cfg.Logger.Error("request failed", "path", r.URL.Path, "err", err)
		writeError(w, http.StatusInternalServerError, api.CodeInternal, err.Error(), "")
	}
}

func newRequestID() string {
	var b [8]byte
	n := time.Now().UnixNano()
	for i := range b {
		b[i] = byte(n >> (8 * i))
		n = n*6364136223846793005 + 1442695040888963407
	}
	return fmt.Sprintf("%x", b)
}

// propose replicates a command and decodes the state machine's answer.
func (s *Server) propose(ctx context.Context, cmd *store.Command) (*store.Response, error) {
	if err := cmd.Validate(); err != nil {
		return nil, &badRequest{err}
	}
	cmd.Now = s.cfg.Now().UnixNano()
	ctx, cancel := context.WithTimeout(ctx, s.cfg.ProposeTimeout)
	defer cancel()
	raw, err := s.cfg.Replica.Propose(ctx, cmd.Encode())
	if err != nil {
		s.proposes.With("error").Inc()
		return nil, err
	}
	resp, err := store.DecodeResponse(raw)
	if err != nil {
		return nil, err
	}
	s.proposes.With("ok").Inc()
	return resp, nil
}

type badRequest struct{ error }

// ---- background clock tick ----

// sweepLoop makes the leader propose a Sweep command periodically. It advances
// the store's logical clock so TTLs fire even when no client writes.
func (s *Server) sweepLoop() {
	defer s.wg.Done()
	t := time.NewTicker(s.cfg.SweepInterval)
	defer t.Stop()
	for {
		select {
		case <-s.stop:
			return
		case <-t.C:
			if !s.cfg.Replica.IsLeader() {
				continue
			}
			ctx, cancel := context.WithTimeout(context.Background(), s.cfg.ProposeTimeout)
			_, err := s.cfg.Replica.Propose(ctx, (&store.Command{Kind: store.CmdSweep, Now: s.cfg.Now().UnixNano()}).Encode())
			cancel()
			if err != nil && !errors.Is(err, context.DeadlineExceeded) {
				var nl *replica.NotLeaderError
				if !errors.As(err, &nl) && !errors.Is(err, replica.ErrDropped) && !errors.Is(err, replica.ErrStopped) {
					s.cfg.Logger.Warn("sweep failed", "err", err)
				}
			}
		}
	}
}
