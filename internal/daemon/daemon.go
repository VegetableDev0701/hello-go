// Package daemon wires a complete node together from a Config: the LSM-backed
// store, the Raft replica, the TCP peer transport and the HTTP API, and shuts
// them down in the right order.
package daemon

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/http/pprof"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/VegetableDev0701/hello-go/internal/config"
	"github.com/VegetableDev0701/hello-go/lsm"
	"github.com/VegetableDev0701/hello-go/replica"
	"github.com/VegetableDev0701/hello-go/server"
	"github.com/VegetableDev0701/hello-go/store"
	"github.com/VegetableDev0701/hello-go/transport"
)

// Version is reported by /v1/status; the build can override it.
var Version = "dev"

// Daemon is a running node.
type Daemon struct {
	cfg   *config.Config
	log   *slog.Logger
	store *store.Store
	tr    *transport.TCP
	rep   *replica.Replica
	srv   *server.Server
	http  *http.Server
	ln    net.Listener

	audit    *os.File
	pprofSrv *http.Server
	pprofLn  net.Listener

	stopOnce sync.Once
	serveErr chan error
}

// ParseLevel converts a level name to a slog level.
func ParseLevel(s string) slog.Level {
	switch strings.ToLower(s) {
	case "debug":
		return slog.LevelDebug
	case "warn":
		return slog.LevelWarn
	case "error":
		return slog.LevelError
	}
	return slog.LevelInfo
}

// Start builds and starts a node. The caller must call Stop.
func Start(cfg *config.Config, logger *slog.Logger) (*Daemon, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if logger == nil {
		logger = slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: ParseLevel(cfg.LogLevel)}))
	}
	d := &Daemon{cfg: cfg, log: logger.With("node", cfg.NodeID), serveErr: make(chan error, 1)}
	ok := false
	defer func() {
		if !ok {
			d.Stop(context.Background())
		}
	}()

	if err := os.MkdirAll(cfg.DataDir, 0o700); err != nil {
		return nil, err
	}
	var err error
	d.store, err = store.Open(filepath.Join(cfg.DataDir, "store"), store.Options{
		LSM: lsm.Options{MemtableSize: cfg.MemtableMB << 20},
	})
	if err != nil {
		return nil, fmt.Errorf("opening store: %w", err)
	}

	peerTLS, err := cfg.PeerTLS()
	if err != nil {
		return nil, err
	}
	self := cfg.Self()
	d.tr, err = transport.NewTCP(transport.TCPConfig{
		ID: cfg.NodeID, ListenAddr: cfg.RaftListen, AdvertiseAddr: self.RaftAddr,
		ClusterID: cfg.ClusterID, TLS: peerTLS,
	})
	if err != nil {
		return nil, fmt.Errorf("starting peer transport: %w", err)
	}

	members := map[uint64]replica.Member{}
	for _, p := range cfg.Peers {
		members[p.ID] = replica.Member{RaftAddr: p.RaftAddr, ClientAddr: p.ClientAddr}
	}
	members[cfg.NodeID] = replica.Member{RaftAddr: self.RaftAddr, ClientAddr: self.ClientAddr}
	d.rep, err = replica.New(replica.Config{
		ID: cfg.NodeID, Dir: filepath.Join(cfg.DataDir, "raft"), Peers: members,
		Transport: d.tr, SM: d.store,
		TickInterval: cfg.TickInterval(), ElectionTicks: cfg.ElectionTicks, HeartbeatTicks: cfg.HeartbeatTicks,
		SnapshotEvery: cfg.SnapshotEvery, Logger: d.log,
	})
	if err != nil {
		return nil, fmt.Errorf("creating replica: %w", err)
	}

	tokens := map[string]server.Role{}
	for tok, role := range cfg.Tokens {
		r, err := server.ParseRole(role)
		if err != nil {
			return nil, err
		}
		tokens[tok] = r
	}
	serverTLS, err := cfg.ServerTLS()
	if err != nil {
		return nil, err
	}
	scheme := "http"
	if serverTLS != nil {
		scheme = "https"
	}
	scfg := server.Config{
		Replica: d.rep, Store: d.store, Tokens: tokens, Scheme: scheme,
		RateLimit: cfg.RateLimit, RateBurst: cfg.RateBurst, Version: Version, Logger: d.log,
		AuditKeys: cfg.AuditKeys,
	}
	if cfg.AuditLog != "" {
		d.audit, err = os.OpenFile(cfg.AuditLog, os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0o600)
		if err != nil {
			return nil, fmt.Errorf("opening the audit log: %w", err)
		}
		scfg.Audit = d.audit
	}
	d.srv, err = server.New(scfg)
	if err != nil {
		return nil, err
	}

	d.ln, err = net.Listen("tcp", cfg.ClientListen)
	if err != nil {
		return nil, fmt.Errorf("listening for clients: %w", err)
	}
	if serverTLS != nil {
		d.ln = tls.NewListener(d.ln, serverTLS)
	}
	d.http = &http.Server{
		Handler:           d.srv.Handler(),
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       2 * time.Minute,
		ErrorLog:          slog.NewLogLogger(d.log.Handler(), slog.LevelWarn),
	}
	if cfg.PprofListen != "" {
		if err := d.startPprof(cfg.PprofListen); err != nil {
			return nil, err
		}
	}
	d.rep.Start()
	go func() { d.serveErr <- d.http.Serve(d.ln) }()
	d.log.Info("node started", "client", d.ln.Addr().String(), "raft", d.tr.Addr(), "tls", serverTLS != nil, "applied", d.store.Applied())
	ok = true
	return d, nil
}

// startPprof serves the profiling handlers on their own listener, so they are
// never reachable through the client API port.
func (d *Daemon) startPprof(addr string) error {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return fmt.Errorf("listening for pprof: %w", err)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/debug/pprof/", pprof.Index)
	mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
	mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
	mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
	mux.HandleFunc("/debug/pprof/trace", pprof.Trace)
	d.pprofLn = ln
	d.pprofSrv = &http.Server{Handler: mux, ReadHeaderTimeout: 10 * time.Second}
	go func() { _ = d.pprofSrv.Serve(ln) }()
	return nil
}

// PprofAddr returns the profiling listener's address, or "" when disabled.
func (d *Daemon) PprofAddr() string {
	if d.pprofLn == nil {
		return ""
	}
	return d.pprofLn.Addr().String()
}

// ClientAddr returns the address the HTTP API listens on.
func (d *Daemon) ClientAddr() string { return d.ln.Addr().String() }

// RaftAddr returns the address the peer transport listens on.
func (d *Daemon) RaftAddr() string { return d.tr.Addr() }

// Replica gives access to the Raft replica (for tests and tooling).
func (d *Daemon) Replica() *replica.Replica { return d.rep }

// Store gives access to the state machine.
func (d *Daemon) Store() *store.Store { return d.store }

// Stop shuts the node down: stop accepting requests, then Raft, then the
// transport and the store. It is safe to call more than once and on a
// partially started node.
func (d *Daemon) Stop(ctx context.Context) {
	d.stopOnce.Do(func() {
		if d.http != nil {
			sctx, cancel := context.WithTimeout(ctx, 5*time.Second)
			if err := d.http.Shutdown(sctx); err != nil {
				_ = d.http.Close()
			}
			cancel()
		}
		if d.pprofSrv != nil {
			_ = d.pprofSrv.Close()
		}
		if d.srv != nil {
			d.srv.Close()
		}
		if d.rep != nil {
			if err := d.rep.Stop(); err != nil {
				d.log.Warn("stopping replica", "err", err)
			}
		}
		if d.tr != nil {
			_ = d.tr.Close()
		}
		if d.store != nil {
			if err := d.store.Close(); err != nil {
				d.log.Warn("closing store", "err", err)
			}
		}
		if d.audit != nil {
			_ = d.audit.Close()
		}
		d.log.Info("node stopped")
	})
}

// Run starts a node and blocks until ctx ends, the node is removed from the
// cluster, or the HTTP server fails; then it shuts down cleanly.
func Run(ctx context.Context, cfg *config.Config, logger *slog.Logger) error {
	d, err := Start(cfg, logger)
	if err != nil {
		return err
	}
	var runErr error
	select {
	case <-ctx.Done():
	case <-d.rep.Removed():
		d.log.Warn("this node was removed from the cluster; shutting down")
	case err := <-d.serveErr:
		if !errors.Is(err, http.ErrServerClosed) {
			runErr = fmt.Errorf("http server: %w", err)
		}
	}
	d.Stop(context.Background())
	if f := d.rep.Failed(); f != nil && runErr == nil {
		runErr = fmt.Errorf("replica failed: %w", f)
	}
	return runErr
}
