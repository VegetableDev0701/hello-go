// Package config holds the settings of a kvd node: a JSON file and command-line
// flags that override it, with strict validation so mistakes fail at startup
// rather than as odd behaviour later.
package config

import (
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"net"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"
)

// Peer is one cluster member as written in the configuration.
type Peer struct {
	ID         uint64 `json:"id"`
	RaftAddr   string `json:"raft_addr"`
	ClientAddr string `json:"client_addr"`
}

// TLS configures encryption. Cert and Key enable it; CA verifies peers and, for
// the Raft transport, makes it mutual.
type TLS struct {
	Cert       string `json:"cert,omitempty"`
	Key        string `json:"key,omitempty"`
	CA         string `json:"ca,omitempty"`
	ServerName string `json:"server_name,omitempty"`
}

// Enabled reports whether TLS is configured.
func (t TLS) Enabled() bool { return t.Cert != "" || t.Key != "" }

// Config is the full node configuration.
type Config struct {
	NodeID    uint64 `json:"node_id"`
	DataDir   string `json:"data_dir"`
	ClusterID string `json:"cluster_id"`

	ClientListen    string `json:"client_listen"`
	ClientAdvertise string `json:"client_advertise,omitempty"`
	RaftListen      string `json:"raft_listen"`
	RaftAdvertise   string `json:"raft_advertise,omitempty"`

	// Peers lists every initial member, this node included.
	Peers []Peer `json:"peers"`

	// Tokens maps bearer token to role ("read", "write", "admin").
	Tokens map[string]string `json:"tokens,omitempty"`
	TLS    TLS               `json:"tls,omitempty"`

	// TickMillis is the Raft tick; election and heartbeat are in ticks.
	TickMillis     int `json:"tick_ms,omitempty"`
	ElectionTicks  int `json:"election_ticks,omitempty"`
	HeartbeatTicks int `json:"heartbeat_ticks,omitempty"`

	// SnapshotEvery is the number of applied entries between Raft snapshots.
	SnapshotEvery int64 `json:"snapshot_every,omitempty"`
	MemtableMB    int   `json:"memtable_mb,omitempty"`

	// RateLimit is requests per second per client address; 0 is unlimited.
	RateLimit float64 `json:"rate_limit,omitempty"`
	RateBurst int     `json:"rate_burst,omitempty"`

	LogLevel string `json:"log_level,omitempty"`

	// AuditLog is a file that receives one JSON line per state-changing or
	// administrative request. It never contains keys or values unless
	// AuditKeys is set.
	AuditLog  string `json:"audit_log,omitempty"`
	AuditKeys bool   `json:"audit_keys,omitempty"`
	// PprofListen exposes Go profiling endpoints on this loopback address.
	PprofListen string `json:"pprof_listen,omitempty"`
}

// Default returns a configuration with defaults filled in.
func Default() *Config {
	return &Config{
		ClusterID:      "kv-cluster",
		ClientListen:   "127.0.0.1:8000",
		RaftListen:     "127.0.0.1:7000",
		TickMillis:     100,
		ElectionTicks:  10,
		HeartbeatTicks: 1,
		SnapshotEvery:  10000,
		MemtableMB:     4,
		RateBurst:      100,
		LogLevel:       "info",
	}
}

// Load reads a JSON file over the defaults. Unknown fields are an error.
func Load(path string) (*Config, error) {
	c := Default()
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	dec := json.NewDecoder(f)
	dec.DisallowUnknownFields()
	if err := dec.Decode(c); err != nil {
		return nil, fmt.Errorf("config: %s: %w", path, err)
	}
	return c, nil
}

// ParsePeers parses "1=raft1:7000@client1:8000,2=raft2:7000@client2:8000".
func ParsePeers(s string) ([]Peer, error) {
	if strings.TrimSpace(s) == "" {
		return nil, nil
	}
	var out []Peer
	for _, item := range strings.Split(s, ",") {
		item = strings.TrimSpace(item)
		idStr, addrs, ok := strings.Cut(item, "=")
		if !ok {
			return nil, fmt.Errorf("peer %q: want id=raftaddr@clientaddr", item)
		}
		id, err := strconv.ParseUint(strings.TrimSpace(idStr), 10, 64)
		if err != nil || id == 0 {
			return nil, fmt.Errorf("peer %q: id must be a positive integer", item)
		}
		raftAddr, clientAddr, ok := strings.Cut(addrs, "@")
		if !ok || raftAddr == "" || clientAddr == "" {
			return nil, fmt.Errorf("peer %q: want id=raftaddr@clientaddr", item)
		}
		out = append(out, Peer{ID: id, RaftAddr: raftAddr, ClientAddr: clientAddr})
	}
	return out, nil
}

// ParseTokens parses "secret1:admin,secret2:read".
func ParseTokens(s string) (map[string]string, error) {
	if strings.TrimSpace(s) == "" {
		return nil, nil
	}
	out := map[string]string{}
	for _, item := range strings.Split(s, ",") {
		tok, role, ok := strings.Cut(strings.TrimSpace(item), ":")
		if !ok || tok == "" {
			return nil, fmt.Errorf("token %q: want token:role", item)
		}
		out[tok] = role
	}
	return out, nil
}

// BindFlags registers flags that override the config's fields when given.
func (c *Config) BindFlags(fs *flag.FlagSet) (peers, tokens *string) {
	fs.Uint64Var(&c.NodeID, "id", c.NodeID, "this node's id (positive integer, unique in the cluster)")
	fs.StringVar(&c.DataDir, "data-dir", c.DataDir, "directory for all persistent state")
	fs.StringVar(&c.ClusterID, "cluster-id", c.ClusterID, "name shared by every member; peers with another name are refused")
	fs.StringVar(&c.ClientListen, "listen-client", c.ClientListen, "address for the client HTTP API")
	fs.StringVar(&c.ClientAdvertise, "advertise-client", c.ClientAdvertise, "client address other nodes and clients should use (default: listen address)")
	fs.StringVar(&c.RaftListen, "listen-raft", c.RaftListen, "address for peer traffic")
	fs.StringVar(&c.RaftAdvertise, "advertise-raft", c.RaftAdvertise, "peer address other nodes should use (default: listen address)")
	peers = fs.String("peers", "", "initial members: id=raftaddr@clientaddr,... (this node included)")
	tokens = fs.String("tokens", "", "bearer tokens: token:role,... (roles read, write, admin); empty disables auth")
	fs.StringVar(&c.TLS.Cert, "tls-cert", c.TLS.Cert, "TLS certificate file (enables TLS)")
	fs.StringVar(&c.TLS.Key, "tls-key", c.TLS.Key, "TLS private key file")
	fs.StringVar(&c.TLS.CA, "tls-ca", c.TLS.CA, "CA bundle used to verify peers")
	fs.StringVar(&c.TLS.ServerName, "tls-server-name", c.TLS.ServerName, "server name to verify on peer certificates")
	fs.IntVar(&c.TickMillis, "tick-ms", c.TickMillis, "Raft tick in milliseconds")
	fs.IntVar(&c.ElectionTicks, "election-ticks", c.ElectionTicks, "ticks without a leader before campaigning")
	fs.IntVar(&c.HeartbeatTicks, "heartbeat-ticks", c.HeartbeatTicks, "ticks between leader heartbeats")
	fs.Int64Var(&c.SnapshotEvery, "snapshot-every", c.SnapshotEvery, "applied entries between snapshots (negative disables)")
	fs.IntVar(&c.MemtableMB, "memtable-mb", c.MemtableMB, "memtable size in MiB")
	fs.Float64Var(&c.RateLimit, "rate-limit", c.RateLimit, "requests per second per client address (0 = unlimited)")
	fs.IntVar(&c.RateBurst, "rate-burst", c.RateBurst, "rate limiter burst size")
	fs.StringVar(&c.LogLevel, "log-level", c.LogLevel, "debug, info, warn or error")
	fs.StringVar(&c.AuditLog, "audit-log", c.AuditLog, "append an audit trail of writes and admin actions to this file")
	fs.BoolVar(&c.AuditKeys, "audit-keys", c.AuditKeys, "include request paths (and so keys) in the audit log")
	fs.StringVar(&c.PprofListen, "pprof-listen", c.PprofListen, "serve Go profiling endpoints on this loopback address")
	return peers, tokens
}

// ApplyOverrides folds the string-valued flags into the config.
func (c *Config) ApplyOverrides(peers, tokens string) error {
	if peers != "" {
		p, err := ParsePeers(peers)
		if err != nil {
			return err
		}
		c.Peers = p
	}
	if tokens != "" {
		t, err := ParseTokens(tokens)
		if err != nil {
			return err
		}
		c.Tokens = t
	}
	return nil
}

// Validate reports every problem at once.
func (c *Config) Validate() error {
	var errs []error
	add := func(format string, a ...any) { errs = append(errs, fmt.Errorf(format, a...)) }

	if c.NodeID == 0 {
		add("node id must be a positive integer (-id)")
	}
	if c.DataDir == "" {
		add("data directory is required (-data-dir)")
	}
	if c.ClientListen == "" || c.RaftListen == "" {
		add("both a client and a raft listen address are required")
	}
	if len(c.Peers) == 0 {
		add("at least one peer (this node) must be listed (-peers)")
	}
	seen := map[uint64]bool{}
	self := false
	for _, p := range c.Peers {
		switch {
		case p.ID == 0:
			add("peer with id 0")
		case seen[p.ID]:
			add("duplicate peer id %d", p.ID)
		}
		seen[p.ID] = true
		if p.RaftAddr == "" || p.ClientAddr == "" {
			add("peer %d needs both a raft and a client address", p.ID)
		}
		if p.ID == c.NodeID {
			self = true
		}
	}
	if len(c.Peers) > 0 && !self {
		add("this node (id %d) is not in the peer list", c.NodeID)
	}
	if c.TickMillis < 1 {
		add("tick must be at least 1 ms")
	}
	if c.HeartbeatTicks < 1 || c.ElectionTicks <= c.HeartbeatTicks {
		add("need 0 < heartbeat ticks (%d) < election ticks (%d)", c.HeartbeatTicks, c.ElectionTicks)
	}
	if c.MemtableMB < 1 {
		add("memtable must be at least 1 MiB")
	}
	if c.RateLimit < 0 {
		add("rate limit cannot be negative")
	}
	if (c.TLS.Cert == "") != (c.TLS.Key == "") {
		add("tls-cert and tls-key must be given together")
	}
	if c.TLS.CA != "" && !c.TLS.Enabled() {
		add("tls-ca without tls-cert and tls-key")
	}
	roles := map[string]bool{"read": true, "write": true, "admin": true}
	toks := make([]string, 0, len(c.Tokens))
	for tok := range c.Tokens {
		toks = append(toks, tok)
	}
	sort.Strings(toks)
	for _, tok := range toks {
		if !roles[strings.ToLower(c.Tokens[tok])] {
			add("token role %q is not read, write or admin", c.Tokens[tok])
		}
		if len(tok) < 8 {
			add("tokens must be at least 8 characters")
			break
		}
	}
	if c.PprofListen != "" {
		host, _, err := net.SplitHostPort(c.PprofListen)
		if err != nil {
			add("pprof listen address %q: %v", c.PprofListen, err)
		} else if ip := net.ParseIP(host); host != "localhost" && (ip == nil || !ip.IsLoopback()) {
			add("pprof listen address %q is not loopback: profiling endpoints must not be reachable from the network", c.PprofListen)
		}
	}
	switch strings.ToLower(c.LogLevel) {
	case "debug", "info", "warn", "error":
	default:
		add("log level %q is not debug, info, warn or error", c.LogLevel)
	}
	return errors.Join(errs...)
}

// Self returns this node's peer entry with advertised addresses filled in.
func (c *Config) Self() Peer {
	for _, p := range c.Peers {
		if p.ID == c.NodeID {
			if c.RaftAdvertise != "" {
				p.RaftAddr = c.RaftAdvertise
			}
			if c.ClientAdvertise != "" {
				p.ClientAddr = c.ClientAdvertise
			}
			return p
		}
	}
	return Peer{ID: c.NodeID, RaftAddr: firstNonEmpty(c.RaftAdvertise, c.RaftListen), ClientAddr: firstNonEmpty(c.ClientAdvertise, c.ClientListen)}
}

func firstNonEmpty(a, b string) string {
	if a != "" {
		return a
	}
	return b
}

// TickInterval returns the Raft tick as a duration.
func (c *Config) TickInterval() time.Duration { return time.Duration(c.TickMillis) * time.Millisecond }

// ServerTLS builds the TLS config for the client API listener.
func (c *Config) ServerTLS() (*tls.Config, error) {
	if !c.TLS.Enabled() {
		return nil, nil
	}
	cert, err := tls.LoadX509KeyPair(c.TLS.Cert, c.TLS.Key)
	if err != nil {
		return nil, fmt.Errorf("config: loading TLS key pair: %w", err)
	}
	return &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12}, nil
}

// PeerTLS builds the TLS config used on both ends of the Raft transport. With
// a CA, every peer must present a certificate signed by it.
func (c *Config) PeerTLS() (*tls.Config, error) {
	if !c.TLS.Enabled() {
		return nil, nil
	}
	cfg, err := c.ServerTLS()
	if err != nil {
		return nil, err
	}
	cfg.ServerName = c.TLS.ServerName
	if c.TLS.CA != "" {
		pem, err := os.ReadFile(c.TLS.CA)
		if err != nil {
			return nil, fmt.Errorf("config: reading CA: %w", err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pem) {
			return nil, errors.New("config: CA file holds no certificates")
		}
		cfg.RootCAs, cfg.ClientCAs = pool, pool
		cfg.ClientAuth = tls.RequireAndVerifyClientCert
	}
	return cfg, nil
}
