package config

import (
	"flag"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func valid() *Config {
	c := Default()
	c.NodeID = 2
	c.DataDir = "/tmp/kv"
	c.Peers = []Peer{{1, "h1:7000", "h1:8000"}, {2, "h2:7000", "h2:8000"}, {3, "h3:7000", "h3:8000"}}
	return c
}

func TestValidConfig(t *testing.T) {
	if err := valid().Validate(); err != nil {
		t.Fatal(err)
	}
}

func TestValidationReportsEveryProblem(t *testing.T) {
	c := valid()
	c.NodeID = 9 // not a peer
	c.DataDir = ""
	c.ElectionTicks = 1
	c.MemtableMB = 0
	c.LogLevel = "chatty"
	c.Tokens = map[string]string{"short": "admin", "longenough": "root"}
	err := c.Validate()
	if err == nil {
		t.Fatal("invalid config accepted")
	}
	for _, want := range []string{"not in the peer list", "data directory", "election ticks", "memtable", "log level", "at least 8", `role "root"`} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error does not mention %q:\n%v", want, err)
		}
	}
}

func TestValidationCases(t *testing.T) {
	cases := map[string]func(*Config){
		"zero node id":      func(c *Config) { c.NodeID = 0 },
		"no peers":          func(c *Config) { c.Peers = nil },
		"duplicate peer":    func(c *Config) { c.Peers = append(c.Peers, Peer{1, "x:1", "x:2"}) },
		"peer without addr": func(c *Config) { c.Peers[0].ClientAddr = "" },
		"zero tick":         func(c *Config) { c.TickMillis = 0 },
		"negative rate":     func(c *Config) { c.RateLimit = -1 },
		"cert without key":  func(c *Config) { c.TLS.Cert = "c.pem" },
		"ca without tls":    func(c *Config) { c.TLS.CA = "ca.pem" },
		"no listen":         func(c *Config) { c.RaftListen = "" },
	}
	for name, mutate := range cases {
		c := valid()
		mutate(c)
		if c.Validate() == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

func TestParsePeers(t *testing.T) {
	got, err := ParsePeers("1=a:7000@a:8000, 2=b:7000@b:8000")
	if err != nil || len(got) != 2 || got[1] != (Peer{2, "b:7000", "b:8000"}) {
		t.Fatalf("%+v %v", got, err)
	}
	if got, err := ParsePeers("  "); got != nil || err != nil {
		t.Fatalf("empty: %v %v", got, err)
	}
	for _, bad := range []string{"1", "x=a@b", "0=a@b", "1=a", "1=@b", "1=a@", "1=a@b,junk"} {
		if _, err := ParsePeers(bad); err == nil {
			t.Errorf("%q accepted", bad)
		}
	}
}

func TestParseTokens(t *testing.T) {
	got, err := ParseTokens("secret-one:admin,secret-two:read")
	if err != nil || got["secret-one"] != "admin" || got["secret-two"] != "read" {
		t.Fatalf("%v %v", got, err)
	}
	for _, bad := range []string{"nocolon", ":admin"} {
		if _, err := ParseTokens(bad); err == nil {
			t.Errorf("%q accepted", bad)
		}
	}
}

func TestLoadFileThenFlagsOverride(t *testing.T) {
	path := filepath.Join(t.TempDir(), "kv.json")
	if err := os.WriteFile(path, []byte(`{
		"node_id": 1, "data_dir": "/from/file",
		"peers": [{"id":1,"raft_addr":"a:7000","client_addr":"a:8000"}],
		"log_level": "debug", "snapshot_every": 500
	}`), 0o600); err != nil {
		t.Fatal(err)
	}
	c, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if c.DataDir != "/from/file" || c.LogLevel != "debug" || c.SnapshotEvery != 500 || c.TickMillis != 100 {
		t.Fatalf("file did not layer over defaults: %+v", c)
	}
	fs := flag.NewFlagSet("kvd", flag.ContinueOnError)
	peers, tokens := c.BindFlags(fs)
	if err := fs.Parse([]string{"-data-dir", "/from/flag", "-peers", "1=x:1@x:2,2=y:1@y:2", "-tokens", "tok-12345:admin"}); err != nil {
		t.Fatal(err)
	}
	if err := c.ApplyOverrides(*peers, *tokens); err != nil {
		t.Fatal(err)
	}
	if c.DataDir != "/from/flag" || len(c.Peers) != 2 || c.Tokens["tok-12345"] != "admin" || c.LogLevel != "debug" {
		t.Fatalf("flags did not override: %+v", c)
	}
}

func TestLoadRejectsUnknownFieldsAndBadFiles(t *testing.T) {
	dir := t.TempDir()
	typo := filepath.Join(dir, "typo.json")
	_ = os.WriteFile(typo, []byte(`{"node_idd": 1}`), 0o600)
	if _, err := Load(typo); err == nil {
		t.Fatal("a misspelled key was silently ignored")
	}
	broken := filepath.Join(dir, "broken.json")
	_ = os.WriteFile(broken, []byte(`{`), 0o600)
	if _, err := Load(broken); err == nil {
		t.Fatal("broken JSON accepted")
	}
	if _, err := Load(filepath.Join(dir, "missing.json")); err == nil {
		t.Fatal("missing file accepted")
	}
}

func TestSelfUsesAdvertisedAddresses(t *testing.T) {
	c := valid()
	if s := c.Self(); s.RaftAddr != "h2:7000" || s.ClientAddr != "h2:8000" {
		t.Fatalf("self = %+v", s)
	}
	c.RaftAdvertise, c.ClientAdvertise = "public:7000", "public:8000"
	if s := c.Self(); s.RaftAddr != "public:7000" || s.ClientAddr != "public:8000" {
		t.Fatalf("advertised self = %+v", s)
	}
	c.Peers = nil
	c.RaftAdvertise = ""
	if s := c.Self(); s.RaftAddr != c.RaftListen {
		t.Fatalf("fallback self = %+v", s)
	}
}

func TestTLSConfigErrors(t *testing.T) {
	c := valid()
	if cfg, err := c.ServerTLS(); cfg != nil || err != nil {
		t.Fatalf("TLS disabled: %v %v", cfg, err)
	}
	c.TLS = TLS{Cert: "/nonexistent.pem", Key: "/nonexistent.key"}
	if _, err := c.ServerTLS(); err == nil {
		t.Fatal("missing key pair accepted")
	}
	if _, err := c.PeerTLS(); err == nil {
		t.Fatal("PeerTLS accepted a missing key pair")
	}
}

func TestTickInterval(t *testing.T) {
	c := valid()
	c.TickMillis = 250
	if c.TickInterval().Milliseconds() != 250 {
		t.Fatal("tick interval wrong")
	}
}

func TestPprofMustBeLoopback(t *testing.T) {
	for _, ok := range []string{"", "127.0.0.1:6060", "localhost:6060", "[::1]:6060"} {
		c := valid()
		c.PprofListen = ok
		if err := c.Validate(); err != nil {
			t.Errorf("%q rejected: %v", ok, err)
		}
	}
	for _, bad := range []string{"0.0.0.0:6060", "10.1.2.3:6060", ":6060", "example.com:6060", "garbage"} {
		c := valid()
		c.PprofListen = bad
		if err := c.Validate(); err == nil {
			t.Errorf("%q accepted: profiling endpoints must not be network reachable", bad)
		}
	}
}
