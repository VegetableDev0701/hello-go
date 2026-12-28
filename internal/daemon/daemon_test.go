package daemon

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
	"math/big"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/VegetableDev0701/hello-go/client"
	"github.com/VegetableDev0701/hello-go/internal/config"
)

type ports struct{ raft, client string }

func freePorts(t *testing.T, n int) []ports {
	t.Helper()
	var lns []net.Listener
	out := make([]ports, n)
	for i := 0; i < n; i++ {
		a, err1 := net.Listen("tcp", "127.0.0.1:0")
		b, err2 := net.Listen("tcp", "127.0.0.1:0")
		if err1 != nil || err2 != nil {
			t.Fatal(err1, err2)
		}
		lns = append(lns, a, b)
		out[i] = ports{raft: a.Addr().String(), client: b.Addr().String()}
	}
	for _, l := range lns {
		l.Close()
	}
	return out
}

func nodeConfig(dir string, id int, ps []ports) *config.Config {
	c := config.Default()
	c.NodeID = uint64(id)
	c.DataDir = filepath.Join(dir, fmt.Sprintf("node%d", id))
	c.ClusterID = "test-cluster"
	c.RaftListen = ps[id-1].raft
	c.ClientListen = ps[id-1].client
	for i, p := range ps {
		c.Peers = append(c.Peers, config.Peer{ID: uint64(i + 1), RaftAddr: p.raft, ClientAddr: p.client})
	}
	c.TickMillis = 10
	c.ElectionTicks = 12
	c.SnapshotEvery = 40
	c.LogLevel = "error"
	return c
}

type cluster struct {
	t    *testing.T
	cfgs []*config.Config
	ds   map[int]*Daemon
}

func startCluster(t *testing.T, n int, mod func(*config.Config)) *cluster {
	t.Helper()
	dir := t.TempDir()
	ps := freePorts(t, n)
	c := &cluster{t: t, ds: map[int]*Daemon{}}
	for i := 1; i <= n; i++ {
		cfg := nodeConfig(dir, i, ps)
		if mod != nil {
			mod(cfg)
		}
		c.cfgs = append(c.cfgs, cfg)
	}
	for i := 1; i <= n; i++ {
		c.start(i)
	}
	t.Cleanup(func() {
		for _, d := range c.ds {
			d.Stop(context.Background())
		}
	})
	return c
}

func (c *cluster) start(id int) {
	c.t.Helper()
	d, err := Start(c.cfgs[id-1], nil)
	if err != nil {
		c.t.Fatalf("starting node %d: %v", id, err)
	}
	c.ds[id] = d
}

func (c *cluster) stop(id int) {
	if d := c.ds[id]; d != nil {
		d.Stop(context.Background())
		delete(c.ds, id)
	}
}

func (c *cluster) endpoints() []string {
	var out []string
	for _, cfg := range c.cfgs {
		out = append(out, cfg.ClientListen)
	}
	return out
}

func (c *cluster) waitLeader() {
	c.t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		for _, d := range c.ds {
			if d.Replica().IsLeader() {
				return
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	c.t.Fatal("no leader")
}

func ctx10(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func TestThreeNodesOverRealTCP(t *testing.T) {
	c := startCluster(t, 3, nil)
	c.waitLeader()
	cl, err := client.New(client.Config{Endpoints: c.endpoints(), Backoff: 10 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	ctx := ctx10(t)
	for i := 0; i < 25; i++ {
		if _, err := cl.Put(ctx, []byte(fmt.Sprintf("k%02d", i)), []byte("v")); err != nil {
			t.Fatalf("put %d: %v", i, err)
		}
	}
	res, err := cl.GetPrefix(ctx, []byte("k"))
	if err != nil || len(res.KVs) != 25 {
		t.Fatalf("prefix read: %d keys, %v", len(res.KVs), err)
	}
	members, leader, err := cl.Members(ctx)
	if err != nil || len(members) != 3 || leader == 0 {
		t.Fatalf("members: %v leader=%d err=%v", members, leader, err)
	}
	for _, m := range members {
		if m.ClientAddr == "" || m.RaftAddr == "" {
			t.Fatalf("member %+v lacks addresses", m)
		}
	}
}

func TestNodeRestartKeepsDataAndRejoins(t *testing.T) {
	c := startCluster(t, 3, nil)
	c.waitLeader()
	cl, _ := client.New(client.Config{Endpoints: c.endpoints(), Backoff: 10 * time.Millisecond})
	ctx := ctx10(t)
	for i := 0; i < 60; i++ { // past the snapshot interval of 40
		if _, err := cl.Put(ctx, []byte(fmt.Sprintf("k%03d", i)), []byte("before")); err != nil {
			t.Fatal(err)
		}
	}
	// Restart every node one at a time; data must survive each restart.
	for id := 1; id <= 3; id++ {
		c.stop(id)
		if _, err := cl.Put(ctx, []byte(fmt.Sprintf("during-%d", id)), []byte("v")); err != nil {
			t.Fatalf("write with node %d down: %v", id, err)
		}
		c.start(id)
		c.waitLeader()
	}
	for i := 0; i < 60; i++ {
		kv, err := cl.Get(ctx, []byte(fmt.Sprintf("k%03d", i)))
		if err != nil || string(kv.Value) != "before" {
			t.Fatalf("key %d after rolling restart: %+v %v", i, kv, err)
		}
	}
	for id := 1; id <= 3; id++ {
		if _, err := cl.Get(ctx, []byte(fmt.Sprintf("during-%d", id))); err != nil {
			t.Fatalf("write made while node %d was down was lost: %v", id, err)
		}
	}
}

func TestAuthTokensEnforced(t *testing.T) {
	c := startCluster(t, 3, func(cfg *config.Config) {
		cfg.Tokens = map[string]string{"admin-token": "admin", "reader-token": "read"}
	})
	c.waitLeader()
	admin, _ := client.New(client.Config{Endpoints: c.endpoints(), Token: "admin-token", Backoff: 10 * time.Millisecond})
	reader, _ := client.New(client.Config{Endpoints: c.endpoints(), Token: "reader-token", Backoff: 10 * time.Millisecond, MaxAttempts: 2})
	anon, _ := client.New(client.Config{Endpoints: c.endpoints(), Backoff: 10 * time.Millisecond, MaxAttempts: 2})
	ctx := ctx10(t)
	if _, err := admin.Put(ctx, []byte("k"), []byte("v")); err != nil {
		t.Fatal(err)
	}
	if _, err := reader.Get(ctx, []byte("k")); err != nil {
		t.Fatal(err)
	}
	if _, err := reader.Put(ctx, []byte("k"), []byte("x")); err == nil {
		t.Fatal("a read token wrote")
	}
	if _, err := anon.Get(ctx, []byte("k")); err == nil {
		t.Fatal("anonymous read succeeded")
	}
}

func TestClusterIDMismatchIsRefused(t *testing.T) {
	dir := t.TempDir()
	ps := freePorts(t, 3)
	var ds []*Daemon
	for i := 1; i <= 3; i++ {
		cfg := nodeConfig(dir, i, ps)
		if i == 3 {
			cfg.ClusterID = "some-other-cluster"
		}
		d, err := Start(cfg, nil)
		if err != nil {
			t.Fatal(err)
		}
		ds = append(ds, d)
		defer d.Stop(context.Background())
	}
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if ds[0].Replica().IsLeader() || ds[1].Replica().IsLeader() {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !ds[0].Replica().IsLeader() && !ds[1].Replica().IsLeader() {
		t.Fatal("the two matching nodes should form a quorum of three")
	}
	time.Sleep(300 * time.Millisecond)
	if ds[2].Replica().Leader() != 0 {
		t.Fatalf("node 3 follows leader %d even though its cluster id differs", ds[2].Replica().Leader())
	}
}

func TestInvalidConfigIsRejectedBeforeAnythingStarts(t *testing.T) {
	cfg := config.Default()
	if _, err := Start(cfg, nil); err == nil {
		t.Fatal("empty config started")
	}
}

func TestPortConflictFailsCleanly(t *testing.T) {
	ps := freePorts(t, 1)
	dir := t.TempDir()
	first, err := Start(nodeConfig(dir, 1, ps), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer first.Stop(context.Background())
	cfg := nodeConfig(t.TempDir(), 1, ps) // same ports, different data
	if d, err := Start(cfg, nil); err == nil {
		d.Stop(context.Background())
		t.Fatal("two nodes bound the same ports")
	}
}

func TestStopIsIdempotent(t *testing.T) {
	c := startCluster(t, 1, nil)
	d := c.ds[1]
	d.Stop(context.Background())
	d.Stop(context.Background())
}

func TestRunStopsOnContextCancel(t *testing.T) {
	ps := freePorts(t, 1)
	cfg := nodeConfig(t.TempDir(), 1, ps)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- Run(ctx, cfg, nil) }()
	cl, _ := client.New(client.Config{Endpoints: []string{cfg.ClientListen}, Backoff: 10 * time.Millisecond})
	deadline := time.Now().Add(10 * time.Second)
	for {
		if _, err := cl.Put(ctx, []byte("k"), []byte("v")); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("single-node cluster never became writable")
		}
		time.Sleep(20 * time.Millisecond)
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run returned %v", err)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("Run did not stop")
	}
	if _, err := http.Get("http://" + cfg.ClientListen + "/healthz"); err == nil {
		t.Fatal("the API still answers after Run returned")
	}
}

// ---- TLS ----

type pki struct {
	caPEM      []byte
	caCert     *x509.Certificate
	caKey      *ecdsa.PrivateKey
	dir        string
	nextSerial int64
}

func newPKI(t *testing.T) *pki {
	t.Helper()
	key, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "kv test CA"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	cert, _ := x509.ParseCertificate(der)
	p := &pki{caCert: cert, caKey: key, dir: t.TempDir(), nextSerial: 2}
	p.caPEM = pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	return p
}

func (p *pki) caFile(t *testing.T) string {
	path := filepath.Join(p.dir, "ca.pem")
	if err := os.WriteFile(path, p.caPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

// issue writes a certificate for 127.0.0.1 and returns its file paths.
func (p *pki) issue(t *testing.T, name string) (certFile, keyFile string) {
	t.Helper()
	key, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	p.nextSerial++
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(p.nextSerial), Subject: pkix.Name{CommonName: name},
		DNSNames: []string{"localhost"}, IPAddresses: []net.IP{net.ParseIP("127.0.0.1")},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		KeyUsage:    x509.KeyUsageDigitalSignature,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, p.caCert, &key.PublicKey, p.caKey)
	if err != nil {
		t.Fatal(err)
	}
	kb, _ := x509.MarshalECPrivateKey(key)
	certFile = filepath.Join(p.dir, name+".pem")
	keyFile = filepath.Join(p.dir, name+".key")
	_ = os.WriteFile(certFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600)
	_ = os.WriteFile(keyFile, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: kb}), 0o600)
	return certFile, keyFile
}

func TestMutualTLSCluster(t *testing.T) {
	ca := newPKI(t)
	caFile := ca.caFile(t)
	i := 0
	c := startCluster(t, 3, func(cfg *config.Config) {
		i++
		cert, key := ca.issue(t, fmt.Sprintf("node%d", i))
		cfg.TLS = config.TLS{Cert: cert, Key: key, CA: caFile, ServerName: "localhost"}
	})
	c.waitLeader()

	pool := x509.NewCertPool()
	pool.AppendCertsFromPEM(ca.caPEM)
	hc := &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: pool, ServerName: "localhost"}}}
	var eps []string
	for _, e := range c.endpoints() {
		eps = append(eps, "https://"+e)
	}
	cl, err := client.New(client.Config{Endpoints: eps, HTTPClient: hc, Backoff: 10 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	ctx := ctx10(t)
	if _, err := cl.Put(ctx, []byte("secure"), []byte("yes")); err != nil {
		t.Fatalf("write over TLS: %v", err)
	}
	if kv, err := cl.Get(ctx, []byte("secure")); err != nil || string(kv.Value) != "yes" {
		t.Fatalf("read over TLS: %+v %v", kv, err)
	}
	// Plain HTTP to a TLS port must never reach the API. Go answers it with a
	// plaintext 400 explaining the mistake.
	if resp, err := http.Get("http://" + c.cfgs[0].ClientListen + "/healthz"); err == nil {
		resp.Body.Close()
		if resp.StatusCode != http.StatusBadRequest {
			t.Fatalf("plaintext request got status %d from a TLS listener, want 400", resp.StatusCode)
		}
	}
	// A client that does not trust the CA is refused.
	untrusting, _ := client.New(client.Config{Endpoints: eps, MaxAttempts: 2, Backoff: time.Millisecond})
	if _, err := untrusting.Get(ctx, []byte("secure")); err == nil {
		t.Fatal("a client without the CA connected")
	}
}

func TestAuditLogAndPprofListener(t *testing.T) {
	dir := t.TempDir()
	ps := freePorts(t, 1)
	cfg := nodeConfig(dir, 1, ps)
	cfg.AuditLog = filepath.Join(dir, "audit.log")
	cfg.PprofListen = "127.0.0.1:0"
	cfg.Tokens = map[string]string{"admin-token": "admin"}
	d, err := Start(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Stop(context.Background())

	cl, _ := client.New(client.Config{Endpoints: []string{cfg.ClientListen}, Token: "admin-token", Backoff: 10 * time.Millisecond})
	ctx := ctx10(t)
	var err2 error
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		if _, err2 = cl.Put(ctx, []byte("audited-key"), []byte("audited-value")); err2 == nil {
			break
		}
	}
	if err2 != nil {
		t.Fatalf("put: %v", err2)
	}

	raw, err := os.ReadFile(cfg.AuditLog)
	if err != nil || len(raw) == 0 {
		t.Fatalf("audit log: %q, %v", raw, err)
	}
	if info, _ := os.Stat(cfg.AuditLog); info.Mode().Perm() != 0o600 {
		t.Fatalf("audit log permissions %v", info.Mode().Perm())
	}
	for _, secret := range []string{"audited-key", "audited-value", "admin-token"} {
		if strings.Contains(string(raw), secret) {
			t.Fatalf("audit log leaked %q", secret)
		}
	}

	addr := d.PprofAddr()
	if addr == "" {
		t.Fatal("pprof listener not started")
	}
	resp, err := http.Get("http://" + addr + "/debug/pprof/")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatalf("pprof index: %d", resp.StatusCode)
	}
	// The profiling endpoints must not exist on the client port.
	req, _ := http.NewRequest("GET", "http://"+cfg.ClientListen+"/debug/pprof/", nil)
	req.Header.Set("Authorization", "Bearer admin-token")
	r2, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	r2.Body.Close()
	if r2.StatusCode != http.StatusNotFound {
		t.Fatalf("pprof reachable on the client port: %d", r2.StatusCode)
	}
}

func TestPprofAddrIsEmptyWhenDisabled(t *testing.T) {
	c := startCluster(t, 1, nil)
	if got := c.ds[1].PprofAddr(); got != "" {
		t.Fatalf("PprofAddr = %q", got)
	}
}
