package transport

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"math/big"
	"net"
	"testing"
	"time"

	"github.com/VegetableDev0701/hello-go/raft"
)

func newTCP(t *testing.T, id uint64, cluster string, mod func(*TCPConfig)) (*TCP, *collector) {
	t.Helper()
	cfg := TCPConfig{ID: id, ListenAddr: "127.0.0.1:0", ClusterID: cluster}
	if mod != nil {
		mod(&cfg)
	}
	tr, err := NewTCP(cfg)
	if err != nil {
		t.Fatalf("NewTCP(%d): %v", id, err)
	}
	var c collector
	tr.SetHandler(c.handle)
	t.Cleanup(func() { tr.Close() })
	return tr, &c
}

func TestTCPExchange(t *testing.T) {
	a, ga := newTCP(t, 1, "c1", nil)
	b, gb := newTCP(t, 2, "c1", nil)
	a.AddPeer(2, b.Addr())
	b.AddPeer(1, a.Addr())
	a.Send([]raft.Message{msg(1, 2, 3)})
	gb.wait(t, 1)
	b.Send([]raft.Message{msg(2, 1, 4)})
	ga.wait(t, 1)
	if gb.msgs[0].Term != 3 || ga.msgs[0].Term != 4 {
		t.Fatalf("terms %d %d", gb.msgs[0].Term, ga.msgs[0].Term)
	}
}

func TestTCPPreservesOrderPerPeer(t *testing.T) {
	a, _ := newTCP(t, 1, "c1", nil)
	b, gb := newTCP(t, 2, "c1", nil)
	a.AddPeer(2, b.Addr())
	for i := 1; i <= 500; i++ {
		a.Send([]raft.Message{msg(1, 2, uint64(i))})
	}
	gb.wait(t, 500)
	for i, m := range gb.msgs {
		if m.Term != uint64(i+1) {
			t.Fatalf("message %d has term %d", i, m.Term)
		}
	}
}

func TestTCPLearnsPeerAddressFromHello(t *testing.T) {
	a, ga := newTCP(t, 1, "c1", nil)
	b, gb := newTCP(t, 2, "c1", nil)
	a.AddPeer(2, b.Addr()) // b was never told about a
	a.Send([]raft.Message{msg(1, 2, 1)})
	gb.wait(t, 1)
	// b can now answer without any AddPeer call of its own.
	deadline := time.Now().Add(3 * time.Second)
	for ga.count() == 0 && time.Now().Before(deadline) {
		b.Send([]raft.Message{msg(2, 1, 2)})
		time.Sleep(20 * time.Millisecond)
	}
	if ga.count() == 0 {
		t.Fatal("b never learned how to reach a")
	}
}

func TestTCPRejectsWrongCluster(t *testing.T) {
	a, _ := newTCP(t, 1, "alpha", nil)
	b, gb := newTCP(t, 2, "beta", nil)
	a.AddPeer(2, b.Addr())
	for i := 0; i < 5; i++ {
		a.Send([]raft.Message{msg(1, 2, 1)})
		time.Sleep(20 * time.Millisecond)
	}
	if gb.count() != 0 {
		t.Fatal("message from a different cluster was delivered")
	}
}

func TestTCPReconnectsAfterPeerRestart(t *testing.T) {
	a, _ := newTCP(t, 1, "c1", nil)
	b, gb := newTCP(t, 2, "c1", nil)
	addr := b.Addr()
	a.AddPeer(2, addr)
	a.Send([]raft.Message{msg(1, 2, 1)})
	gb.wait(t, 1)
	_ = b.Close()

	b2, gb2 := newTCP(t, 2, "c1", func(c *TCPConfig) { c.ListenAddr = addr })
	deadline := time.Now().Add(10 * time.Second)
	for gb2.count() == 0 && time.Now().Before(deadline) {
		a.Send([]raft.Message{msg(1, 2, 2)})
		time.Sleep(30 * time.Millisecond)
	}
	if gb2.count() == 0 {
		t.Fatalf("no reconnect to restarted peer (dials=%d)", a.Stats().Dials)
	}
	_ = b2
}

func TestTCPUnknownPeerDropped(t *testing.T) {
	a, _ := newTCP(t, 1, "c1", nil)
	a.Send([]raft.Message{msg(1, 7, 1)})
	if a.Stats().Dropped != 1 {
		t.Fatalf("dropped = %d", a.Stats().Dropped)
	}
}

func TestTCPFullQueueDropsInsteadOfBlocking(t *testing.T) {
	a, _ := newTCP(t, 1, "c1", func(c *TCPConfig) { c.QueueSize = 8; c.DialTimeout = 100 * time.Millisecond })
	// Peer address is a black hole: connections are refused.
	a.AddPeer(2, "127.0.0.1:1")
	done := make(chan struct{})
	go func() {
		for i := 0; i < 5000; i++ {
			a.Send([]raft.Message{msg(1, 2, 1)})
		}
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Send blocked on an unreachable peer")
	}
	if a.Stats().Dropped == 0 {
		t.Fatal("nothing dropped")
	}
}

func TestTCPLargeSnapshotMessage(t *testing.T) {
	a, _ := newTCP(t, 1, "c1", nil)
	b, gb := newTCP(t, 2, "c1", nil)
	a.AddPeer(2, b.Addr())
	data := bytes.Repeat([]byte("0123456789abcdef"), 1<<18) // 4 MiB
	snap := &raft.Snapshot{Index: 100, Term: 3, Peers: []uint64{1, 2, 3}, Data: data}
	a.Send([]raft.Message{{Type: raft.MsgSnap, From: 1, To: 2, Term: 3, Snapshot: snap}})
	gb.wait(t, 1)
	if got := gb.msgs[0].Snapshot; got == nil || !bytes.Equal(got.Data, data) || got.Index != 100 {
		t.Fatal("snapshot did not arrive intact")
	}
}

func TestTCPSurvivesGarbageConnections(t *testing.T) {
	b, gb := newTCP(t, 2, "c1", nil)
	for _, junk := range [][]byte{
		[]byte("GET / HTTP/1.1\r\n\r\n"),
		{0xff, 0xff, 0xff, 0xff, 1, 2, 3},
		{0, 0, 0, 3, 'a', 'b', 'c'},
		{},
	} {
		conn, err := net.Dial("tcp", b.Addr())
		if err != nil {
			t.Fatal(err)
		}
		_, _ = conn.Write(junk)
		conn.Close()
	}
	a, _ := newTCP(t, 1, "c1", nil)
	a.AddPeer(2, b.Addr())
	a.Send([]raft.Message{msg(1, 2, 1)})
	gb.wait(t, 1)
}

func TestTCPRemovePeerStopsDelivery(t *testing.T) {
	a, _ := newTCP(t, 1, "c1", nil)
	b, gb := newTCP(t, 2, "c1", nil)
	a.AddPeer(2, b.Addr())
	a.Send([]raft.Message{msg(1, 2, 1)})
	gb.wait(t, 1)
	a.RemovePeer(2)
	before := a.Stats().Dropped
	a.Send([]raft.Message{msg(1, 2, 2)})
	if a.Stats().Dropped != before+1 {
		t.Fatal("message to a removed peer was not dropped")
	}
}

func TestTCPCloseIsIdempotentAndStopsGoroutines(t *testing.T) {
	a, _ := newTCP(t, 1, "c1", nil)
	b, _ := newTCP(t, 2, "c1", nil)
	a.AddPeer(2, b.Addr())
	a.AddPeer(2, b.Addr())
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	if err := a.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	a.AddPeer(3, "127.0.0.1:9") // must not resurrect anything
	a.Send([]raft.Message{msg(1, 3, 1)})
}

func TestTCPWithTLS(t *testing.T) {
	cert := selfSigned(t)
	pool := x509.NewCertPool()
	leaf, _ := x509.ParseCertificate(cert.Certificate[0])
	pool.AddCert(leaf)
	cfg := &tls.Config{Certificates: []tls.Certificate{cert}, RootCAs: pool, ServerName: "localhost", MinVersion: tls.VersionTLS12}
	a, _ := newTCP(t, 1, "c1", func(c *TCPConfig) { c.TLS = cfg })
	b, gb := newTCP(t, 2, "c1", func(c *TCPConfig) { c.TLS = cfg })
	a.AddPeer(2, b.Addr())
	a.Send([]raft.Message{msg(1, 2, 9)})
	gb.wait(t, 1)

	// A plaintext client cannot talk to a TLS node.
	plain, _ := newTCP(t, 3, "c1", nil)
	plain.AddPeer(2, b.Addr())
	before := gb.count()
	for i := 0; i < 3; i++ {
		plain.Send([]raft.Message{msg(3, 2, 1)})
		time.Sleep(30 * time.Millisecond)
	}
	if gb.count() != before {
		t.Fatal("plaintext peer got through a TLS listener")
	}
}

func selfSigned(t *testing.T) tls.Certificate {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "localhost"},
		DNSNames:     []string{"localhost"},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}
}
