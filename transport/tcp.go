package transport

import (
	"bufio"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/VegetableDev0701/hello-go/internal/codec"
	"github.com/VegetableDev0701/hello-go/raft"
)

const (
	helloMagic = "KVT1"
	// MaxFrameSize bounds a single message on the wire (snapshots included).
	MaxFrameSize = 256 << 20
)

// TCPConfig configures a TCP transport.
type TCPConfig struct {
	// ID is this node's id.
	ID uint64
	// ListenAddr is the address to listen on, e.g. "127.0.0.1:7000". Port 0
	// picks a free one; use Addr to learn it.
	ListenAddr string
	// AdvertiseAddr is what peers should dial to reach us. Defaults to the
	// listener address.
	AdvertiseAddr string
	// ClusterID must match on both ends of a connection.
	ClusterID string
	// TLS, if set, wraps every connection (client and server side).
	TLS *tls.Config
	// QueueSize is the per-peer send queue length. Default 4096.
	QueueSize int
	// DialTimeout bounds one connection attempt. Default 2s.
	DialTimeout time.Duration
	// WriteTimeout bounds one frame write. Default 10s.
	WriteTimeout time.Duration
}

func (c *TCPConfig) fill() {
	if c.QueueSize <= 0 {
		c.QueueSize = 4096
	}
	if c.DialTimeout <= 0 {
		c.DialTimeout = 2 * time.Second
	}
	if c.WriteTimeout <= 0 {
		c.WriteTimeout = 10 * time.Second
	}
}

// TCP is a Transport over TCP connections with one outgoing connection and
// send queue per peer.
type TCP struct {
	cfg  TCPConfig
	ln   net.Listener
	addr string

	handler atomic.Pointer[Handler]
	closed  atomic.Bool
	wg      sync.WaitGroup

	mu    sync.Mutex
	peers map[uint64]*peer
	conns map[net.Conn]struct{}

	sent, received, dropped, dials atomic.Uint64
}

// NewTCP starts listening and returns a transport.
func NewTCP(cfg TCPConfig) (*TCP, error) {
	cfg.fill()
	ln, err := net.Listen("tcp", cfg.ListenAddr)
	if err != nil {
		return nil, err
	}
	if cfg.TLS != nil {
		ln = tls.NewListener(ln, cfg.TLS)
	}
	t := &TCP{cfg: cfg, ln: ln, addr: ln.Addr().String(), peers: map[uint64]*peer{}, conns: map[net.Conn]struct{}{}}
	if t.cfg.AdvertiseAddr == "" {
		t.cfg.AdvertiseAddr = t.addr
	}
	t.wg.Add(1)
	go t.acceptLoop()
	return t, nil
}

// Addr returns the actual listen address.
func (t *TCP) Addr() string { return t.addr }

// SetHandler implements Transport.
func (t *TCP) SetHandler(h Handler) { t.handler.Store(&h) }

// Stats returns cumulative counters.
func (t *TCP) Stats() Stats {
	return Stats{Sent: t.sent.Load(), Received: t.received.Load(), Dropped: t.dropped.Load(), Dials: t.dials.Load()}
}

// ---- sending ----

type peer struct {
	id    uint64
	addr  atomic.Value // string
	queue chan []byte
	stop  chan struct{}
}

// AddPeer implements Transport.
func (t *TCP) AddPeer(id uint64, addr string) {
	if id == t.cfg.ID || addr == "" {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed.Load() {
		return
	}
	if p, ok := t.peers[id]; ok {
		p.addr.Store(addr)
		return
	}
	p := &peer{id: id, queue: make(chan []byte, t.cfg.QueueSize), stop: make(chan struct{})}
	p.addr.Store(addr)
	t.peers[id] = p
	t.wg.Add(1)
	go t.sendLoop(p)
}

// RemovePeer implements Transport.
func (t *TCP) RemovePeer(id uint64) {
	t.mu.Lock()
	p := t.peers[id]
	delete(t.peers, id)
	t.mu.Unlock()
	if p != nil {
		close(p.stop)
	}
}

// Send implements Transport.
func (t *TCP) Send(msgs []raft.Message) {
	for _, m := range msgs {
		t.mu.Lock()
		p := t.peers[m.To]
		t.mu.Unlock()
		if p == nil {
			t.dropped.Add(1)
			continue
		}
		select {
		case p.queue <- m.Encode():
		default:
			t.dropped.Add(1)
		}
	}
}

func (t *TCP) hello() []byte {
	b := append([]byte(nil), helloMagic...)
	b = codec.AppendBytes(b, []byte(t.cfg.ClusterID))
	b = codec.AppendUvarint(b, t.cfg.ID)
	return codec.AppendBytes(b, []byte(t.cfg.AdvertiseAddr))
}

func (t *TCP) dial(addr string) (net.Conn, error) {
	t.dials.Add(1)
	d := net.Dialer{Timeout: t.cfg.DialTimeout}
	if t.cfg.TLS != nil {
		return tls.DialWithDialer(&d, "tcp", addr, t.cfg.TLS)
	}
	return d.Dial("tcp", addr)
}

func writeFrame(w io.Writer, payload []byte) error {
	var hdr [4]byte
	binary.BigEndian.PutUint32(hdr[:], uint32(len(payload)))
	if _, err := w.Write(hdr[:]); err != nil {
		return err
	}
	_, err := w.Write(payload)
	return err
}

func readFrame(r io.Reader) ([]byte, error) {
	var hdr [4]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return nil, err
	}
	n := binary.BigEndian.Uint32(hdr[:])
	if n > MaxFrameSize {
		return nil, fmt.Errorf("transport: frame of %d bytes exceeds limit", n)
	}
	buf := make([]byte, n)
	_, err := io.ReadFull(r, buf)
	return buf, err
}

func (t *TCP) sendLoop(p *peer) {
	defer t.wg.Done()
	backoff := 50 * time.Millisecond
	for {
		select {
		case <-p.stop:
			return
		default:
		}
		if t.closed.Load() {
			return
		}
		conn, err := t.dial(p.addr.Load().(string))
		if err == nil {
			err = t.writeLoop(p, conn)
			conn.Close()
			backoff = 50 * time.Millisecond
		}
		// Messages queued while the peer was down are stale by now; Raft will
		// resend what matters.
		t.drain(p)
		select {
		case <-p.stop:
			return
		case <-time.After(backoff + time.Duration(rand.Int63n(int64(backoff)))):
		}
		if backoff < 2*time.Second {
			backoff *= 2
		}
	}
}

func (t *TCP) drain(p *peer) {
	for {
		select {
		case <-p.queue:
			t.dropped.Add(1)
		default:
			return
		}
	}
}

func (t *TCP) writeLoop(p *peer, conn net.Conn) error {
	bw := bufio.NewWriterSize(conn, 64<<10)
	_ = conn.SetWriteDeadline(time.Now().Add(t.cfg.WriteTimeout))
	if err := writeFrame(bw, t.hello()); err != nil {
		return err
	}
	if err := bw.Flush(); err != nil {
		return err
	}
	// Detect the remote closing the connection.
	closedCh := make(chan struct{})
	go func() {
		_, _ = io.Copy(io.Discard, conn)
		close(closedCh)
	}()
	for {
		select {
		case <-p.stop:
			return nil
		case <-closedCh:
			return errors.New("transport: connection closed by peer")
		case payload := <-p.queue:
			_ = conn.SetWriteDeadline(time.Now().Add(t.cfg.WriteTimeout))
			if err := writeFrame(bw, payload); err != nil {
				return err
			}
			// Batch whatever else is already waiting into the same flush.
			for more := true; more; {
				select {
				case next := <-p.queue:
					if err := writeFrame(bw, next); err != nil {
						return err
					}
					t.sent.Add(1)
				default:
					more = false
				}
			}
			t.sent.Add(1)
			if err := bw.Flush(); err != nil {
				return err
			}
		}
	}
}

// ---- receiving ----

func (t *TCP) acceptLoop() {
	defer t.wg.Done()
	for {
		conn, err := t.ln.Accept()
		if err != nil {
			if t.closed.Load() {
				return
			}
			time.Sleep(10 * time.Millisecond)
			continue
		}
		t.mu.Lock()
		if t.closed.Load() {
			t.mu.Unlock()
			conn.Close()
			return
		}
		t.conns[conn] = struct{}{}
		t.mu.Unlock()
		t.wg.Add(1)
		go t.serve(conn)
	}
}

func (t *TCP) serve(conn net.Conn) {
	defer t.wg.Done()
	defer func() {
		conn.Close()
		t.mu.Lock()
		delete(t.conns, conn)
		t.mu.Unlock()
	}()
	br := bufio.NewReaderSize(conn, 64<<10)
	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	hello, err := readFrame(br)
	if err != nil {
		return
	}
	fromID, fromAddr, err := t.checkHello(hello)
	if err != nil {
		return
	}
	_ = conn.SetReadDeadline(time.Time{})
	// Learn how to reach a peer we were not told about.
	t.mu.Lock()
	_, known := t.peers[fromID]
	t.mu.Unlock()
	if !known {
		t.AddPeer(fromID, fromAddr)
	}
	for {
		payload, err := readFrame(br)
		if err != nil {
			return
		}
		m, err := raft.DecodeMessage(payload)
		if err != nil {
			return // a peer speaking garbage gets disconnected
		}
		t.received.Add(1)
		if h := t.handler.Load(); h != nil {
			(*h)(m)
		}
	}
}

func (t *TCP) checkHello(b []byte) (uint64, string, error) {
	if len(b) < len(helloMagic) || string(b[:len(helloMagic)]) != helloMagic {
		return 0, "", errors.New("transport: bad hello magic")
	}
	r := codec.NewReader(b[len(helloMagic):])
	cluster := r.Bytes()
	id := r.Uvarint()
	addr := r.Bytes()
	if r.Err() != nil || r.Len() != 0 || id == raft.None {
		return 0, "", errors.New("transport: malformed hello")
	}
	if string(cluster) != t.cfg.ClusterID {
		return 0, "", errors.New("transport: cluster id mismatch")
	}
	return id, string(addr), nil
}

// Close implements Transport.
func (t *TCP) Close() error {
	t.mu.Lock()
	if t.closed.Swap(true) {
		t.mu.Unlock()
		return nil
	}
	err := t.ln.Close()
	for _, p := range t.peers {
		close(p.stop)
	}
	t.peers = map[uint64]*peer{}
	for c := range t.conns {
		c.Close()
	}
	t.mu.Unlock()
	t.wg.Wait()
	return err
}
