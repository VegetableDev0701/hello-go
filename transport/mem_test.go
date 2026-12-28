package transport

import (
	"sync"
	"testing"
	"time"

	"github.com/VegetableDev0701/hello-go/raft"
)

type collector struct {
	mu   sync.Mutex
	msgs []raft.Message
}

func (c *collector) handle(m raft.Message) {
	c.mu.Lock()
	c.msgs = append(c.msgs, m)
	c.mu.Unlock()
}

func (c *collector) count() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.msgs)
}

func (c *collector) wait(t *testing.T, n int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if c.count() >= n {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("got %d messages, want %d", c.count(), n)
}

func msg(from, to uint64, term uint64) raft.Message {
	return raft.Message{Type: raft.MsgApp, From: from, To: to, Term: term, Entries: []raft.Entry{{Term: term, Index: 1, Data: []byte("x")}}}
}

func TestMemDelivers(t *testing.T) {
	n := NewNetwork(1)
	a, b := n.Endpoint(1), n.Endpoint(2)
	defer a.Close()
	defer b.Close()
	var got collector
	b.SetHandler(got.handle)
	a.Send([]raft.Message{msg(1, 2, 5), msg(1, 2, 6)})
	got.wait(t, 2)
	if got.msgs[0].Term != 5 || string(got.msgs[1].Entries[0].Data) != "x" {
		t.Fatalf("got %+v", got.msgs)
	}
}

func TestMemPartitionAndHeal(t *testing.T) {
	n := NewNetwork(1)
	a, b, c := n.Endpoint(1), n.Endpoint(2), n.Endpoint(3)
	defer a.Close()
	defer b.Close()
	defer c.Close()
	var gb, gc collector
	b.SetHandler(gb.handle)
	c.SetHandler(gc.handle)
	n.Partition([]uint64{1, 2}, []uint64{3})
	a.Send([]raft.Message{msg(1, 2, 1), msg(1, 3, 1)})
	gb.wait(t, 1)
	time.Sleep(30 * time.Millisecond)
	if gc.count() != 0 {
		t.Fatal("message crossed the partition")
	}
	n.Heal()
	a.Send([]raft.Message{msg(1, 3, 2)})
	gc.wait(t, 1)
}

func TestMemIsolate(t *testing.T) {
	n := NewNetwork(1)
	a, b := n.Endpoint(1), n.Endpoint(2)
	defer a.Close()
	defer b.Close()
	var ga, gb collector
	a.SetHandler(ga.handle)
	b.SetHandler(gb.handle)
	n.Isolate(2)
	a.Send([]raft.Message{msg(1, 2, 1)})
	b.Send([]raft.Message{msg(2, 1, 1)})
	time.Sleep(30 * time.Millisecond)
	if ga.count()+gb.count() != 0 {
		t.Fatal("isolated node exchanged messages")
	}
	if a.Stats().Dropped != 1 {
		t.Fatalf("dropped = %d", a.Stats().Dropped)
	}
}

func TestMemDropRate(t *testing.T) {
	n := NewNetwork(7)
	a, b := n.Endpoint(1), n.Endpoint(2)
	defer a.Close()
	defer b.Close()
	var got collector
	b.SetHandler(got.handle)
	n.SetDropRate(0.5)
	for i := 0; i < 400; i++ {
		a.Send([]raft.Message{msg(1, 2, uint64(i+1))})
	}
	time.Sleep(100 * time.Millisecond)
	if c := got.count(); c < 120 || c > 280 {
		t.Fatalf("delivered %d of 400 at a 50%% drop rate", c)
	}
}

func TestMemClosedEndpointDropsAndReopens(t *testing.T) {
	n := NewNetwork(1)
	a, b := n.Endpoint(1), n.Endpoint(2)
	defer a.Close()
	var g1 collector
	b.SetHandler(g1.handle)
	_ = b.Close()
	if err := b.Close(); err == nil {
		t.Fatal("double close not reported")
	}
	a.Send([]raft.Message{msg(1, 2, 1)})
	time.Sleep(20 * time.Millisecond)
	if g1.count() != 0 {
		t.Fatal("closed endpoint received a message")
	}
	b2 := n.Endpoint(2) // a restarted node gets a fresh endpoint
	defer b2.Close()
	var g2 collector
	b2.SetHandler(g2.handle)
	a.Send([]raft.Message{msg(1, 2, 2)})
	g2.wait(t, 1)
}

func TestMemMessageToUnknownNodeIsDropped(t *testing.T) {
	n := NewNetwork(1)
	a := n.Endpoint(1)
	defer a.Close()
	a.Send([]raft.Message{msg(1, 9, 1)})
	if a.Stats().Dropped != 1 {
		t.Fatal("not counted as dropped")
	}
}
