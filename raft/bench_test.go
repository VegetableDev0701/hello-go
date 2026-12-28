package raft

import "testing"

// BenchmarkCommit measures how fast a three-node cluster commits proposals when
// the network is a perfect in-memory queue: the cost is the protocol itself.
func BenchmarkCommit(b *testing.B) {
	c := newCluster(b, 3, clusterOpts{})
	l := c.waitLeader()
	data := make([]byte, 128)
	b.SetBytes(int64(len(data)))
	b.ResetTimer()
	var last uint64
	for i := 0; i < b.N; i++ {
		idx, _, err := l.n.Propose(data)
		if err != nil {
			b.Fatal(err)
		}
		last = idx
		if i%64 == 63 {
			c.settle()
		}
	}
	c.settle()
	for !c.appliedEverywhere(last) {
		c.tick(1)
	}
}

func BenchmarkEncodeMessage(b *testing.B) {
	m := Message{Type: MsgApp, From: 1, To: 2, Term: 9, Index: 100, LogTerm: 8, Commit: 99}
	for i := 0; i < 32; i++ {
		m.Entries = append(m.Entries, Entry{Term: 9, Index: uint64(101 + i), Data: make([]byte, 128)})
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		enc := m.Encode()
		if _, err := DecodeMessage(enc); err != nil {
			b.Fatal(err)
		}
	}
}
