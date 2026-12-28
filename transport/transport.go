// Package transport moves Raft messages between nodes. Delivery is best
// effort: Raft retransmits, so a transport may drop messages whenever a peer
// is unreachable or its queue is full, but it must never block the caller.
package transport

import "github.com/VegetableDev0701/hello-go/raft"

// Handler receives messages arriving from other nodes. It is called from
// transport goroutines and must return quickly.
type Handler func(raft.Message)

// Transport is the network face of one node.
type Transport interface {
	// Send queues messages for their To nodes. It never blocks on the network.
	Send(msgs []raft.Message)
	// SetHandler installs the receiver. Messages that arrive earlier are dropped.
	SetHandler(Handler)
	// AddPeer registers or updates the address of a node.
	AddPeer(id uint64, addr string)
	// RemovePeer forgets a node and drops anything queued for it.
	RemovePeer(id uint64)
	// Close stops all goroutines and connections.
	Close() error
}

// Stats are cumulative counters, mostly for tests and diagnostics.
type Stats struct {
	Sent     uint64 // messages handed to a connection
	Received uint64
	Dropped  uint64 // dropped because of a full queue, unknown peer or failure
	Dials    uint64 // connection attempts
}
