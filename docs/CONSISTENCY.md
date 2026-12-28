# Consistency guarantees

## Writes

Every write goes through Raft, so all nodes apply writes in a single agreed order.
A write that returns success has been durably stored (fsynced) by a majority of the
nodes and applied on the leader.

* **Linearizable.** A write takes effect at one point between its start and its
  response, and every later linearizable read sees it.
* **Atomic transactions.** A `txn` (compare conditions, then a branch of puts and
  deletes) is applied as one unit: other clients see all of it or none of it.
* **Optimistic concurrency.** Every key has `mod_revision` (the log index of its
  last write) and `create_revision`. Compare-and-set on a revision is the building
  block for counters, locks and leases.

### Exactly-once writes

Networks lose replies. A client that retries a write after a timeout could apply it
twice, so the client library gives each in-flight write a *session*: a random
client id plus a sequence number, sent with the request and reused for every retry
of that operation. The state machine remembers the last sequence number and answer
for each client; a repeated sequence number returns the original answer instead of
running again, and an older one is refused (`409 stale_sequence`).

This is tested by a transport that delivers a write and then drops the reply. With
sessions disabled the same test shows every write applied twice.

Limits: a client has one outstanding write per session slot (the library keeps a
pool of 16), and a session is forgotten after 24 hours of inactivity.

## Reads

| Mode | How | Guarantee |
|---|---|---|
| Linearizable (default) | Leader confirms leadership, state machine catches up | Sees every write that completed before the read started |
| Serializable (`consistency=serializable`) | Any node, local state | A consistent state that may lag; `X-KV-Stale: true` is set |

A read that returns "not found" under the linearizable mode is as authoritative as
one that returns a value.

## Watches

* Events are delivered in log order; all events of one transaction share a revision
  and are delivered together.
* Each event's SSE id is its revision. Reconnecting with `Last-Event-ID` (the
  client library does this) resumes with no gap and no repeat.
* History is kept in memory (8192 events by default). A watcher that asks for older
  revisions, or falls too far behind, gets `410`/`compacted` and must re-read the
  current state and watch again from its revision. The `configwatch` example shows
  the pattern.
* History is not persisted: after a node restarts, only events from that point on
  are available on that node.

## TTLs

A key's deadline is `logical clock at write + TTL`. The logical clock only moves
forward and is identical on every replica. Keys past their deadline are invisible to
reads immediately, and are physically removed by the periodic sweep; removal emits an
`expire` event. Clients with badly wrong clocks do not matter, because only the
proposer's timestamps *as applied through the log* count, and the clock never goes
backwards. Practical resolution is about one second plus the heartbeat of the sweep.

## What is not guaranteed

* Dumps (`kvctl dump`) read page by page and are not a point-in-time snapshot.
* A cluster that loses a majority of nodes stops accepting writes (it never accepts
  them on a minority). Reads in serializable mode still work on surviving nodes.
* Serializable reads and watches on a follower can be behind the leader.
* There is no authentication of one *client* from another beyond bearer-token roles.
