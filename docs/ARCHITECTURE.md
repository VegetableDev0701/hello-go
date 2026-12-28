# Architecture

The system is a replicated key-value store. Clients talk HTTP to any node; writes
go through a Raft group so every node applies the same commands in the same order;
each node keeps its state in a log-structured merge tree (LSM) on local disk.

```
 client ──HTTP──▶ server ──▶ replica ──▶ raft ──▶ raft.FileStorage (journal on wal)
                    │            │                      │
                    │            └── transport (TCP) ◀──┘ messages to peers
                    ▼
                  store ◀── committed commands applied in log order
                    │
                    ▼
                   lsm ──▶ memtable, wal, sstable (+ lz, bloom, cache), manifest
```

## Layers, bottom to top

| Package | Role |
|---|---|
| `internal/checksum`, `internal/codec` | CRC-32C with masking; varint and length-prefixed encoding with a sticky-error reader |
| `internal/bloom`, `internal/lz`, `internal/cache` | Bloom filter; LZ4-style block compressor; sharded LRU cache |
| `internal/wal` | Segmented write-ahead log. Records are framed with a checksum. On open, the newest segment is scanned and a torn tail is truncated |
| `internal/memtable` | Skip list with tombstones and snapshot iterators |
| `internal/sstable` | Immutable sorted tables: data blocks (optionally LZ compressed), index, bloom filter, footer. Every block carries a checksum |
| `internal/merge` | K-way merging iterator; newest source wins; can drop tombstones |
| `internal/manifest` | Durable log of which tables exist at which level, with a crash-safe snapshot swap |
| `lsm` | The storage engine: WAL + memtable + leveled compaction, ref-counted versions so readers never see a table deleted under them, a shared block cache |
| `raft` | The consensus core as a deterministic state machine: pre-vote, check-quorum, leader transfer, read-index, snapshots, single-server membership changes. Storage is an interface; `FileStorage` is the durable implementation |
| `transport` | Moves Raft messages: an in-memory network for tests and a TCP transport with handshake, reconnect, batching and optional mutual TLS |
| `replica` | Runs one Raft node as a service: one goroutine owns it, batches proposals, applies committed entries to a state machine, resolves callers, takes snapshots, tracks membership |
| `store` | The replicated state machine: transactions, per-client sessions, TTLs, the watch feed, snapshots |
| `server`, `api` | The HTTP interface and its JSON types |
| `client` | The Go client: leader discovery, retries, exactly-once writes, watch resume, a distributed mutex |
| `internal/daemon`, `cmd/kvd` | Wires a node together from configuration |
| `internal/cli`, `cmd/kvctl` | The command line |
| `internal/bench`, `cmd/kvbench` | Load generation |

## The write path

1. A request reaches the leader's HTTP handler. A follower answers with a
   redirect to the leader's client address.
2. The server builds a `store.Command` and stamps it with the wall-clock time of
   the proposer. `replica.Propose` hands it to the replica goroutine, which batches
   waiting proposals into one `ProposeBatch`.
3. Raft appends the entries to its log. `FileStorage` writes them to the journal
   and fsyncs **before** any message that depends on them leaves the node.
4. A quorum acknowledges; the entries commit. Every node applies them, in order,
   to its `store`.
5. `store.Apply` runs the transaction against the LSM inside one atomic batch that
   also records the applied index, the logical clock and the client's session. The
   leader returns the result to the waiting HTTP handler.

The applied index lives *inside* the same LSM batch as the data it describes, so a
crash can never leave a state machine that has applied a command but forgotten it
(or the reverse). On restart the replica resumes delivery after that index.

## The read path

A linearizable read (the default) goes through `replica.ReadBarrier`: the leader
proves it is still leader with a heartbeat round (Raft's read-index protocol), then
waits until the local state machine has applied everything committed before the
request. A `consistency=serializable` read skips this and is answered by whichever
node receives it, possibly slightly behind.

## Time

Wall clocks differ between machines, so the state machine never reads one. Each
command carries the proposer's timestamp, and the store's *logical clock* is the
largest timestamp applied so far. TTL expiry compares against that clock, so every
replica agrees on which keys have expired. Because an idle cluster would never
advance the clock, the leader proposes a small "sweep" command every second, which
also deletes expired keys and idle sessions in bounded batches.

## Durability and recovery

| What | How it survives a crash |
|---|---|
| Raft term, vote, log | `raft.FileStorage` journal on the WAL, fsynced; periodically checkpointed into one record so replay time stays bounded |
| Raft snapshots | Written to a file with a checksum, then compaction is journaled; a crash between the two is repaired on open |
| Store data and applied index | LSM WAL; torn tails truncated; an interrupted snapshot restore leaves a marker that makes the next start discard the half-built database and reinstall the Raft snapshot |
| Table set | Manifest log; compaction results are applied atomically; orphan files from an interrupted flush are removed on open |
| Membership | Replicated through the log and mirrored to `members.json` |

## What is deliberately simple

* Snapshots are built in memory as one buffer (compressed when worthwhile) and sent
  as one Raft message, so the practical data-set size for a lagging replica to catch
  up through a snapshot is bounded by memory and the 256 MiB transport frame limit.
* Membership changes are one server at a time, as in the Raft dissertation.
* The watch history is an in-memory ring; a watcher that falls behind it is told
  to re-read.
* Compaction is local to each node and unthrottled.
