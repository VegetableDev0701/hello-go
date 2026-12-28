# hello-go

A distributed, strongly consistent key-value store written in Go from scratch, using
only the standard library: an LSM-tree storage engine, the Raft consensus algorithm,
an HTTP API with transactions and watches, a client library, and a command line.

* **Replicated and durable.** Writes commit on a majority of nodes and are fsynced.
  A three-node cluster survives the loss of any one node, including `kill -9`.
* **Linearizable by default.** Reads and writes behave as if there were one copy.
  Cheaper `serializable` reads are available on any node.
* **Transactions.** Atomic multi-key writes guarded by compare conditions on values
  and revisions: the building block for counters, locks, leases and queues.
* **Exactly-once writes.** Client sessions make retries after lost replies safe.
* **TTLs and watches.** Keys can expire; clients can stream changes and resume without
  gaps.
* **Operable.** TLS (mutual between nodes), bearer-token roles, rate limiting, an audit
  trail, Prometheus metrics, online membership changes, leadership transfer, backups.

See [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) for how it works and
[docs/CONSISTENCY.md](docs/CONSISTENCY.md) for exactly what it promises.

## Quick start

Build and run three local nodes in one process, with a benchmark:

```sh
make build
bin/kvbench -local 3 -workload mixed -n 5000 -c 16
```

Or run a three-node cluster in containers:

```sh
docker compose up --build
docker compose exec kv1 kvctl status
```

Or start nodes by hand (three terminals, or one per machine):

```sh
PEERS='1=127.0.0.1:7001@127.0.0.1:8001,2=127.0.0.1:7002@127.0.0.1:8002,3=127.0.0.1:7003@127.0.0.1:8003'
bin/kvd -id 1 -data-dir /tmp/kv1 -listen-raft 127.0.0.1:7001 -listen-client 127.0.0.1:8001 -peers $PEERS
bin/kvd -id 2 -data-dir /tmp/kv2 -listen-raft 127.0.0.1:7002 -listen-client 127.0.0.1:8002 -peers $PEERS
bin/kvd -id 3 -data-dir /tmp/kv3 -listen-raft 127.0.0.1:7003 -listen-client 127.0.0.1:8003 -peers $PEERS
```

## Using it

```sh
export KV_ENDPOINTS=127.0.0.1:8001,127.0.0.1:8002,127.0.0.1:8003

kvctl put greeting hello
kvctl get greeting                       # hello
kvctl put -ttl 30s session/42 active     # expires on its own
kvctl cas state idle running             # set only if it still holds "idle"
kvctl get -prefix session/               # list keys under a prefix
kvctl watch -prefix session/             # stream changes
kvctl lock deploy -- ./deploy.sh         # run a command under a distributed lock
kvctl status                             # per-node role, term, applied index
```

From Go:

```go
cl, _ := client.New(client.Config{Endpoints: []string{"127.0.0.1:8001", "127.0.0.1:8002"}})

cl.Put(ctx, []byte("greeting"), []byte("hello"))
kv, _ := cl.Get(ctx, []byte("greeting"))

// Atomic transfer: only if the balance is still what we read.
res, _ := cl.Txn().
    If(client.ModRevision(key).Equal(kv.ModRevision)).
    Then(client.OpPut(key, newBalance), client.OpPut(ledgerKey, entry)).
    Commit(ctx)

for ev := range cl.Watch(ctx, client.WatchOptions{Prefix: []byte("config/")}) {
    fmt.Println(ev.Event.Type, string(ev.Event.Key))
}

m := cl.NewMutex("leader", 10*time.Second)
if err := m.Lock(ctx); err == nil { defer m.Unlock(ctx) }
```

The [`examples/`](examples) directory has complete programs: a lost-update-free
counter, leader election, a live configuration view, and a work queue that survives
worker crashes.

## Documentation

| Document | Contents |
|---|---|
| [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) | Layers, the write and read paths, durability and recovery |
| [docs/CONSISTENCY.md](docs/CONSISTENCY.md) | What is guaranteed, and what is not |
| [docs/API.md](docs/API.md) | The HTTP API with examples |
| [docs/OPERATIONS.md](docs/OPERATIONS.md) | Flags, TLS, auth, membership, backup, monitoring, limits |
| [docs/PERFORMANCE.md](docs/PERFORMANCE.md) | Measured numbers, with their caveats |
| [docs/TESTING.md](docs/TESTING.md) | How correctness is tested, including fault injection and fuzzing |

## Layout

```
cmd/kvd  cmd/kvctl  cmd/kvbench   the binaries
client/ server/ api/              the Go client, the HTTP server and their JSON types
store/                            the replicated state machine (transactions, TTL, watches)
replica/ raft/ transport/         consensus: node driver, algorithm, networking
lsm/ internal/{wal,memtable,sstable,merge,manifest,bloom,lz,cache,...}   storage engine
e2e/ examples/ docs/              end-to-end tests, example programs, documentation
```

## Development

```sh
make check     # gofmt and go vet
make short     # fast tests
make race      # all tests under the race detector
make e2e       # real kvd/kvctl processes
make fuzz      # short fuzzing pass
```

See [CONTRIBUTING.md](CONTRIBUTING.md) and [CHANGELOG.md](CHANGELOG.md).

## Status and limits

This is a complete, carefully tested implementation, but it has not run in
production. Known limits: snapshots are built in memory and sent as one message, so
very large data sets are not supported for catch-up by snapshot; membership changes
are one server at a time; watch history is kept in memory; compaction is not
rate-limited. [docs/TESTING.md](docs/TESTING.md) says what the tests do and do not
cover.

No licence has been chosen for this repository yet; until one is added, all rights are
reserved by the author.
