# Performance

These numbers describe **one run on one shared machine** (a 16-core VPS, loopback
network, ordinary virtual disk) with all three nodes in the same process. They show
how the operations compare with each other, not what a production deployment will
do. Run `kvbench` against your own hardware before drawing conclusions.

```sh
kvbench -local 3 -workload mixed -n 10000 -c 32 -read-ratio 0.8
kvbench -endpoints a:8000,b:8000,c:8000 -workload fill -duration 30s -c 64 -value-size 1024
```

## Results (3 nodes, 32 concurrent clients, 128-byte values)

| Workload | Operations | Throughput | p50 | p99 |
|---|---|---|---|---|
| fill (6,000 distinct keys) | writes | 2,336 ops/s | 11.8 ms | 45 ms |
| overwrite | writes | 1,681 ops/s | 10.2 ms | 22.5 ms |
| read, linearizable | reads | 26,245 ops/s | 0.97 ms | 5.8 ms |
| read, serializable | reads | 27,495 ops/s | 0.74 ms | 7.1 ms |
| mixed, 80% reads | both | 3,782 ops/s | 8.3 ms | 17.3 ms |
| cas, 8 workers on one key | read + compare-and-set loops | 181 ops/s | 31 ms | 193 ms |
| watch, 4 watchers | change-to-delivery latency | 6,000 of 6,000 events delivered | 7.9 ms | 13.9 ms |

The compare-and-set run ended with the counter at exactly 600 after 600 successful
increments, which is also a correctness check.

One observation worth reporting honestly: the overwrite run had a single operation
that took 1.44 s (visible as its p99.9). It was one stall in one run and was not
diagnosed; if you see tail spikes in your environment, look at fsync latency, a
leader election and compaction first.

## Why writes cost what they do

A write is committed only after a majority has **fsynced** it, so write latency is
mostly disk latency. On this machine:

| Operation | Cost |
|---|---|
| Append to the WAL, no fsync | ~4 µs |
| Append to the WAL, fsync | ~1,400 µs |

Throughput is helped by batching: up to 128 waiting proposals share one replication
round and so one fsync per node, which is why 32 clients get far more than
`1 / fsync-latency` writes per second. Reads avoid the log entirely, so they are an
order of magnitude faster, and a serializable read on a follower removes the
leadership check.

## Storage engine

* Writes go to the WAL and an in-memory skip list. A full memtable becomes a level-0
  SSTable; leveled compaction merges tables down, dropping overwritten values and
  (once nothing older can exist below) tombstones.
* Data blocks are LZ compressed when that saves at least an eighth of the block. On
  compressible JSON-like values tables shrink to well under half their size.
* A sharded LRU cache keeps decoded blocks; compaction reads through it without
  filling it, so a compaction cannot evict hot data. A Bloom filter per table lets
  point lookups skip tables that cannot hold the key.
* Writers stall when level 0 has too many tables (`L0StallTrigger`) so compaction
  can catch up.

`make bench` runs the Go micro-benchmarks for each layer (memtable, bloom filter,
WAL, SSTable with and without the cache, merge, LSM, state machine, Raft).

## Tuning

| Goal | Knob |
|---|---|
| Lower write latency | Faster disk for `-data-dir`; the leader's fsync dominates |
| Faster elections after a failure | Lower `-tick-ms` / `-election-ticks`, at the cost of more false elections on a noisy network |
| Fewer snapshots | Raise `-snapshot-every`; snapshots are built in memory |
| Bigger read working set | The block cache defaults to 32 MiB (`lsm.Options.BlockCacheBytes`) |
| Absorb write bursts | Larger `-memtable-mb` |
