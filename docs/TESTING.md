# Testing

The test suite is most of the code on purpose: a consensus system is only as good
as the evidence that it stays correct when things go wrong.

```sh
make short   # unit and integration tests, no binaries built (fast)
make race    # everything under the race detector
make e2e     # build kvd and kvctl and run real processes
make fuzz    # a short pass over every decoder of untrusted bytes
make soak SEEDS=2000   # long randomised Raft fault injection
make bench   # micro-benchmarks
```

## What is tested, by layer

| Layer | Approach |
|---|---|
| Building blocks (`codec`, `checksum`, `bloom`, `lz`, `cache`, `histogram`, `ratelimit`, `metrics`) | Unit tests with known vectors and properties; the compressor and cache are also checked against hostile inputs and concurrency |
| `wal`, `sstable`, `manifest` | Torn-write and bit-flip recovery, corruption detection, crash-safe file swaps |
| `lsm` | A randomised model test (thousands of mixed operations, restarts, flushes and compactions compared with a plain map), concurrency tests, a test that iterators survive compaction |
| `raft` | A deterministic simulator with a manual clock and a lossy, partitionable, reordering network. After every step it checks election safety (one leader per term), log matching and state-machine safety. A randomised chaos run covers crashes, partitions, message loss and snapshots, on memory and on real files; `make soak` runs thousands of seeds |
| `replica` | Real elections over an in-memory network; a chaos test where concurrent clients run through partitions and crashes and afterwards **every acknowledged write must be applied exactly once, identically on every replica** |
| `store` | A reference-model test (random transactions with TTLs against a naive implementation), a test that two replicas fed the same commands, one rebuilt from snapshots, end byte-identical |
| `server`, `client` | Three-node clusters driven over HTTP: redirects, auth, rate limits, watches, failover, and a transport that loses replies to prove retries are exactly-once |
| `daemon`, `cli`, `e2e` | Real TCP between nodes; mutual TLS; rolling restarts; and the actual binaries: SIGKILL recovery, SIGTERM shutdown, config files, membership changes |

## Sabotage checks

A test that cannot fail proves nothing. For the rules that matter most, the
implementation was deliberately broken to confirm the tests notice. Examples that
were run and caught:

* compaction always dropping tombstones (deleted keys came back);
* compaction merging the newest data last (stale values won);
* a vote granted without comparing log freshness; committing older-term entries by
  counting; skipping the previous-entry check on append; never persisting term/vote;
  a leader that never steps down without a quorum;
* the replica acknowledging a write whose log slot was overwritten by a new leader
  (the chaos test reported acknowledged commands applied zero times);
* sessions disabled in the client (every write then applied twice);
* an unconditional unlock deleting another holder's lock.

Several of these runs first showed that a test was weaker than believed (it passed
under sabotage) and the test was then strengthened; the examples above are the
versions that fail correctly.

## Bugs the tests found along the way

* a malformed query string silently dropped its filter, which would have turned a
  damaged prefix into "every key";
* following a redirect to a dead leader consumed the client's retry budget during an
  election;
* the decompressor allocated the *declared* output size (gigabytes for a few hostile
  bytes);
* a container image that built but could not write its data volume as a non-root user.

## Fuzzing

`make fuzz` runs a few seconds on each of: the codec reader, manifest edits, SSTable
open and scan (compressed and plain seeds), WAL recovery of arbitrary tails, the LZ
decoder and round trip, Raft message/entry/snapshot/membership decoding, store
command and response decoding, `Apply` on arbitrary log bytes, snapshot parsing,
config parsing and the API's JSON-to-command conversion. Longer runs find more:
`go test -run xxx -fuzz FuzzApply -fuzztime 10m ./store`.

## Limits of this evidence

The tests run on one machine. They cannot reproduce real network behaviour (long
partitions across data centres, asymmetric failures), real disk failure modes
(lying fsync, silent corruption beyond checksums), or sustained production load.
Treat the system as a carefully tested implementation, not a battle-hardened one.
