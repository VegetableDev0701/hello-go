# Changelog

All notable changes are recorded here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

## [Unreleased]

### Added

* Storage engine: write-ahead log, skip-list memtable, checksummed SSTables with
  Bloom filters and optional LZ block compression, leveled compaction with
  ref-counted versions, a shared block cache, a crash-safe manifest.
* Raft: elections with pre-vote and check-quorum, replication with batching,
  snapshots, read-index reads, leader transfer, single-server membership changes,
  and a durable journal-backed log store.
* Replicated state machine: transactions with value and revision compares, per-client
  sessions for exactly-once writes, TTLs on a deterministic logical clock, a watch
  feed with resume, compressed snapshots.
* HTTP API with bearer-token roles, per-client rate limiting, an audit trail,
  Prometheus metrics, server-sent-event watches and cluster administration.
* Go client with leader discovery, retries, watch resume, JSON-lines dump and load,
  and a distributed mutex with fencing tokens.
* Commands `kvd` (node), `kvctl` (CLI) and `kvbench` (load generator).
* Container image and a three-node `docker compose` example.
* Four example programs, an end-to-end suite that runs the real binaries, fuzz
  targets for every decoder of untrusted input, and a randomised Raft soak test.

### Known limits

* Snapshots are built in memory and travel as a single message (256 MiB maximum).
* Watch history is in memory and is not persisted across restarts.
* No licence has been chosen.
