# hello-go

A distributed key-value store written in Go from scratch.

Planned layers, bottom to top:

1. checksums and binary encoding helpers
2. write-ahead log with segment rotation and crash recovery
3. in-memory skip list (memtable)
4. bloom filters and sorted string tables
5. LSM-tree storage engine with flushing and compaction
6. Raft consensus (election, replication, snapshots)
7. network server, client library and CLI

Everything is standard library only.

## Development

```
make test
make race
```
