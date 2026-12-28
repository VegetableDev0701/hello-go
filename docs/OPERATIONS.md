# Operations guide

## Running a node

```sh
kvd -id 1 -data-dir /var/lib/kv \
    -listen-client 0.0.0.0:8000 -listen-raft 0.0.0.0:7000 \
    -advertise-client kv1.example.com:8000 -advertise-raft kv1.example.com:7000 \
    -peers '1=kv1.example.com:7000@kv1.example.com:8000,2=kv2...:7000@kv2...:8000,3=...' \
    -cluster-id prod -tokens "$(cat /etc/kv/tokens)"
```

`-peers` is the *initial* membership: `id=raftaddr@clientaddr`, comma separated, this
node included. Every initial node gets the same list. All state lives under
`-data-dir`. A configuration file (`-config kv.json`, same names with underscores,
for example `data_dir`, `client_listen`) is read first and flags override it;
unknown keys in the file are an error so typos are not silently ignored.
`kvd` reports every configuration problem at once and exits with status 2.

Use an odd number of nodes (3 or 5). Three nodes tolerate one failure, five tolerate
two.

### Flags

| Flag | Default | Meaning |
|---|---|---|
| `-id` | — | Node id, a positive integer unique in the cluster |
| `-data-dir` | — | Directory for all persistent state |
| `-cluster-id` | `kv-cluster` | Peers whose id differs are refused |
| `-listen-client`, `-advertise-client` | `127.0.0.1:8000` | Client API bind address and the address others should use |
| `-listen-raft`, `-advertise-raft` | `127.0.0.1:7000` | Peer traffic bind and advertised address |
| `-peers` | — | Initial members |
| `-tokens` | none | `token:role,...`; empty disables authentication |
| `-tls-cert`, `-tls-key`, `-tls-ca`, `-tls-server-name` | none | Enable TLS (see below) |
| `-tick-ms`, `-election-ticks`, `-heartbeat-ticks` | 100, 10, 1 | Raft timing: election timeout is 1–2× `tick × election-ticks` |
| `-snapshot-every` | 10000 | Applied entries between snapshots; negative disables |
| `-memtable-mb` | 4 | Memtable size |
| `-rate-limit`, `-rate-burst` | 0, 100 | Requests per second per client address |
| `-audit-log`, `-audit-keys` | off | Audit trail file; include request paths (keys) |
| `-pprof-listen` | off | Go profiling on a **loopback** address only |
| `-log-level` | `info` | `debug`, `info`, `warn`, `error` |

Tokens must be at least 8 characters. Roles: `read` (reads, status, metrics),
`write` (also writes), `admin` (also membership, leader transfer, compaction).

## TLS

With `-tls-cert` and `-tls-key`, the client API serves HTTPS. If `-tls-ca` is also
set, the peer transport uses **mutual** TLS: every node must present a certificate
signed by that CA, and `-tls-server-name` is the name checked on peers. Certificates
need `127.0.0.1`/DNS SANs matching the addresses peers dial. Clients trust the CA
with `kvctl -ca ca.pem` (or `KV_CA`). Redirects between nodes keep the `https`
scheme automatically.

## Day-to-day with `kvctl`

```sh
export KV_ENDPOINTS=kv1:8000,kv2:8000,kv3:8000 KV_TOKEN=...
kvctl status                 # one line per node: role, term, applied index
kvctl members                # membership and who leads
kvctl put config/limit 100 && kvctl get config/limit
kvctl watch -prefix config/  # live changes
kvctl lock deploy -- ./deploy.sh   # run a command while holding a distributed lock
source <(kvctl completion bash)    # tab completion for commands and flags
```

## Changing membership

Add a node:

1. Start the new `kvd` with the same `-cluster-id` and a `-peers` list containing
   every existing member **and itself** (with its own addresses).
2. From any node: `kvctl members add ID RAFTADDR CLIENTADDR`.
3. The new node catches up from the log or a snapshot. Wait until
   `kvctl get -serializable` against it returns recent data.

Remove a node: `kvctl members remove ID`. The removed process notices it has been
removed, logs a warning and exits with status 0; do not restart it with its old
data. Change one member at a time and wait for each change to finish. To replace a
dead node, remove it first, then add the replacement (never run with more voting
members than you can reach a majority of).

To move leadership before maintenance on the current leader:
`kvctl transfer-leader ID`.

## Backup and restore

`kvctl dump -o backup.jsonl` writes every key as a JSON line; `kvctl load -i
backup.jsonl` writes them back (idempotent, in atomic batches). A dump is read page
by page, so it is not a point-in-time snapshot if writers are active, and TTLs are
not preserved. For a consistent copy of a node's raw state, stop it and copy its
data directory (the format is stable only for the same version).

Disaster recovery from a lost cluster: start a fresh cluster and `kvctl load` the most
recent dump. Revisions restart from 1.

## Monitoring

`/metrics` (Prometheus text format) exposes, among others:

| Metric | Meaning |
|---|---|
| `kv_is_leader` | 1 on the leader |
| `kv_raft_term`, `kv_applied_index` | Compare across nodes to spot a lagging replica |
| `kv_http_requests_total{route,code}` | Request counts by route and status |
| `kv_http_request_duration_seconds` | Latency histogram by route |
| `kv_proposals_total{outcome}` | Raft proposals that succeeded or failed |
| `kv_watch_streams` | Open watch connections |
| `kv_lsm_flushes_total`, `kv_lsm_compactions_total`, `kv_lsm_bytes` | Storage activity and size |
| `kv_block_cache_hits_total`, `kv_block_cache_misses_total`, `kv_block_cache_bytes` | Read cache effectiveness |

Alert on: no node with `kv_is_leader == 1`; `/readyz` failing on a majority;
`kv_applied_index` diverging by thousands between nodes; sustained 5xx.

## Limits

| Item | Limit |
|---|---|
| Key | 4 KiB |
| Value | 1 MiB |
| Mutations per transaction | 256 |
| Compares per transaction | 64 |
| Keys removed by one range delete | 100,000 (the response says `more`) |
| Peer message (includes a snapshot) | 256 MiB |

Because snapshots travel as one message held in memory, keep the data set a
replica must receive by snapshot comfortably below that limit and your memory.

## Security notes

* Run with tokens and TLS anywhere beyond localhost. Without tokens the API is open.
* Tokens are compared in constant time; the audit log records a short hash of the
  token, never the token. The audit log omits keys and values unless `-audit-keys`.
* Profiling (`-pprof-listen`) is refused unless the address is loopback.
* The Raft port carries every write: firewall it to the cluster, and use mutual TLS.

## Troubleshooting

| Symptom | Likely cause |
|---|---|
| `kvd: invalid configuration` | Read the full list; every problem is reported at once |
| Writes return 503 `no_leader` | A majority of nodes is down or cannot reach each other; check `kvctl status` and the peer addresses |
| A node never joins | `-cluster-id` mismatch (peers silently refuse it), or its advertised address is unreachable from the others |
| `/readyz` failing on one node | That node is partitioned from the leader |
| Reads return 307 forever | `-advertise-client` is not reachable from the client |
| High write latency | Disk fsync latency on the leader dominates; check storage |
