# HTTP API

All endpoints are under the client address of any node (default port 8000). Values
and keys in JSON are base64 (Go's `[]byte` encoding), so arbitrary binary data is
safe. When authentication is enabled, send `Authorization: Bearer <token>`.

A request to a follower that needs the leader is answered `307` with a `Location`
header naming the leader; most HTTP clients (and `curl -L`) follow it, and the Go
client library does so itself.

## Routes

| Route | Role | Purpose |
|---|---|---|
| `GET /healthz` | none | Process is alive and its replica has not failed |
| `GET /readyz` | none | This node knows a leader (503 otherwise) |
| `GET /metrics` | read | Prometheus text metrics |
| `GET /v1/kv/{key...}` | read | Read one key's value (`HEAD` for metadata only) |
| `PUT /v1/kv/{key...}` | write | Write one key |
| `DELETE /v1/kv/{key...}` | write | Delete one key |
| `GET /v1/range` | read | Read many keys |
| `POST /v1/txn` | write | Conditional batch of writes |
| `POST /v1/delete_range` | write | Delete a range or prefix |
| `GET /v1/watch` | read | Stream changes (server-sent events) |
| `GET /v1/status` | read | This node's status |
| `GET /v1/members` | read | Cluster membership and the leader's id |
| `POST /v1/members` | admin | Add a member |
| `DELETE /v1/members/{id}` | admin | Remove a member |
| `POST /v1/transfer-leader` | admin | Move leadership to another node |
| `POST /v1/admin/compact` | admin | Compact this node's local storage |

Roles are ordered `read < write < admin`.

## Single keys

```sh
# write (value is the request body); optional ?ttl=30s or ?ttl_ms=30000
curl -L -X PUT 'http://127.0.0.1:8000/v1/kv/greeting' --data-binary 'hello'
# => {"revision":12}

# read: the body is the raw value; revisions come back as headers
curl -L -i 'http://127.0.0.1:8000/v1/kv/greeting'
# X-KV-Mod-Revision: 12   X-KV-Create-Revision: 12   X-KV-Revision: 12

curl -L -X DELETE 'http://127.0.0.1:8000/v1/kv/greeting'
# => {"revision":13,"deleted":1}
```

Conditions on a write: `?if_absent=true`, or `?if_mod_revision=N`. A failed
condition returns `412` with `code: precondition_failed` and writes nothing.

Reads default to *linearizable*. Add `?consistency=serializable` to let any node
answer from its local state (the response then carries `X-KV-Stale: true`).

For retries that must not run twice, send `X-KV-Client-ID` and `X-KV-Seq` with the
write; see [CONSISTENCY.md](CONSISTENCY.md). The Go client does this automatically.

## Ranges

`GET /v1/range` takes one of `key`, `prefix`, or `start`/`end` (half open). Each also
exists as `key_b64`, `prefix_b64`, `start_b64`, `end_b64` for binary values. Other
parameters: `limit`, `keys_only=true`, `consistency`.

```sh
curl -L 'http://127.0.0.1:8000/v1/range?prefix=user/&limit=100&keys_only=true'
# => {"kvs":[{"key":"dXNlci8x","mod_revision":4,"create_revision":4}],"more":false,"revision":20}
```

## Transactions

```sh
curl -L -X POST 'http://127.0.0.1:8000/v1/txn' -d '{
  "compare": [
    {"key":"YmFsYW5jZQ==","target":"value","op":"=","value":"MTAw"}
  ],
  "success": [
    {"type":"put","key":"YmFsYW5jZQ==","value":"NzA=","prev":true},
    {"type":"put","key":"bGVkZ2VyLzE=","value":"LTMw"}
  ],
  "failure": [
    {"type":"put","key":"ZmFpbGVk","value":"MQ=="}
  ]
}'
# => {"succeeded":true,"revision":31,"results":[{"type":"put","had_prev":true,"prev_value":"MTAw"}, ...]}
```

Compare `target` is one of `exists` (revision 1 = must exist, 0 = must be absent),
`value`, `mod_revision`, `create_revision`; `op` is `=`, `!=`, `<` or `>` (value and
exists compares allow only `=` and `!=`). Mutation `type` is `put`, `delete` or
`delete_range`; `put` accepts `ttl_ms`. A transaction may hold up to 256 mutations
and 64 compares. Mutations later in a transaction see the earlier ones.

`POST /v1/delete_range` takes `{"start":..., "end":..., "prefix":true|false}`; the
response has `more: true` if the per-command cap (100,000 keys) was hit, in which
case repeat the request.

## Watching

```sh
curl -N -L 'http://127.0.0.1:8000/v1/watch?prefix=config/&from=100'
```

The response is `text/event-stream`. Each event has `id:` (its revision), `event:`
(`put`, `delete` or `expire`) and `data:` (JSON). Lines starting with `:` are
heartbeats. `from` replays history starting at that revision; `Last-Event-ID`
resumes after the last id delivered. `410` or an `event: compacted` means the history
is gone; re-read and watch again.

## Cluster

```sh
curl -L 'http://127.0.0.1:8000/v1/members'
curl -L -X POST   'http://127.0.0.1:8000/v1/members' -d '{"id":4,"raft_addr":"10.0.0.4:7000","client_addr":"10.0.0.4:8000"}'
curl -L -X DELETE 'http://127.0.0.1:8000/v1/members/2'
curl -L -X POST   'http://127.0.0.1:8000/v1/transfer-leader' -d '{"to":3}'
curl -X POST 'http://127.0.0.1:8000/v1/admin/compact'   # this node only
```

## Errors

Every non-2xx response is `{"code":"...","message":"...","leader":"host:port"}`.

| HTTP | `code` | Meaning |
|---|---|---|
| 307 | `not_leader` | Follow `Location` / `leader` |
| 400 | `invalid` | Malformed request, bad parameter or limit exceeded |
| 401 | `unauthorized` | Missing or unknown token |
| 403 | `forbidden` | Token's role is too low |
| 404 | `not_found` | Key absent |
| 409 | `stale_sequence` | A newer sequence number was already used by this client id |
| 410 | `compacted` | Requested watch history is gone |
| 412 | `precondition_failed` | A write condition did not hold |
| 413 | `too_large` | Key over 4 KiB or value over 1 MiB |
| 429 | `rate_limited` | Per-client rate limit; honour `Retry-After` |
| 503 | `no_leader`, `unavailable` | Election in progress or leadership changed; retry |
| 504 | `timeout` | The request timed out |
