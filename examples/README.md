# Examples

Complete programs built on the [client library](../client). Each takes `-endpoints`
and has a test that runs it against an in-process cluster
(`go test ./examples/...`).

| Program | What it shows |
|---|---|
| [`counter`](counter) | Optimistic concurrency: many goroutines increment one counter with compare-and-set and no update is lost |
| [`election`](election) | Leader election on a distributed lock; leaders never overlap; fencing tokens |
| [`configwatch`](configwatch) | A live in-memory view of a key prefix: load, watch from the loaded revision, reload if the watch falls behind |
| [`jobqueue`](jobqueue) | A work queue: atomic claim with an expiring lease, completion by transaction, recovery when a worker crashes |

```sh
go run ./examples/counter -endpoints 127.0.0.1:8001,127.0.0.1:8002,127.0.0.1:8003
```
