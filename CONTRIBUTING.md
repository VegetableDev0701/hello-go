# Contributing

## Ground rules

* **Standard library only.** The module has no third-party dependencies; keep it that
  way unless there is a very strong reason.
* **Every change comes with tests.** A bug fix starts with a test that fails.
* **Prove the test can fail.** For anything touching correctness (consensus, storage,
  the state machine, exactly-once semantics) temporarily break the rule you are
  protecting and confirm a test notices. [docs/TESTING.md](docs/TESTING.md) lists
  examples. Several tests in this repository were strengthened exactly because
  this check showed they passed on broken code.
* **Be honest in docs and messages.** If a number came from one noisy run, say so.

## Workflow

```sh
make check   # gofmt and go vet must be clean
make short   # fast tests
make race    # run before sending a change that touches concurrency
make e2e     # run before changing anything a process boundary can see
```

Always give long-running test commands a `-timeout`; a hung test is a bug to report,
not a reason to wait.

For changes to Raft, also run `make soak SEEDS=1000`. For changes to a decoder, run
the matching fuzz target for longer than the default, for example:

```sh
go test -run xxx -fuzz FuzzDecodeMessage -fuzztime 5m ./raft
```

## Code style

* Plain, small functions; comments explain *why*, not what.
* Errors carry context and wrap with `%w`; sentinel errors are exported only when
  callers branch on them.
* New wire formats are length-checked on decode and covered by a fuzz target.
* Concurrency is owned by one goroutine where possible (see `replica`); shared state
  is guarded by a lock named in the field's comment.

## Commits

One logical change per commit, with a message in the form `area: what and why in one
line`, for example `store: refuse sequence numbers older than the session's`. Every
commit should build and pass `make short`.
