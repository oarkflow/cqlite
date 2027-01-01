# SQLite vs Badger vs cQlite and its kv package (key-value workload)

```
go test -run '^$' -bench . -benchtime 1s -count 5 -timeout 60m .
```

`RECORDS` (default 100000) and `VALUE_SIZE` (default 128) change the dataset.
Needs CGO for `mattn/go-sqlite3`.

- `BenchmarkKV`: writes survive a process crash, not power loss (SQLite and
  cQlite WAL with `synchronous=NORMAL`, Badger `SyncWrites=false`).
- `BenchmarkDurable`: sync on every commit. On macOS the engines do not sync
  equally hard: SQLite's default `fsync` does not flush the drive cache, and
  Badger uses `msync`. `sqlite-fullfsync` and cQlite (Go's `File.Sync`) do.
  Compare durable numbers on Linux before relying on them.
- SQLite writes are serialized in Go, since SQLite allows one writer.
- SQL keys are `TEXT PRIMARY KEY`, with no extra index for either engine.

## Resource usage and Linux runs

`run-linux.sh <output-dir>` cross-compiles with `zig cc` and runs both the
benchmarks and `TestResources` in a Linux container, where RSS and fsync are
meaningful. It needs `zig`, Docker and a local Linux image (`IMAGE`, default
`redis:latest`).
