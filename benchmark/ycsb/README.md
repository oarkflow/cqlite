# ycsb: cross-engine key-value benchmark (Phase P9.0)

```
go run ./ycsb -records 100000 -ops 200000 -threads 8 -tier process
go run ./ycsb -tier fsync -engines cqlite-kv,sqlite     # see caveat 2
```

Engines: `cqlite-kv` (embedded `kv`), `sqlite` (mattn, WITHOUT ROWID table),
`redis` (a real `redis-server` it spawns, AOF on), `cqlite-resp` (cQlite's
Redis API on loopback). Workloads: YCSB A, B, C, F with a Zipfian key choice.
Reports ops/s, p50, p99, p99.9 and errors.

## How to read it

1. **Embedded vs network rows are not comparable.** `cqlite-kv` and `sqlite`
   are in-process calls; `redis` and `cqlite-resp` pay a loopback round trip.
   Compare `redis` with `cqlite-resp`, and `cqlite-kv` with `sqlite`.
2. **Do not compare the `fsync` tier on macOS.** Redis calls `F_FULLFSYNC`
   there (drive-cache flush); SQLite and cQlite use plain `fsync`. Run the
   `fsync` tier on Linux, where all engines use `fdatasync`/`fsync`.
3. `process` tier: a write survives a process crash, not power loss
   (cqlite `SyncOff`, SQLite WAL+NORMAL, Redis AOF everysec).
4. The harness is closed-loop with a few clients, so tail latencies include
   client queueing. It does not yet measure RSS, open/recovery time, or
   datasets larger than RAM (needed for P9.1), and it has no Postgres or
   DynamoDB adapter yet.

## First smoke run (2026-12-31, M2 Pro, machine in use, single run, 20k keys)

Indicative only; the machine was not idle and each cell is one run.

| Workload | Engine | ops/s | p99 |
|---|---|---:|---:|
| B 95r/5u | redis | 76,840 | 260 µs |
| B 95r/5u | cqlite-resp | 60,944 | 233 µs |
| A 50r/50u | redis | 20,824 | 936 µs |
| A 50r/50u | cqlite-resp | 59,578 | 253 µs |
| C 100r | cqlite-kv | 3,105,369 | 4.3 µs |
| C 100r | sqlite | 201,024 | 500 µs |

Read-heavy over the wire, Redis was ahead of cQlite's Redis API by about 25%.
Write-heavy, cQlite was ahead, but Redis's AOF write path looked unusually
slow on macOS (loading 20k keys took about 10 s), so repeat on Linux before
believing that gap.
