# cQlite vs Velocity: like-for-like benchmarks

Run on 2026-12-27. Apple M2 Pro, macOS (darwin/arm64), go1.27.5, internal SSD.
cQlite is `7305b65` plus the uncommitted parity work; Velocity is
`~/Sites/velocity` (v1 root and `v2/`).

```
./run.sh <output-dir> 5
go test -run 'SameResults|KnownDifferences' -v .
```

Medians of 5 runs on a machine in normal use (load average 3-7). Differences
under 1.5x are called ties. "Velocity" means the faster of the versions tested.

## Verdict

cQlite is ahead or tied on most operations. It is **still behind** on:

| Operation | cQlite | Velocity | Behind by |
|---|---|---|---|
| Search, common term, right after a write | 1.21 ms | 34 us | 36x |
| Search, two terms, right after a write | 1.48 ms | 55 us | 27x |
| Search, rare term, right after a write | 155 us | 5.2 us | 30x |
| Search, rare term, repeated | 6.3 us | 1.9 us | 3.4x |
| Put 1 KB object, fsync | 146 us | 56 us | 2.6x |
| Put, nosync, on raw `lsm` (the `kv` package wins) | 3.6 us | 1.6 us | 2x |
| Batch of 100, nosync, on raw `lsm` (`kv` ties) | 146 us | 73 us | 2x |

Cause of the search gap: any write discards the whole of cQlite's search cache,
so the next query reloads postings and lengths, then scores and sorts every
match. Closing it needs incremental index maintenance and top-k ranking. That
has not been done.

## Durability classes

- **powerloss**: `F_FULLFSYNC` on every write
- **fsync**: `fsync`/`fdatasync` on every write
- **nosync**: no sync; buffered in process memory on both sides for `kv`

## Key-value (100-byte values, 100k keys)

`kv` is the package behind the Redis server and the platform API.

| Operation | cQlite `kv` | Velocity | Result |
|---|---|---|---|
| Get | 0.48 us | 0.69 us | tie (1.4x) |
| Get, 10 readers | 0.47 us | 0.82 us | cQlite 1.7x |
| Get, absent key | 62 ns | 60 ns | tie |
| Scan 100 by prefix | 7.8 us | 67 us | cQlite 9x |
| Put, powerloss | 2.7 ms | 2.7 ms | tie |
| Put, fsync | 31 us | 28 us | tie |
| Put, nosync | 0.73 us | 1.6 us | cQlite 2x |
| Put, parallel, powerloss | 77 us | 76 us | tie |
| Put, parallel, fsync | 2.1 us | 3.2 us | cQlite 1.5x |
| Batch of 100, powerloss | 2.6 ms | 3.0 ms | tie |
| Batch of 100, fsync | 107 us | 289 us | cQlite 2.7x |
| Batch of 100, nosync | 55 us | 73 us | tie (1.3x) |

## Secrets (fsync)

| Operation | cQlite | Velocity | Result |
|---|---|---|---|
| Set | 38 us | 66 us | cQlite 1.7x |
| Get | 0.41 us | 2.0 us | cQlite 5x |

## Objects

| Operation | cQlite | Velocity | Result |
|---|---|---|---|
| Put 1 KB, fsync | 146 us | 56 us | Velocity 2.6x |
| Put 64 KB, powerloss | 4.2 ms | 3.3 ms | tie (1.3x) |
| Put 1 MB, powerloss | 9.1 ms | 20 ms | cQlite 2x |
| Put 16 MB, powerloss | 90 ms | 85 ms | tie, noisy |
| Get 1 KB | 0.30 us | 3.2 us | cQlite 10x |
| Get 64 KB | 72 us | 66 us | tie |
| Get 1 MB | 609 us | 478 us | tie (1.3x) |
| Get 16 MB | 3.1 ms | 9.2 ms | cQlite 3x |
| List 1,000 | 74 us | 2.1 ms | cQlite 29x |

Gets use the new `GetObjectBytes` call; the streaming `GetObject` is slower.
cQlite's 1 KB object lives in its metadata, committed with `fdatasync`.
Object metadata is still not written with `F_FULLFSYNC` (read from the code;
power loss was not simulated).

## Full-text search (2,000 documents, top 10)

| Operation | cQlite | Velocity | Result |
|---|---|---|---|
| Index one document, fsync | 112 us | 983 us | cQlite 9x |
| Index one document, nosync | 76 us | 73 us | tie |
| Repeated query: common / two terms | 6.3 / 6.2 us | 26 / 41 us | cQlite 4-7x |
| Repeated query: rare term | 6.3 us | 1.9 us | Velocity 3.4x |
| Repeated query: phrase | 6.3 us | 2.9 ms | cQlite 450x |
| After a write: common / two / rare | 1.2 / 1.5 / 0.16 ms | 34 / 55 / 5.2 us | Velocity 27-36x |
| After a write: phrase | 2.9 ms | 8.7 ms | cQlite 3x |

A repeated query is served from cQlite's result cache. Match counts are
identical; ranking algorithms differ.

## SQL (10k users, 20k orders)

| Operation | cQlite | Velocity | Result |
|---|---|---|---|
| Primary-key lookup | 2.5 us | 4.2 us | cQlite 1.7x |
| Indexed lookup | 3.1 us | 438 us | cQlite 140x |
| Range | 75 us | 1.8 ms | cQlite 24x |
| Count with filter | 341 us | 12 ms | cQlite 36x |
| Group by | 2.3 ms | 12 ms | cQlite 5x |
| Join + aggregate | 1.1 ms | 60 ms | cQlite 52x |
| Join for one user | 11 us | 57 ms | cQlite 5000x |
| Order by + limit | 4.3 ms | 31 ms | cQlite 7x |
| Insert, fsync | 46 us | 211 us | cQlite 5x |
| 100-row transaction, fsync | 446 us | 22 ms | cQlite 48x |
| Update by key, fsync | 53 us | 1.3 ms | cQlite 25x |
| Insert, nosync | 24 us | 22 us | tie |

## Vector search, graph, erasure coding, audit

| Operation | cQlite | Velocity | Result |
|---|---|---|---|
| HNSW k=10 (10k x 128d) | 42 us, recall 1.000 | 209 us, recall 0.975 | cQlite 5x |
| Graph depth 1 / 3 / 5 | 34 us / 0.30 ms / 2.6 ms | 270 us / 3.7 ms / 32 ms | cQlite 8-13x |
| Erasure encode / rebuild (8+4, 1 MB) | 0.58 / 0.64 ms | 14 / 23 ms | cQlite 25-36x |
| Audit append, powerloss | 2.5 ms | 5.1 ms | cQlite 2x |
| Verify 1,000 audit events | 1.6 ms | 2.2 ms | tie (1.3x) |

Vector index build time was not measured.

## Problems from the first run

| Problem | Now |
|---|---|
| `MATCH ?` returned every row | fixed |
| Two-column key lookups slowed as the table grew | fixed |
| `ORDER BY rank` grew quadratically | fixed |
| Concurrent durable writers each paid a sync | fixed (group commit) |
| `lsm` could read the wrong block, losing updates | found and fixed |
| Object metadata not `F_FULLFSYNC`ed | open |
| `INSERT` with explicit `rowid` into FTS5 fails | open |
| Aggregate columns are named `expr` | open |

Not compared: network servers, backup, and features only one side has.
