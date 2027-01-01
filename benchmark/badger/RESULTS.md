# Results: 2027-01-01

Apple M2 Pro, Linux arm64 container (OrbStack, 10 CPUs, 8 GB), data on the
container filesystem. Badger v4.9.6, SQLite via mattn/go-sqlite3 v1.14.44,
cQlite from this tree. Other containers were running on the machine.

## Speed (median of 5, lower is better)

100k records, 128-byte values.

| Operation | SQLite | Badger | cQlite | Winner |
|---|---:|---:|---:|---|
| Point read | 3.3 µs | 1.9 µs | 4.3 µs | Badger |
| Read missing key | 3.0 µs | 0.78 µs | 3.5 µs | Badger |
| Parallel read | 4.0 µs | 1.9 µs | 2.8 µs | Badger |
| Range scan, 100 keys | 42 µs | 11 µs | 22 ms | Badger |
| Full scan | 36 ms | 8.3 ms | 8.1 ms | Badger / cQlite tie |
| Insert | 17 µs | 3.5 µs | 20 µs | Badger |
| Batch insert, 100 | 271 µs | 80 µs | 625 µs | Badger |
| Update | 9.5 µs (3.4-26) | 4.4 µs | 21 µs | Badger (SQLite noisy) |
| Read-modify-write | 13 µs | 8.8 µs | 32 µs | Badger |
| Parallel update | 3.7 µs | 4.3 µs | 22 µs | SQLite |
| 90% read / 10% write, parallel | 4.4 µs | 4.3 µs | 6.8 µs | SQLite / Badger tie |
| Delete | 13 µs | 3.6 µs | 1.0 s | Badger |
| Reopen + first read | 0.12 ms | 17 ms | 62 ms | SQLite |
| Durable insert | 1.8 ms | 0.71 ms | 0.85 ms | no clear winner |
| Durable parallel insert | 0.69 ms | 0.56 ms | 0.54 ms | tie |
| Durable batch insert, 100 | 2.3 ms | 3.1 ms | 3.6 ms | no clear winner |

Durable runs vary by up to 5x between repeats, and fsync inside a VM may not
reach the drive, so treat those three rows as indicative only.

## Resources

1,000,000 records (144 MB of raw keys and values), one process per engine,
default settings, single run. 200k random reads and 200k random updates.

| Measure | SQLite | Badger | cQlite | Winner |
|---|---:|---:|---:|---|
| Disk after close | 178 MB | 152 MB | 340 MB | Badger |
| Peak RSS | 27 MB | 780 MB | 2,476 MB | SQLite |
| RSS after reopen | 23 MB | 403 MB | 2,183 MB | SQLite |
| Anonymous memory after reopen | 12 MB | 388 MB | 2,171 MB | SQLite |
| CPU, load | 1.84 s | 1.50 s | 7.89 s | Badger |
| CPU, reads | 0.89 s | 0.67 s | 2.07 s | Badger |
| CPU, updates | 3.54 s | 0.90 s | 13.5 s | Badger |
| CPU, full scan | 0.37 s | 0.17 s | 0.64 s | Badger |
| Wall time, load | 2.4 s | 1.1 s | 6.2 s | Badger |
| Wall time, updates | 11.2 s | 0.86 s | 6.5 s | Badger |

## Reading these

- SQLite's small RSS excludes the kernel page cache it relies on.
- Badger and cQlite ran with default memory settings. Both can be capped
  (cQlite: `Options.MemoryLimit`); the capped cost was not measured.
- SQL engines go through `database/sql`; Badger uses its native API.
- Write benchmarks grow the table, by more for faster engines.
- cQlite needed an extra index on the key, which adds to its disk and memory.

## cQlite after the fixes

Same machine and method, cQlite only, without the extra key index it needed
before. SQLite and Badger were not re-run, and the tables above are the
"before" state.

| Operation | Before | After |
|---|---:|---:|
| Point read | 4.3 µs | 4.4 µs |
| Range scan, 100 keys | 22 ms | 56 µs |
| Delete | 1.0 s | 31 µs |
| Update | 21 µs | 21 µs |
| Insert | 20 µs | 20 µs |
| Disk, 1M records | 340 MB | 287 MB |
| Peak RSS, 1M records | 2,476 MB | 2,434 MB |

Fixed: the `BLOB` range panic, lookups on a `TEXT PRIMARY KEY`, slow
`ORDER BY ... LIMIT` range scans and slow deletes.

## cQlite `kv` package vs Badger

Both run in the same session, same machine and method (0.5 s per benchmark,
median of 5; resources are a single run at 1M records). Default settings.

| Operation | Badger | cQlite kv | Winner |
|---|---:|---:|---|
| Point read | 2.0 µs | 0.62 µs | kv |
| Read missing key | 0.79 µs | 0.21 µs | kv |
| Parallel read | 1.9 µs | 0.51 µs | kv |
| Range scan, 100 keys | 12 µs | 13 µs | tie |
| Full scan | 8.8 ms | 7.2 ms | kv |
| Insert | 3.3 µs | 1.9 µs | kv |
| Batch insert, 100 | 79 µs | 111 µs | Badger |
| Update | 4.6 µs | 2.8 µs | kv |
| Read-modify-write | 12 µs | 5.1 µs | kv |
| Parallel update | 4.5 µs | 3.2 µs | kv |
| 90% read / 10% write | 4.1 µs | 2.2 µs | kv |
| Delete | 3.6 µs | 5.1 µs | Badger |
| Reopen + first read | 17 ms | 6.1 ms | kv |
| Durable insert | 0.56 ms | 0.54 ms | tie |
| Durable parallel insert | 0.61 ms | 0.058 ms | kv |
| Durable batch insert, 100 | 2.1 ms | 2.0 ms | tie |

| Resource | Badger | cQlite kv | Winner |
|---|---:|---:|---|
| Disk after close | 152 MB | 156 MB | tie |
| Peak RSS | 803 MB | 375 MB | kv |
| RSS after reopen | 493 MB | 29 MB | kv |
| CPU, load | 1.72 s | 1.12 s | kv |
| CPU, 200k reads | 0.83 s | 0.49 s | kv |
| CPU, 200k updates | 0.97 s | 0.55 s | kv |
| CPU, full scan | 0.19 s | 0.41 s | Badger |
