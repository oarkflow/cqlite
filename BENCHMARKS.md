# Benchmarks

Complete results of every benchmark in the repository, regenerated on 2026-12-22.

| | |
|---|---|
| Machine | Apple M2 Pro, 10 cores, Go 1.27.5, darwin/arm64 |
| Databases | `:memory:` unless a benchmark says otherwise (`FileCommit`, SQLite comparison, spill) |
| Comparison engine | SQLite through `github.com/mattn/go-sqlite3` v1.14.44 (CGO), same machine, same run |
| Noise | The machine was not idle; treat differences under about 5% as noise |

Each table is the output of one run with `-benchmem`; time is per operation, memory and allocations are per
operation. Nothing here is hand-edited: the tables were generated from the raw `go test` output.

## Reproduce

```bash
go test -run '^$' -bench 'BenchmarkCore' -benchmem -benchtime=200ms .                 # core engine
go test -run '^$' -bench 'Benchmark(Log|Events|Workflow|Jobs|Sec|Temporal|Branch|View|Sync|Live|Advisor|Cache|AutoIndex|Search|KV|UpdateVersioned|Import|Export|Change)' -benchmem -benchtime=100ms .   # modern layer
go test -run '^$' -bench 'BenchmarkScale|BenchmarkSpill' -benchmem -benchtime=200x .  # size scaling and spill
cd benchmark && go test -run '^$' -bench 'SQLite' -benchmem -benchtime=1s .           # vs SQLite
cd benchmark && BENCH_SCALES=10000,100000 go test -run '^$' -bench BenchmarkScale -benchmem -benchtime=1s -timeout 9m .
go test -run '^$' -bench . -benchmem ./cluster ./shard ./graph ./lsm ./columnar ./sambandha ./server/httpapi ./internal/geo ./internal/btree
```

Files: `bench_core_test.go`, `bench_modern_test.go`, `bench_scale_test.go`, `benchmark/*_test.go`,
`sqlite_native_benchmark_test.go`, and a `bench_test.go` in each sub-package. `make bench`, `make bench-modern`,
`make bench-cluster`, `make bench-shard` run the groups.

## Contents

1. [Against SQLite](#against-sqlite)
2. [Memory](#memory)
3. [Cost against table size](#cost-against-table-size)
4. [Tables larger than memory](#tables-larger-than-memory)
5. [Core engine](#core-engine)
6. [Same questions at 10k and 100k rows: SQLite, cQlite, Sambandha](#scale-comparison)
7. [Sambandha](#sambandha)
8. [Modern layer](#modern-layer)
9. [HTTP, geo, B+tree](#http-geo-btree)
10. [Replication, sharding, graph, LSM, column store](#distributed-and-specialised-stores)
11. [Remaining gaps](#remaining-gaps)

## Against SQLite

One table of 1,000 rows (join aggregate: two tables), `database/sql` prepared statements, `SyncFull` durability unless noted. `cQlite` and `SQLite` are the same workload.

| Workload | cQlite | SQLite | cQlite vs SQLite | cQlite mem/op | SQLite mem/op |
|---|---:|---:|---:|---:|---:|
| insert tx | 997 ns | 870 ns | 1.1× slower | 890 B | 288 B |
| insert autocommit | 28.8 µs | 30.4 µs | 1.1× faster | 1.3 KiB | 255 B |
| insert batch | 110 µs | 100 µs | 1.1× slower | 157.0 KiB | 25.8 KiB |
| point lookup pk | 2.5 µs | 2.4 µs | 1.1× slower | 1.1 KiB | 624 B |
| indexed lookup | 3.0 µs | 4.1 µs | 1.4× faster | 1.4 KiB | 643 B |
| range scan | 13.7 µs | 22.1 µs | 1.6× faster | 3.9 KiB | 1.9 KiB |
| full scan | 54.3 µs | 329 µs | 6.1× faster | 55.6 KiB | 61.1 KiB |
| update by pk | 28.2 µs | 36.9 µs | 1.3× faster | 1.0 KiB | 133 B |
| update by index | 9.7 µs | 33.7 µs | 3.5× faster | 1.5 KiB | 152 B |
| delete by pk | 7.2 µs | 6.4 µs | 1.1× slower | 1.0 KiB | 135 B |
| delete by index | 7.7 µs | 9.8 µs | 1.3× faster | 1.2 KiB | 168 B |
| join aggregate | 30.8 µs | 167 µs | 5.4× faster | 5.0 KiB | 1.2 KiB |
| reopen recovery | 180 µs | 366 µs | 2.0× faster | 60.2 KiB | 2.8 KiB |
| large payload | 94.6 µs | 62.4 µs | 1.5× slower | 183.8 KiB | 303 B |
| concurrent mixed | 4.4 µs | 4.4 µs | ≈ same | 1.1 KiB | 642 B |

Other SQLite comparisons:

| Benchmark | Time/op | Memory/op | Allocs/op | Throughput |
|---|---:|---:|---:|:---|
| SQLiteFTSMatch/custom | 6.8 µs | 4.2 KiB | 70 |  |
| SQLiteThroughputComparison/custom_fast/insert_autocommit | 7.7 µs | 1.3 KiB | 17 |  |
| SQLiteThroughputComparison/mattn_fast/insert_autocommit | 6.7 µs | 256 B | 8 |  |
| SQLiteThroughputComparison/custom_fast/update_by_pk | 7.8 µs | 1.0 KiB | 11 |  |
| SQLiteThroughputComparison/mattn_fast/update_by_pk | 6.1 µs | 133 B | 5 |  |
| SQLiteConcurrentFull/custom | 6.7 µs | 1.7 KiB | 25 |  |
| SQLiteConcurrentFull/mattn | 4.9 µs | 648 B | 19 |  |
| SQLiteSyncNormalComparison/custom/insert_autocommit | 7.4 µs | 1.3 KiB | 17 |  |
| SQLiteSyncNormalComparison/mattn/insert_autocommit | 8.9 µs | 256 B | 8 |  |
| SQLitePreparedFullInsert/custom | 29.7 µs | 1.6 KiB | 19 |  |
| SQLitePreparedFullInsert/mattn | 32.3 µs | 215 B | 5 |  |
| SQLiteTraditionalJoinQuery | 33.6 µs | 2.5 KiB | 167 |  |
| SambandhaPathQueryVsSQLite | 22.2 µs | 39.4 KiB | 326 |  |
| SQLiteTraditionalJoinAggregate | 1.83 ms | 7.6 KiB | 616 |  |
| SambandhaAggregateVsSQLite | 138 µs | 156.6 KiB | 1,662 |  |
| SQLiteTraditionalMultiHopJoin | 61.3 µs | 504 B | 16 |  |
| SambandhaMultiHopVsSQLite | 2.6 µs | 3.5 KiB | 47 |  |
| SQLiteTraditionalInsertRelationship | 195 µs | 775 B | 24 |  |
| SambandhaInsertRelationshipVsSQLite | 5.4 µs | 4.9 KiB | 60 |  |

Reading it:

* **cQlite is ahead** on full scans (6.1×), join + aggregate (5.4×), updates through an index (3.5×), range scans (1.6×), indexed lookups (1.4×), updates by key (1.3×), deletes by index (1.3×) and crash recovery (2.0×).
* **Level, within about 10%**: durable autocommit insert and mixed concurrent work. The cost there is the `fsync`.
* **SQLite is ahead** on bulk insert inside one transaction (1.1×), point reads and deletes by key (1.1×), on 100 KB payloads (1.5×; cQlite copies the value into the row) and on four-connection full-durability concurrency (see the second table).
* **Allocations**: cQlite allocates 3–9× more per operation (for example 1.0 KiB against 133 B for an update by key) because rows are boxed Go values; that is the price of the pure-Go, `any`-typed row model.

## Memory

Resident cost of a 5-column table (INTEGER PK, INTEGER, TEXT, REAL, TEXT) of about 55 raw bytes per row:

| | Bytes per row |
|---|---:|
| SQLite (page cache) | about 70 |
| cQlite, before this work | 614 |
| cQlite now (`TestResidentBytesPerRow`) | 231 |

Row heap is 56 B of header, a position array of 16 B per column, boxed values and string data. Consecutive integer
rowids need no rowid tree. See [Tables larger than memory](#tables-larger-than-memory) for bounded heap.

## Cost against table size

The same statement at 1,000, 20,000 and 200,000 rows (`BenchmarkScale*`, `-benchtime=200x`). Each cell is time · memory per operation. A flat row means the cost does not depend on table size.

| Benchmark | 1k rows | 20k rows | 200k rows |
|---|---:|---:|---:|
| UpdateByPK | 49.4 µs · 958 B | 32.5 µs · 958 B | 32.2 µs · 966 B |
| IncrementByPK | 29.9 µs · 926 B | 28.6 µs · 926 B | 32.9 µs · 926 B |
| InsertAutocommit | 30.4 µs · 1.5 KiB | 29.8 µs · 1.4 KiB | 37.2 µs · 1.5 KiB |
| PointRead | 2.9 µs · 1.0 KiB | 2.7 µs · 1.0 KiB | 2.5 µs · 1.0 KiB |
| FilteredScan | 241 µs · 9.1 KiB | 4.39 ms · 90.4 KiB | 44.95 ms · 2.2 MiB |
| GroupBy | 302 µs · 105.0 KiB | 4.72 ms · 105.0 KiB | 46.60 ms · 105.8 KiB |
| CountFiltered | 32.3 µs · 1.4 KiB | 517 µs · 1.4 KiB | 5.16 ms · 1.4 KiB |
| TopN | 343 µs · 8.3 KiB | 6.38 ms · 8.3 KiB | 63.75 ms · 8.3 KiB |
| SmallTx | 92.0 µs · 215.3 KiB | 83.4 µs · 234.3 KiB | 167 µs · 375.6 KiB |

Bulk load into a table with an index on a 10-value column (`ScaleLoadIndexed`, one load per operation):

| Benchmark | Time/op | Memory/op | Allocs/op | Throughput |
|---|---:|---:|---:|:---|
| rows=1000 | 40.82 ms | 1.9 MiB | 8,798 |  |
| rows=20000 | 61.67 ms | 30.8 MiB | 161,282 |  |
| rows=100000 | 179 ms | 152.9 MiB | 802,772 |  |

* Point reads and writes, `count(*) WHERE`, `GROUP BY` (100 groups), `ORDER BY … LIMIT 10` and a whole
  `BEGIN; UPDATE; INSERT; COMMIT` are flat in memory. Scans and loads grow in time only.
* `FilteredScan` returns the 19% of rows that match, so its memory is the result, not the scan.

## Tables larger than memory

`Options{MemoryLimit: n}` keeps row chunks and index B+tree leaves that nothing can change in place in a spill file,
reading them back on demand. Measured by `TestTableLargerThanMemoryLimit` and `TestIndexedTableLargerThanMemoryLimit`:

```
spill_db_test.go:80: after load: resident rows 16707072 B (limit 16777216), spill file 57117242 B, heap +15 MB
spill_db_test.go:133: after reopen: resident rows 16724250 B, spill file 57665632 B, heap +15 MB
--- PASS: TestTableLargerThanMemoryLimit (5.48s)
spill_db_test.go:197: after reopen heap +20 MB
spill_db_test.go:198: heap unbounded 146 MB, with 12 MB limit 24 MB
--- PASS: TestIndexedTableLargerThanMemoryLimit (5.65s)
sql_stream_test.go:230: resident heap: 231 B/row
--- PASS: TestResidentBytesPerRow (0.21s)
PASS
```

| Test | Rows | Limit | Without limit | With limit |
|---|---:|---:|---:|---:|
| Plain table, load + reopen | 400,000 (about 120 MB of rows) | 16 MB | all in heap | resident rows 16.7 MB, heap +15 MB (+15 MB after reopen), spill file 57 MB |
| Table + 2 secondary indexes | 300,000 | 12 MB | heap 146 MB | heap 24 MB (+20 MB after reopen) |

Spilled-table operations (`BenchmarkSpill`: 200,000 rows, 8 MB limit; resident rows stay at 8.1 MB, spill file 28–44 MB):

| Benchmark | Time/op | Memory/op | Allocs/op | Throughput |
|---|---:|---:|---:|:---|
| point-read | 152 µs | 478.8 KiB | 5,687 |  |
| update | 196 µs | 628.8 KiB | 6,095 |  |
| group-by | 66.81 ms | 81.9 MiB | 996,084 |  |

The whole test suite also passes with `CQLITE_TEST_MEMLIMIT=1`, which forces every chunk and leaf to spill and reload.

## Core engine

| Benchmark | Time/op | Memory/op | Allocs/op | Throughput |
|---|---:|---:|---:|:---|
| InsertAutocommit | 24.5 µs | 1.1 KiB | 12 |  |
| InsertBatch100InTx | 90.2 µs | 67.1 KiB | 348 | 1,108,462 rows/s |
| SelectByPK | 2.4 µs | 1.0 KiB | 11 |  |
| ScanFilter10k | 558 µs | 321.7 KiB | 15 |  |
| GroupBy10k | 2.07 ms | 104.6 KiB | 985 |  |
| GroupByAlias10k | 2.28 ms | 13.2 KiB | 157 |  |
| Join1k | 308 µs | 199.7 KiB | 1,842 |  |
| UpdateByPK | 28.1 µs | 992 B | 12 |  |
| UpdateSubqueryWhere | 2.37 ms | 2.6 MiB | 39,212 |  |
| Upsert | 41.8 µs | 26.8 KiB | 75 |  |
| UpsertWithTrigger | 85.7 µs | 51.4 KiB | 121 |  |
| ScriptThreeStatements | 67.0 µs | 32.0 KiB | 126 |  |
| FunctionCalls | 199 µs | 226.1 KiB | 2,997 |  |
| TinyQuery | 3.3 µs | 1.3 KiB | 22 |  |
| RecursiveCTE1000 | 1.24 ms | 1.5 MiB | 23,818 |  |
| TriggeredInsert | 66.9 µs | 46.2 KiB | 77 |  |
| PrepareAndRun | 2.5 µs | 1.0 KiB | 11 |  |
| FTSMatch | 346 µs | 413.5 KiB | 4,734 |  |
| GeoContains | 4.1 µs | 1.8 KiB | 23 |  |
| GeoDistanceToPolygon | 5.1 µs | 1.9 KiB | 27 |  |
| FileCommit | 30.6 µs | 1.4 KiB | 13 |  |
| JoinPointFilter | 12.9 µs | 7.6 KiB | 114 |  |

SQL on a columnar virtual table against a row table (`cf` = columnar, `rf` = row):

| Benchmark | Time/op | Memory/op | Allocs/op | Throughput |
|---|---:|---:|---:|:---|
| sum/cf | 3.52 ms | 8.4 MiB | 420,382 |  |
| sum/rf | 4.69 ms | 2.1 KiB | 24 |  |
| group-by/cf | 2.66 ms | 6.9 MiB | 120,831 |  |
| group-by/rf | 63.53 ms | 8.8 KiB | 116 |  |
| range/cf | 1.80 ms | 1.1 MiB | 21,002 |  |
| range/rf | 31.98 ms | 6.7 KiB | 74 |  |

Notes: `ScriptThreeStatements` runs in one atomic transaction (set `Options.NonAtomicScripts` to skip). `Join1k` is a hash join
of 1,000 × 1,000 rows. `UpdateSubqueryWhere` runs its uncorrelated subquery once.

<a id="scale-comparison"></a>
## Same questions at 10k and 100k rows

A prescriptions dataset (200 doctors, rows/5 patients, 50 drugs, 10 hospitals) answered by SQLite (normalised tables, indexes, joins), cQlite (same SQL), and Sambandha (relationship paths). Every engine is checked against SQLite for the same answers before it is timed.

**10,000 rows**

| Question | SQLite | cQlite | Sambandha | cQlite vs SQLite |
|---|---:|---:|---:|---:|
| path lookup | 39.0 µs | 40.5 µs | 30.9 µs | ≈ same |
| group doctor | 755 µs | 385 µs | 194 µs | 2.0× faster |
| group drug avg | 735 µs | 278 µs | 154 µs | 2.6× faster |
| group where | 173 µs | 233 µs | 56.0 µs | 1.3× slower |
| sum all | 681 µs | 364 µs | 18.4 µs | 1.9× faster |
| having | 486 µs | 300 µs | 203 µs | 1.6× faster |
| multi hop | 33.9 µs | 94.0 µs | 2.7 µs | 2.8× slower |
| insert one | 8.3 µs | 10.3 µs | 7.9 µs | 1.2× slower |

**100,000 rows**

| Question | SQLite | cQlite | Sambandha | cQlite vs SQLite |
|---|---:|---:|---:|---:|
| path lookup | 376 µs | 202 µs | 297 µs | 1.9× faster |
| group doctor | 20.42 ms | 3.27 ms | 765 µs | 6.2× faster |
| group drug avg | 6.49 ms | 2.54 ms | 961 µs | 2.6× faster |
| group where | 1.57 ms | 2.38 ms | 406 µs | 1.5× slower |
| sum all | 5.93 ms | 3.59 ms | 150 µs | 1.7× faster |
| having | 15.52 ms | 2.88 ms | 944 µs | 5.4× faster |
| multi hop | 339 µs | 851 µs | 8.2 µs | 2.5× slower |
| insert one | 9.7 µs | 12.3 µs | 8.4 µs | 1.3× slower |

Memory per operation at 100,000 rows:

| Question | SQLite | cQlite | Sambandha |
|---|---:|---:|---:|
| path lookup | 92.5 KiB | 159.5 KiB | 449.8 KiB |
| group doctor | 57.3 KiB | 2.0 MiB | 199.6 KiB |
| group drug avg | 17.3 KiB | 22.6 KiB | 72.2 KiB |
| group where | 6.8 KiB | 1.2 MiB | 1.1 MiB |
| sum all | 1.0 KiB | 2.4 KiB | 3.7 KiB |
| having | 39.8 KiB | 2.0 MiB | 2.0 MiB |
| multi hop | 1.0 KiB | 555.7 KiB | 19.4 KiB |
| insert one | 503 B | 2.7 KiB | 7.3 KiB |

## Sambandha

Relationship paths against traditional foreign keys and joins (200 doctors, 2,000 patients, 50 drugs, 10 hospitals, 10,000 prescriptions).

**Against SQLite** (`benchmark/sambandha_compare_test.go`):

| Workload | SQLite JOIN | Sambandha path | Sambandha vs SQLite |
|---|---:|---:|---:|
| Doctor + drug → patients | 34.8 µs | 23.4 µs | 1.5× faster |
| Group by doctor, sum and count | 1.83 ms | 151 µs | 12.1× faster |
| Multi-hop distinct drugs | 58.5 µs | 49.3 µs | 1.2× faster |
| Insert a relationship | 189 µs | 7.3 µs | 25.8× faster |

**Against cQlite SQL** (`./sambandha`):

| Workload | cQlite JOIN | Sambandha path | Sambandha vs cQlite |
|---|---:|---:|---:|
| Sum over everything | 374 µs | 17.3 µs | 21.6× faster |
| Group with a filter | 520 µs | 48.6 µs | 10.7× faster |
| Group by drug | 310 µs | 119 µs | 2.6× faster |
| Group with HAVING | 338 µs | 165 µs | 2.1× faster |
| Doctor + drug → patients | 31.3 µs | 22.2 µs | 1.4× faster |
| Group by doctor | 487 µs | 134 µs | 3.6× faster |
| Multi-hop distinct drugs | 833 µs | 2.5 µs | 331.1× faster |
| Insert a relationship | 175 µs | 7.6 µs | 23.0× faster |

**v2 features** (`benchmark/v2_benchmark_test.go`):

| Benchmark | Time/op | Memory/op | Allocs/op | Throughput |
|---|---:|---:|---:|:---|

## Modern layer

### Change log

| Benchmark | Time/op | Memory/op | Allocs/op | Throughput |
|---|---:|---:|---:|:---|
| LogInsertWithoutLog | 54.5 µs | 30.1 KiB | 68 |  |
| LogInsertWithLog | 143 µs | 89.5 KiB | 201 |  |
| LogUpdateWithLog | 98.9 µs | 85.0 KiB | 234 |  |
| LogReadLog1000 | 1.19 ms | 1.4 MiB | 20,506 | 840,161 entries/s |
| LogConsumeThroughput | 2.98 ms | 3.4 MiB | 42,105 | 671,889 entries/s |

### Events, workflows, jobs

| Benchmark | Time/op | Memory/op | Allocs/op | Throughput |
|---|---:|---:|---:|:---|
| EventsEmit | 97.9 µs | 58.2 KiB | 132 |  |
| EventsOutboxInTx | 134 µs | 235.6 KiB | 247 |  |
| EventsPollAck | 455 µs | 282.3 KiB | 1,173 |  |
| EventsConsume1Worker | 138 ms | 83.2 MiB | 352,683 | 2,176 events/s |
| EventsConsume4Workers | 205 ms | 98.4 MiB | 458,248 | 1,462 events/s |
| WorkflowThreeSteps | 365 µs | 331.2 KiB | 773 | 2,737 workflows/s |
| JobsRunDue | 136 µs | 70.2 KiB | 269 |  |

### Row-level security

| Benchmark | Time/op | Memory/op | Allocs/op | Throughput |
|---|---:|---:|---:|:---|
| SecRawPointQuery | 2.6 µs | 1.0 KiB | 11 |  |
| SecSessionPointQuery | 2.65 ms | 120.0 KiB | 1,501 |  |
| SecRawScan10k | 268 µs | 1.5 KiB | 20 |  |
| SecSessionScan10k | 2.65 ms | 125.9 KiB | 1,534 |  |
| SecRawUpdate | 42.0 µs | 7.1 KiB | 66 |  |
| SecSessionUpdateVerified | 2.10 ms | 2.7 MiB | 8,818 |  |
| SecEnforceGuardOverhead | 5.8 µs | 3.8 KiB | 41 |  |
| SecEnforceOffBaseline | 3.6 µs | 1.4 KiB | 21 |  |

### Temporal tables

| Benchmark | Time/op | Memory/op | Allocs/op | Throughput |
|---|---:|---:|---:|:---|
| TemporalUpdateWithoutHistory | 27.1 µs | 986 B | 12 |  |
| TemporalUpdateWithHistory | 149 µs | 143.2 KiB | 190 |  |
| TemporalQueryAsOfPoint | 903 µs | 305.6 KiB | 2,843 |  |
| TemporalQueryAsOfAggregate | 879 µs | 317.1 KiB | 2,875 |  |
| TemporalHistoryOfRow | 818 µs | 290.0 KiB | 18,990 |  |

### Branches

| Benchmark | Time/op | Memory/op | Allocs/op | Throughput |
|---|---:|---:|---:|:---|
| BranchCreateHardlink1k | 31.80 ms | 515.3 KiB | 2,214 |  |
| BranchCreateHardlink10k | 28.30 ms | 2.3 MiB | 11,316 |  |
| BranchCreateHardlink20k | 26.90 ms | 4.4 MiB | 21,434 |  |
| BranchCreateBackupRestore1k | 26.65 ms | 599.2 KiB | 649 |  |
| BranchCreateBackupRestore10k | 36.62 ms | 746.4 KiB | 1,578 |  |
| BranchCreateBackupRestore20k | 43.20 ms | 439.9 KiB | 2,537 |  |
| BranchDiffAndMerge | 56.72 ms | 27.1 MiB | 635,588 |  |

### Views

| Benchmark | Time/op | Memory/op | Allocs/op | Throughput |
|---|---:|---:|---:|:---|
| ViewFullRecomputeGroupBy | 2.40 ms | 258.1 KiB | 2,785 |  |
| ViewMatViewRefreshOneRowChanged | 2.47 ms | 427.9 KiB | 5,734 |  |
| ViewAggregateIncrementalApply | 321 µs | 303.5 KiB | 2,779 |  |

### Sync and replication

| Benchmark | Time/op | Memory/op | Allocs/op | Throughput |
|---|---:|---:|---:|:---|
| SyncReplicate1000Changes | 34.62 ms | 12.9 MiB | 182,702 | 28,885 changes/s |
| SyncBidirectional500Each | 39.22 ms | 16.2 MiB | 224,501 | 25,498 changes/s |
| SyncCounterMerge500 | 23.59 ms | 10.6 MiB | 162,194 |  |

### Live queries

| Benchmark | Time/op | Memory/op | Allocs/op | Throughput |
|---|---:|---:|---:|:---|
| LiveSnapshot10k | 3.87 ms | 6.1 MiB | 50,183 |  |
| LiveUpdateLatencyIncremental20k | 103 µs | 5.2 KiB | 51 |  |
| LiveUpdateLatencyRerun2k | 1.62 ms | 1.7 MiB | 12,196 |  |

### Advisor, auto-indexing, cache

| Benchmark | Time/op | Memory/op | Allocs/op | Throughput |
|---|---:|---:|---:|:---|
| AdvisorStatsOff | 2.6 µs | 1.0 KiB | 11 |  |
| AdvisorStatsOn | 2.5 µs | 1.0 KiB | 11 |  |
| AdvisorRecommend500Shapes | 379 µs | 538.0 KiB | 4,030 |  |
| CacheUncachedAggregate10k | 1.70 ms | 97.0 KiB | 879 |  |
| CacheHitAggregate10k | 3.0 µs | 5.9 KiB | 104 |  |
| CacheWriteInvalidationOverhead | 34.9 µs | 2.4 KiB | 23 |  |
| AutoIndexPass | 102 µs | 44.9 KiB | 491 |  |

### Search functions (5,000 rows)

| Benchmark | Time/op | Memory/op | Allocs/op | Throughput |
|---|---:|---:|---:|:---|
| SearchTextScan5k | 3.76 ms | 2.3 MiB | 30,068 | 1,328,797 rows/s |
| SearchSimilarity32dScan5k | 20.31 ms | 7.7 MiB | 49,481 | 246,131 rows/s |
| SearchHybridTop10of5k | 23.30 ms | 7.7 MiB | 84,526 | 214,610 rows/s |
| SearchFuzzyScan5k | 19.46 ms | 9.6 MiB | 115,072 | 256,966 rows/s |
| SearchTimeBucketGroup5k | 1.53 ms | 483.5 KiB | 21,027 | 3,269,984 rows/s |

### Utilities

| Benchmark | Time/op | Memory/op | Allocs/op | Throughput |
|---|---:|---:|---:|:---|
| KVPutGet | 180 µs | 51.2 KiB | 619 |  |
| UpdateVersioned | 50.9 µs | 25.3 KiB | 99 |  |
| ImportCSV10k | 24.96 ms | 25.7 MiB | 202,948 | 400,668 rows/s |
| ExportCSV10k | 1.57 ms | 2.2 MiB | 38,923 | 6,381,309 rows/s |

### Changes to the engine

| Benchmark | Time/op | Memory/op | Allocs/op | Throughput |
|---|---:|---:|---:|:---|
| ChangeAmbiguityCheckJoin | 56.5 µs | 46.0 KiB | 468 |  |
| ChangeLazyRecursiveLimit | 437 µs | 643.9 KiB | 8,991 |  |
| ChangeScriptWithParams | 48.1 µs | 154.8 KiB | 83 |  |
| ChangePKUpdateMovesRow | 1.57 ms | 1.3 MiB | 1,035 |  |

## HTTP, geo, B+tree

### HTTP

Over a loopback `httptest` server, including JSON encoding and one TCP round trip per call.

| Benchmark | Time/op | Memory/op | Allocs/op | Throughput |
|---|---:|---:|---:|:---|
| QueryPoint | 57.7 µs | 11.1 KiB | 144 |  |
| QueryPointViaSession | 156 µs | 107.0 KiB | 806 |  |
| EventsEmit | 146 µs | 74.7 KiB | 262 |  |
| EventsPollAck | 1.20 ms | 934.8 KiB | 5,284 |  |
| SyncPush100Entries | 5.39 ms | 1.7 MiB | 21,765 | 18,546 entries/s |
| AsOf | 299 µs | 140.0 KiB | 1,454 |  |

### Geo

| Benchmark | Time/op | Memory/op | Allocs/op | Throughput |
|---|---:|---:|---:|:---|
| GeoParsePolygon | 1.3 µs | 720 B | 9 |  |
| GeoContainsPolygon | 26 ns | 0 B | 0 |  |
| GeoDistanceOutsidePolygon | 1.3 µs | 0 B | 0 |  |
| GeoDistanceLargeRing | 189 µs | 0 B | 0 |  |
| GeoDistanceNearPole | 11.5 µs | 0 B | 0 |  |
| GeoAntimeridianParse | 1.6 µs | 1.6 KiB | 24 |  |
| GeoAntimeridianContains | 9.9 ns | 0 B | 0 |  |
| ContainsBigRing/slab | 28 ns | 0 B | 0 |  |
| ContainsBigRing/naive | 66.5 µs | 0 B | 0 |  |

### B+tree

| Benchmark | Time/op | Memory/op | Allocs/op | Throughput |
|---|---:|---:|---:|:---|
| Delete100k | 22.17 ms | 0 B | 0 |  |

## Distributed and specialised stores

### Replicated database (`cluster`)

Three nodes in one process over an in-memory network; the Raft log is in memory unless the name says Durable.

| Benchmark | Time/op | Memory/op | Allocs/op | Throughput |
|---|---:|---:|---:|:---|
| ExecSingleNode | 126 µs | 207.6 KiB | 289 | 7,944 writes/s |
| Exec3NodesMemoryLog | 269 µs | 633.2 KiB | 859 | 3,723 writes/s |
| Exec3NodesDurableLog | 548 µs | 1.2 MiB | 1,291 | 1,824 writes/s |
| Exec5NodesMemoryLog | 368 µs | 1.0 MiB | 1,421 | 2,720 writes/s |
| LinearizableRead | 140 µs | 1.9 KiB | 22 |  |
| StaleRead | 2.7 µs | 1.2 KiB | 11 |  |

### Sharding (`shard`)

Four in-process shards against one database holding the same rows (4,000 customers, 20,000 orders).

| Benchmark | Time/op | Memory/op | Allocs/op | Throughput |
|---|---:|---:|---:|:---|
| PointRead/router | 5.6 µs | 12.2 KiB | 49 |  |
| PointRead/single | 2.5 µs | 1.0 KiB | 10 |  |
| PointJoin/router | 348 µs | 68.7 KiB | 281 |  |
| PointJoin/single | 1.30 ms | 174.0 KiB | 209 |  |
| ScatterOrderLimit/router | 1.30 ms | 69.5 KiB | 706 |  |
| ScatterOrderLimit/single | 4.68 ms | 11.5 KiB | 134 |  |
| AggregateGroupBy/router | 1.91 ms | 61.0 KiB | 741 |  |
| AggregateGroupBy/single | 6.01 ms | 9.5 KiB | 125 |  |
| ColocatedJoinAggregate/router | 6.07 ms | 19.1 MiB | 287,632 |  |
| ColocatedJoinAggregate/single | 17.72 ms | 19.3 MiB | 287,030 |  |
| GatherFallback/router | 310 ms | 515.1 MiB | 375,325 |  |
| GatherFallback/single | 213 ms | 456.7 MiB | 98,557 |  |
| AggregateScaling/shards=1 | 39.30 ms | 21.4 KiB | 156 |  |
| AggregateScaling/shards=2 | 20.08 ms | 31.6 KiB | 348 |  |
| AggregateScaling/shards=4 | 10.33 ms | 47.8 KiB | 586 |  |
| AggregateScaling/shards=8 | 8.16 ms | 80.0 KiB | 1,060 |  |
| PointWrite/router | 571 µs | 753.3 KiB | 9,043 |  |
| PointWrite/single | 1.92 ms | 2.2 MiB | 34,538 |  |
| TwoShardTransaction/two-phase | 2.01 ms | 4.1 MiB | 37,191 |  |
| TwoShardTransaction/one-shard | 1.05 ms | 1.3 MiB | 17,551 |  |
| BulkInsert/shards=1 | 633 µs | 502.2 KiB | 2,019 | 157,978 rows/s |
| BulkInsert/shards=4 | 1.82 ms | 3.9 MiB | 9,339 | 54,831 rows/s |

### Graph (`graph`)

5,000 nodes, 25,000 edges.

| Benchmark | Time/op | Memory/op | Allocs/op | Throughput |
|---|---:|---:|---:|:---|
| neighbours-by-id | 23.3 µs | 16.1 KiB | 244 |  |
| two-hop-by-id | 50.6 µs | 36.7 KiB | 450 |  |
| reach-1..3 | 1.60 ms | 1.4 MiB | 15,141 |  |
| filter-count | 2.16 ms | 133.4 KiB | 36 |  |
| shortest-path | 12.61 ms | 4.6 MiB | 49,074 |  |

### LSM store (`lsm`)

| Benchmark | Time/op | Memory/op | Allocs/op | Throughput |
|---|---:|---:|---:|:---|
| PutSequential | 2.8 µs | 718 B | 10 |  |
| PutRandom | 3.3 µs | 719 B | 10 |  |
| PutBatch1000 | 830 µs | 1.0 MiB | 8,973 | 1,963,007 puts/s |
| GetHit | 6.3 µs | 18.1 KiB | 141 |  |
| GetMiss | 277 ns | 328 B | 7 |  |
| Scan1000 | 154 µs | 382.6 KiB | 5,295 |  |

### Column store (`columnar`)

500,000 rows in the column store and in a cQlite row table.

| Benchmark | Time/op | Memory/op | Allocs/op | Throughput |
|---|---:|---:|---:|:---|
| sum/columnar | 4.72 ms | 18.8 MiB | 958,947 |  |
| sum/rowstore | 10.23 ms | 2.3 KiB | 24 |  |
| filter-sum/columnar | 1.69 ms | 16.4 MiB | 53,975 |  |
| filter-sum/rowstore | 33.54 ms | 2.2 KiB | 31 |  |
| group-by-text/columnar | 2.13 ms | 7.4 MiB | 460,300 |  |
| group-by-text/rowstore | 154 ms | 15.6 KiB | 134 |  |
| group-by-two/columnar | 21.80 ms | 55.5 MiB | 2,812,399 |  |
| group-by-two/rowstore | 177 ms | 90.1 KiB | 795 |  |
| range-prune/columnar | 180 µs | 375.0 KiB | 2,020 |  |
| range-prune/rowstore | 119 ms | 11.2 KiB | 82 |  |
| Append | 1.69 ms | 3.0 MiB | 47,368 | 5,912,513 rows/s |

## Remaining gaps

What is known to be slower, larger or unbounded, with the measurement that shows it. Everything above this section is
current; this section is what is left.

### Done since the last version of this file

| Problem | Before | Now |
|---|---|---|
| Autocommit `UPDATE t SET c = ? WHERE k = ?` at 200k rows | 11.3 MB, 2.5 ms | 958 B, 34 µs (flat at any size) |
| `GROUP BY` / `ORDER BY … LIMIT` memory at 200k rows | 84 MB / 97 MB | 105 KiB / 8.2 KiB |
| `BEGIN; UPDATE; INSERT; COMMIT` at 200k rows | 52 MB, 20 ms (indexed: 38 MB, 42 ms) | 375 KiB, 0.2 ms |
| Resident bytes per row | 614 | 231 |
| Table or index larger than memory | impossible | `Options.MemoryLimit` (rows and index leaves spill) |
| Open of a table with several checkpoint segments | merged every record in memory | streamed through the spill store |
| Checkpoint of index pages | one record slice per index (whole table) | streamed |
| `UPDATE t SET id = ?` onto an existing key | succeeded silently | `unique constraint failed` |
| Path lookup at 100k rows (join through composite indexes) | 19.2 ms | 0.20 ms (SQLite 0.38 ms) |
| Multi-hop at 100k rows | 31.6 ms | 0.85 ms (SQLite 0.34 ms) |
| `group where` at 100k rows (3-table join, filtered) | 35.8 ms, 28.5 MiB, 442k allocs | 2.4 ms, 1.2 MiB, 722 allocs (SQLite 1.6 ms) |
| Event consumer, 300 events (`EventsConsume1Worker`) | 500 events/s, 647 MiB, 4.1M allocs | 2,180 events/s, 83 MiB, 353k allocs |
| Autocommit statement losing an optimistic conflict | `ErrConflict` to the caller (lost `CREATE TABLE`, failed `INSERT`) | re-run on fresh state; starved statements take the write gate |
| Row-store diff when stores share no lineage, or with staged rows | copied the table into slices, map of row copies | reads rows in place, map of 8-byte positions |
| `insert one` at 100k rows | 41 allocs, 2.7 KB | 28 allocs, 1.8 KB (index keys built without intermediate strings) |
| Graph `neighbours-by-id` | 42 µs, 429 allocs | 23 µs, 244 allocs (join pipeline now takes `ON` filters and computed columns) |
| Graph `two-hop-by-id` | 183 µs, 129 KB, 1,841 allocs | 51 µs, 38 KB, 450 allocs (also `<>` between tables and `count(DISTINCT)`) |
| Graph `reach-1..3` | 20,636 allocs | 15,141 allocs (single-column hash-join keys are no longer strings) |
| `SambandhaInsertRelationship` | 6.3 µs, 79 allocs | 5.1 µs, 63 allocs (fact-log record encoded without reflection, same bytes) |

Found and fixed while regenerating this file (measured against the previous commit on the same machine): updates on tables with
triggers rebuilt the table's runtime structures on every statement (`TemporalUpdateWithHistory` 1.47 ms → 156 µs,
the previous commit was 282 µs), and a chunk copy cloned every row's value map (fixed by cloning on first write per row).

### Still open

1. **Joins outside the tuple pipeline.** Inner joins on column equalities with a per-table WHERE and either aggregates over
   columns or a plain column list now run as a tuple pipeline (`sql_joinpipe.go`): the table with the fewest candidate rows
   drives, the others are reached by index probe or a hash built once, columns are read from positional row values, and
   the result folds into the streaming aggregate, so nothing is allocated per joined row. At 100k rows `group where` is
   2.4 ms (SQLite 1.6 ms), `multi hop` 0.85 ms (0.34 ms), `path lookup` 0.20 ms (0.38 ms). Joins the pipeline declines
   (outer joins, USING/NATURAL, expression arguments to aggregates, subqueries, views, recursive CTEs, non-binary
   collations, ORDER BY on a non-aggregate list) still build one `map[string]any` per row and run in the order written.
2. **Insert cost and allocation volume.** `insert one` is 1.3× slower than SQLite at 100k rows (10.3–12.3 µs against
   8.3–9.7 µs) and allocates 28 times against 12; bulk insert in a transaction is 1.1× slower, 100 KB payloads 1.7×, and every
   operation allocates 3–9× more than SQLite. What is left is the `[]any` row model and, per autocommit, a stat of the
   checkpoint marker plus the WAL write. Typed column storage is the structural fix; it also takes resident memory from 231
   B/row toward SQLite's 70. It rewrites every reader and writer of a row, so it is not part of this change.
3. **Event consumers: about 2,180 events/s with one worker, 1,460 with four** (`EventsConsume1Worker`, `EventsConsume4Workers`; 83 MiB
   and 353k allocations per 300-event run). Each claim is still several statements and a WAL record, so durable
   at-least-once delivery costs roughly 0.45 ms an event; four workers contend on the same rows and are slower than one.
4. **Memory limit, what it does not bound** (so a billion rows is still not a flag):
   * the staged inserts and recorded statements of one open transaction stay in memory until it commits, and its commit
     record is encoded in one buffer (a transaction is bounded by memory, a table is not);
   * internal B+tree nodes and one small object per leaf stay resident (about 5 B per indexed row);
   * a cold point read decodes a whole 256-row chunk or 64-entry leaf (`BenchmarkSpill/point-read` 151 µs);
   * the only whole-table copy left is `rowStore.MarshalJSON`; the diff, R-tree and columnar virtual table iterate in place.
5. **Concurrency.** The two races found earlier (a lost `CREATE TABLE` and a spurious `transaction conflict` on autocommit while
   another goroutine writes) are fixed: an autocommit statement owns its transaction, so a lost optimistic conflict re-runs it
   on fresh state, and after three losses it holds the write gate from begin to commit so a stream of short writers cannot
   starve it (`TestAutocommitRetriesConflicts`). Explicit transactions still return `ErrConflict`, because the caller has
   read the snapshot.
6. **Costs that come from the API shape or the design.** A live map snapshot is 2 allocations per row and Sambandha
   aggregates and path queries allocate per result row, because both return `map[string]any` (the typed live snapshot
   is 85 allocations for 10k rows). `TinyQuery` is 11 allocations: result values plus the per-statement check for
   another process's checkpoint. Graph `reach` is still the recursive CTE, which builds row maps at every step.

## Allocation pass — 2026-12-22 (shared VM, Go 1.25.5)

Before/after on the same machine with `-benchmem`; allocations and bytes
are exact, ns/op directional (shared, throttled VM). Historical M2 Pro
tables above are unchanged. Root causes were per-row `any` boxing,
`map[string]any` row materialisation, string group keys, JSON
encode/decode per row, whole-table shadow-CTE materialisation (RLS),
per-row tokenisation (search/FTS), and case-folding copies of whole
statements. Scan/group/aggregate paths now allocate O(groups+output),
not O(rows), where semantics allow; every fast path has equivalence
tests against the general path.

| Benchmark | Before allocs/B | After allocs/B |
|---|---:|---:|
| columnar sum (500k rows) | 958,945 / 19.7 MB | 83 / 11 KB |
| columnar group-by-two | 2,812,401 / 58.2 MB | 439 / 722 KB |
| columnar Append (10k) | 47,368 / 3.1 MB | 53 / 387 KB |
| SQL columnar sum/cf | 420,382 / 8.4 MiB | 137 / 245 KB |
| graph reach-1..3 | 571,831 / 10.9 MB | 23,672 / 1.5 MB |
| graph filter-count | 1,727,908 / 85.9 MB | 690,368 / 39.7 MB |
| BranchDiffAndMerge | 456,732 / 29.9 MB | 97,004 / 10.1 MB |
| UpdateSubqueryWhere | 39,361 / 2.75 MB | 2,122 / 357 KB |
| RecursiveCTE1000 | 23,824 / 1.54 MB | 4,817 / 218 KB |
| FunctionCalls | 2,997 / 231 KB | 986 / 70 KB |
| FTSMatch | 4,734 / 423 KB | 1,474 / 352 KB |
| ImportCSV10k | 208,905 / 26.9 MB | 60,168 / 6.3 MB |
| ExportCSV10k | 38,927 / 2.28 MB | 31 / 732 KB |
| SearchFuzzyScan5k | 115,076 / 10.1 MB | 10,070 |
| SearchTextScan5k | 30,070 / 2.4 MB | 20,062 (engine scalar-call floor ~4/row) |
| SecSessionPointQuery | 1,506 / 123 KB | 126 |
| SecSessionUpdateVerified | 8,834 | 512 |
| TemporalHistoryOfRow | 19,006 | 96 |
| LiveSnapshot10k | 50,189 / 6.4 MB | 29,986 (snapshot map API floor) |
| LogReadLog1000 | 19,511 / 1.78 MB | 3,509 |
| EventsConsume1Worker | 352,683 (M2) | 91,694 |
| SyncReplicate1000Changes | 182,702 (M2) | 139,095 |
| CacheHitAggregate10k | 104 | 4 |
| Sambandha aggregate | 1,673 / 167 KB | 869 / 170 KB |
| Sambandha group-having | 2,876 / 369 KB | 673 / 256 KB |
| shard GatherFallback | 375,282 / 540 MB | 345,555 / 43.6 MB |
| lsm GetHit | 258 / 34.4 KB | 5 / 5.2 KB |
| lsm Scan1000 | 6,294 / 529 KB | 1,060 / 392 KB |
| SelectByPK / PrepareAndRun | 11 / 1,008 B | 8 / 912 B |
| TinyQuery | 22 / 1,271 B | 11 / 1,111 B |
| InsertAutocommit | 12 | 10 |

Still heavy, honestly: graph filter-count (~27 allocs/edge row, core
SQL/JSON bound), shard gather allocs (core insert per gathered row;
bytes down 92%), sync/events (core statement cost per entry/message),
search floor (~4 allocs/row scalar-call plumbing), branch diff
(record decode), import CSV (field strings), live snapshot (map API).
Insert batch/upsert/triggered insert are commit/WAL-bound and barely
moved. Rerun on target hardware before quoting ns/op.

## Heavy-items pass — 2026-12-22 (shared VM, Go 1.25.5)

Before/after `-benchmem` on the same machine; allocs/B exact, ns/op
directional. Baselines are v2.6.0 numbers (worker-measured where noted).

| Benchmark | Before allocs/B | After allocs/B |
|---|---:|---:|
| graph filter-count (25k edges) | 690,213 / 39.6 MB | 27 / 1.13 MB |
| shard GatherFallback | 326,793 / 43.4 MB | 112,120 / 21.2 MB |
| SyncReplicate1000Changes | 134,597 / 11.5 MB | 51,968 / 5.3 MB |
| EventsConsume1Worker | 89,929 / 39.0 MB | 37,791 / 3.3 MB |
| SearchTextScan5k (SQL) | 20,058 / 1.76 MB | 5,059 / 1.50 MB |
| SearchSimilarity32dScan5k (SQL) | 20,062 / 1.77 MB | 5,062 / 1.51 MB |
| SearchFuzzyScan5k (SQL) | 10,066 / 1.60 MB | 67 / 1.33 MB |
| Search typed batch (new API) | — | 0 allocs/row |
| BranchDiffAndMerge | 96,819 / 10.1 MB | 42,115 / 7.5 MB |
| ImportCSV10k | 60,168 / 6.3 MB | ~50,151 / 6.1 MB (10x) |
| LiveSnapshot10k (map API) | 29,987 / 4.75 MB | 20,086 / 4.81 MB |
| Live typed snapshot (opt-in) | — | 84 / 1.94 MB |
| CoreUpsert | 65 / 26,676 B | 45 / ~5.7 KB |
| CoreUpsertWithTrigger | 102 / 44,239 B | 82 / 40,053 B |
| CoreInsertBatch100InTx | 347 / 61,484 B | ~307 / ~35.9 KB |
| WAL bytes, 5k batch + 200 upserts | 215,282 | 165,310 |
| Checkpoint bytes written (1st) | ~448,908 | ~229,485 |

Still heavy, honestly: shard gather floor is pull materialization +
text clones + per-row Exec (core needs bulk positioned insert /
no-clone bind / ephemeral scratch); sync/events floor is core
statement clone per autocommit write + trigger firing ~60 allocs/row
where not batched; search SQL floor 1 alloc/row result boxing plus
per-row vals map in scan caller; branch one base decode per
Diff/Merge cycle + merge Execs; CSV ~5 allocs/row core insert floor;
live map snapshot 2 allocs/row by API shape; graph count bytes are
core flat []any scan materialization. `WHERE pk IN (...)` with
mostly-absent values and concurrent RETURNING capture were found
unsafe/slow in core; RETURNING is fixed (serialized), IN-absent is
avoided by sync and remains a core planner item.

## Remaining-floors pass — 2026-12-22 (shared VM, Go 1.25.5)

Before/after `-benchmem`; allocs/B exact, ns/op directional.
Baselines are v2.7.0 numbers (worker-measured where noted).

| Benchmark | Before allocs/B | After allocs/B |
|---|---:|---:|
| PK IN params, 128 absent ids | 1,280,051 / 10.25 MB | **178 / 9.1 KB** |
| PK IN literals, 128 absent | 189 / 23.3 KB (~178ms) | 190 / 25.7 KB (**0.12ms**) |
| IN-subquery scan 24k rows | 27,812 | **110** |
| SearchTextScan5k (SQL) | 5,059 / 1.50 MB | **42 / 210 KB** |
| SearchSimilarity32dScan5k | 5,059 / 1.51 MB | **43 / 212 KB** |
| SearchHybridTop10of5k | 15,079 | **76** |
| graph filter-count | 27 / 1.13 MB | 54 / **145 KB** |
| shard GatherFallback | 112,102 / 21.0 MB | **28,762 / 10.1 MB** |
| SyncReplicate1000Changes | 51,985 / 5.69 MB | **10,748 / 1.81 MB** |
| EventsConsume1Worker | 37,815 / 3.36 MB | **7,559 / 1.58 MB** |
| BranchDiffAndMerge | 42,255 / 7.51 MB | **7,683 / 6.31 MB** |
| ImportCSV10k (probe) | 47,455 | **359** |
| LiveSnapshot10k map / typed | 20,085 / 89 | 20,085 (API floor) / **89** |
| TemporalHistoryOfRow | 86 / 140 KB | 86 / **10.4 KB** |
| ClusterExecSingleNode | 185 / 156 KB | 183 / **23.7 KB** |
| CoreInsertAutocommit | 11 / 1,049 B | **7 / 759 B** |
| sambandha MultiHop | 542 | **95** |
| lsm Scan1000 | 1,052 | **53** |
| columnar group-by-two | 439 / 722 KB | **172 / 35 KB** |
| AdvisorRecommend500Shapes | 2,038 | **61** |
| ViewAggregateIncrementalApply | 2,533 | **561** |

Solutions: PK IN direct index probes + literal memo; IN-subquery
probes/cached candidate set; typed float search evaluation with
shared arena; typed column scan API for graph; bulk positioned
insert (`BulkInsert`/`BulkInsertOwned`) + ephemeral `ScratchDB`
for shard gather/CSV; direct positioned sync/events apply with
strict gates and SQL fallback; encoded branch base snapshot with
encoded-compare diff; geometric WAL/log chunk growth (a fixed
128 KiB chunk was the cluster-write byte floor); arena/SoA/pooling
in sambandha/lsm/columnar.

Irreducible floors, honestly: live map snapshot 2 allocs/row and
sambandha aggregate ~4 allocs/group are result-API shape
(`map[string]any`); sambandha insert/path parse per statement +
hash-chained fact-log durability; search bytes are the result
itself; shard gather remaining allocs are the final query;
sync/events remainder is log-image decode/encode + index
maintenance; matview refresh bound by core GROUP BY scan + tx
clone; tiny query 11 allocs (literal/scalar + marker stat).
Rerun ns/op on target hardware.
