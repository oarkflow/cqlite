# Benchmarks

Measured on an Apple M2 Pro (10 cores), Go 1.27, `:memory:` databases unless a
benchmark says otherwise (one commits to disk). Each number is the mean of at
least two runs of `-benchtime=100ms..300ms`; A/B comparisons interleave the two
builds (3 rounds × 2 runs) and use `benchstat`. The machine was not idle, so
differences under about 5% are noise.

Reproduce:

```bash
make bench-modern                    # every modern-layer benchmark, HTTP and geo
make bench-compare BASE=HEAD         # core + geo A/B against a git ref
go test -run '^$' -bench . -benchmem ./server/httpapi ./internal/geo
```

Files: `bench_core_test.go` (runs on old and new code), `bench_modern_test.go`,
`server/httpapi/bench_test.go`, `internal/geo/bench_test.go`,
`scripts/bench-compare.sh`.

## What the changes cost

Baseline is commit `91ad9ad` (the tree before the work in `CHANGELOG.md`
"Unreleased" below the geo section). The core benchmarks are copied into it
unchanged.

| Benchmark | Before | After | Change |
|---|---:|---:|---:|
| CoreInsertAutocommit | 29.1 µs | 28.6 µs | ≈ same |
| CoreInsertBatch100InTx | 105.1 µs | 101.5 µs | ≈ same |
| CoreSelectByPK | 2.5 µs | 2.6 µs | ≈ same |
| CoreScanFilter10k | 940.5 µs | 947.4 µs | ≈ same |
| CoreGroupBy10k | 9.20 ms | 9.29 ms | ≈ same |
| CoreGroupByAlias10k | 9.57 ms | 9.52 ms | ≈ same |
| CoreJoin1k | 1.53 s | 1.52 s | ≈ same |
| CoreUpdateByPK | 9.55 ms | 9.54 ms | ≈ same |
| CoreUpdateSubqueryWhere | 7.28 s | 7.20 s | ≈ same |
| CoreUpsert | 59.9 µs | 61.8 µs | ≈ same |
| CoreUpsertWithTrigger | 76.7 µs | 80.2 µs | ≈ same |
| CoreScriptThreeStatements | 147.5 µs | 852.3 µs | +478% |
| CoreFunctionCalls | 271.1 µs | 273.9 µs | ≈ same |
| CoreTinyQuery | 3.0 µs | 3.1 µs | +5% |
| CoreRecursiveCTE1000 | 1.03 ms | 1.07 ms | ≈ same |
| CoreTriggeredInsert | 630.2 µs | 642.9 µs | ≈ same |
| CorePrepareAndRun | 2.5 µs | 2.5 µs | ≈ same |
| CoreFTSMatch | 5.7 µs | 5.7 µs | ≈ same |
| CoreGeoContains | 3.9 µs | 3.9 µs | ≈ same |
| CoreGeoDistanceToPolygon | 4.2 µs | 4.9 µs | +16% |
| CoreFileCommit | 30.7 µs | 30.3 µs | ≈ same |

* **No regression** in inserts, selects, scans, aggregates, joins, updates,
  upserts, triggers, FTS, prepared statements or commits. The static checks
  added to every statement (function names, ambiguous columns, policy guard,
  statistics hook) cost about 150–200 ns on a 3 µs statement (`CoreTinyQuery`).
* **Scripts are about 5× slower** (`CoreScriptThreeStatements`): a script of two
  or more data statements now runs in a transaction so that it is atomic.
  Transactions begin by snapshotting the table state, which grows with the
  number of rows not yet checkpointed. Set `Options.NonAtomicScripts` to get the
  previous speed and semantics. Scripts with a single write are not wrapped.
* **Upserts that fire triggers** are about 5% slower because `ON CONFLICT DO
  UPDATE` now fires the UPDATE trigger (it used to skip it: a bug fix).
* **Distance to a polygon is exact now and costs more**:

| Benchmark | Before | After | Change |
|---|---:|---:|---:|
| GeoParsePolygon | 1.3 µs | 1.3 µs | ≈ same |
| GeoContainsPolygon | 26 ns | 26 ns | ≈ same |
| GeoDistanceOutsidePolygon | 128 ns | 1.3 µs | +903% |
| GeoDistanceLargeRing | 13.4 µs | 190.8 µs | +1320% |
| GeoDistanceNearPole | 142 ns | 11.7 µs | +8130% |
| GeoAntimeridianParse | 1.0 µs | 1.7 µs | +67% |
| GeoAntimeridianContains | 2 ns | 11 ns | +475% |
| ContainsBigRing/slab | 28 ns | 29 ns | ≈ same |
| ContainsBigRing/naive | 68.1 µs | 69.3 µs | ≈ same |

  Containment and parsing are unchanged. Exact distances cost about 10× for a
  small polygon (1.3 µs), 14× for a 5,000-vertex ring (0.19 ms) and 80× within
  10° of a pole (11.7 µs), where the cheap planar frame cannot be trusted and
  every edge is refined on the sphere. Antimeridian polygons parse 67% slower
  (they are cut in two) and add 9 ns to a containment test.

## The modern layer

Every group has a baseline row (the same work without the feature).

### Change log

| Benchmark | Time/op | Memory/op | Allocs/op | Throughput |
|---|---:|---:|---:|---|
| LogInsertWithoutLog | 73.6 µs | 7.8 KiB | 62 |  |
| LogInsertWithLog | 135.6 µs | 44.6 KiB | 182 |  |
| LogUpdateWithLog | 4.69 ms | 5.4 MiB | 88,706 |  |
| LogReadLog1000 | 1.27 ms | 1.5 MiB | 20,520 | 782,359 entries/s |
| LogConsumeThroughput | 3.34 ms | 3.5 MiB | 42,552 | 605,470 entries/s |

### Events, workflows, jobs

| Benchmark | Time/op | Memory/op | Allocs/op | Throughput |
|---|---:|---:|---:|---|
| EventsEmit | 86.0 µs | 22.5 KiB | 108 |  |
| EventsOutboxInTx | 362.4 µs | 323.8 KiB | 2,366 |  |
| EventsPollAck | 629.6 µs | 568.9 KiB | 5,534 |  |
| EventsConsume1Worker | 195.49 ms | 172.0 MiB | 1,725,246 | 1,534 events/s |
| EventsConsume4Workers | 279.43 ms | 194.5 MiB | 2,227,096 | 1,082 events/s |
| WorkflowThreeSteps | 1.01 ms | 983.3 KiB | 8,759 | 996 workflows/s |
| JobsRunDue | 123.5 µs | 33.9 KiB | 228 |  |

### Row-level security

| Benchmark | Time/op | Memory/op | Allocs/op | Throughput |
|---|---:|---:|---:|---|
| SecRawPointQuery | 2.5 µs | 871 B | 11 |  |
| SecSessionPointQuery | 7.53 ms | 13.2 MiB | 169,916 |  |
| SecRawScan10k | 9.36 ms | 13.1 MiB | 168,527 |  |
| SecSessionScan10k | 12.74 ms | 13.2 MiB | 169,940 |  |
| SecRawUpdate | 3.65 ms | 2.0 MiB | 34,589 |  |
| SecSessionUpdateVerified | 7.05 ms | 7.5 MiB | 75,853 |  |
| SecEnforceOffBaseline | 4.0 µs | 1.2 KiB | 25 |  |
| SecEnforceGuardOverhead | 6.1 µs | 3.5 KiB | 45 |  |

### Temporal tables

| Benchmark | Time/op | Memory/op | Allocs/op | Throughput |
|---|---:|---:|---:|---|
| TemporalUpdateWithoutHistory | 5.84 ms | 5.4 MiB | 89,022 |  |
| TemporalUpdateWithHistory | 14.92 ms | 17.4 MiB | 207,174 |  |
| TemporalQueryAsOfPoint | 1.90 ms | 3.3 MiB | 30,681 |  |
| TemporalQueryAsOfAggregate | 2.07 ms | 3.4 MiB | 30,706 |  |
| TemporalHistoryOfRow | 1.39 ms | 3.0 MiB | 23,762 |  |

### Branches

| Benchmark | Time/op | Memory/op | Allocs/op | Throughput |
|---|---:|---:|---:|---|
| BranchCreateHardlink1k | 27.50 ms | 924.1 KiB | 4,069 |  |
| BranchCreateBackupRestore1k | 25.33 ms | 543.3 KiB | 647 |  |
| BranchCreateHardlink10k | 26.04 ms | 6.7 MiB | 32,362 |  |
| BranchCreateBackupRestore10k | 32.61 ms | 837.8 KiB | 1,582 |  |
| BranchCreateHardlink20k | 43.28 ms | 13.3 MiB | 63,804 |  |
| BranchCreateBackupRestore20k | 40.26 ms | 806.5 KiB | 2,548 |  |
| BranchDiffAndMerge | 159.72 ms | 160.5 MiB | 790,014 |  |

### Views

| Benchmark | Time/op | Memory/op | Allocs/op | Throughput |
|---|---:|---:|---:|---|
| ViewFullRecomputeGroupBy | 9.00 ms | 14.4 MiB | 186,309 |  |
| ViewMatViewRefreshOneRowChanged | 29.68 ms | 15.3 MiB | 187,194 |  |
| ViewAggregateIncrementalApply | 1.71 ms | 2.3 MiB | 9,118 |  |

### Sync and replication

| Benchmark | Time/op | Memory/op | Allocs/op | Throughput |
|---|---:|---:|---:|---|
| SyncReplicate1000Changes | 40.73 ms | 26.6 MiB | 222,900 | 24,982 changes/s |
| SyncBidirectional500Each | 52.21 ms | 30.9 MiB | 271,835 | 19,264 changes/s |
| SyncCounterMerge500 | 21.67 ms | 21.6 MiB | 188,166 |  |

### Live queries

| Benchmark | Time/op | Memory/op | Allocs/op | Throughput |
|---|---:|---:|---:|---|
| LiveSnapshot10k | 4.05 ms | 6.1 MiB | 50,183 |  |
| LiveUpdateLatencyIncremental20k | 32.73 ms | 46.6 MiB | 450,798 |  |
| LiveUpdateLatencyRerun2k | 5.46 s | 7.0 GiB | 32,137,726 |  |

### Advisor, auto-indexing, cache

| Benchmark | Time/op | Memory/op | Allocs/op | Throughput |
|---|---:|---:|---:|---|
| AdvisorStatsOff | 2.5 µs | 869 B | 11 |  |
| AdvisorStatsOn | 2.6 µs | 869 B | 11 |  |
| AdvisorRecommend500Shapes | 373.8 µs | 537.9 KiB | 4,030 |  |
| AutoIndexPass | 121.6 µs | 69.8 KiB | 500 |  |
| CacheUncachedAggregate10k | 7.63 ms | 13.7 MiB | 179,549 |  |
| CacheHitAggregate10k | 3.0 µs | 5.9 KiB | 104 |  |
| CacheWriteInvalidationOverhead | 1.51 ms | 2.3 MiB | 20,635 |  |

### Search functions (5,000 rows)

| Benchmark | Time/op | Memory/op | Allocs/op | Throughput |
|---|---:|---:|---:|---|
| SearchTextScan5k | 6.17 ms | 8.6 MiB | 118,533 | 779,687 rows/s |
| SearchSimilarity32dScan5k | 23.63 ms | 16.9 MiB | 137,948 | 214,033 rows/s |
| SearchHybridTop10of5k | 32.16 ms | 18.7 MiB | 207,965 | 155,213 rows/s |
| SearchFuzzyScan5k | 23.27 ms | 15.8 MiB | 203,541 | 208,650 rows/s |
| SearchTimeBucketGroup5k | 5.32 ms | 7.5 MiB | 119,827 | 1,029,037 rows/s |

### Utilities

| Benchmark | Time/op | Memory/op | Allocs/op | Throughput |
|---|---:|---:|---:|---|
| KVPutGet | 401.3 µs | 597.7 KiB | 6,980 |  |
| UpdateVersioned | 44.5 µs | 9.0 KiB | 95 |  |
| ImportCSV10k | 23.38 ms | 26.9 MiB | 214,118 | 424,004 rows/s |
| ExportCSV10k | 1.54 ms | 2.2 MiB | 38,921 | 6,509,386 rows/s |

### Changes to the engine

| Benchmark | Time/op | Memory/op | Allocs/op | Throughput |
|---|---:|---:|---:|---|
| ChangeAmbiguityCheckJoin | 51.28 ms | 72.0 MiB | 325,638 |  |
| ChangeLazyRecursiveLimit | 358.1 µs | 624.9 KiB | 8,590 |  |
| ChangeScriptWithParams | 62.8 µs | 197.2 KiB | 62 |  |
| ChangePKUpdateMovesRow | 9.56 ms | 13.5 MiB | 184,308 |  |

### Reading the numbers

* **Change log**: an insert with logging costs 1.8× an insert without it
  (`LogInsertWithLog` vs `LogInsertWithoutLog`); a consumer reads about 600,000
  entries/s.
* **Events**: 86 µs to emit, 0.36 ms to emit inside a transaction (outbox),
  0.63 ms for a poll + ack. A consumer group handles about 1,500 events/s with
  one worker. **Four workers are slower than one on a small queue** (1,080 vs
  1,530 events/s): every claim is a write, writes serialise, and the extra
  workers mostly retry lost claims. Add workers for slow handlers, not for
  throughput of tiny ones.
* **Row-level security**: sessions cost about 1.4× on scans and 2× on verified
  updates. **A point lookup through a session reads the whole table**: 7.5 ms
  vs 2.5 µs on 10,000 rows with a mask (about 0.8 ms without one). The policy
  is a CTE that shadows the table, the engine materialises it before the outer
  `WHERE id = ?` can apply, and the generic row path costs about 0.7 µs per row.
  Use sessions for report-style reads, not for hot point lookups on large
  tables, until predicates can be pushed into the shadow CTE.
  Enforcing policies on plain handles adds 2.2 µs to a statement on an
  unprotected table (it tokenises the SQL).
* **Temporal tables**: history roughly 2.5× the cost of an update; `AS OF`
  queries cost a pass over the history table (1.9 ms for 300 rows × 4
  versions).
* **Branches**: no gain below about 20,000 rows, where the fixed cost
  (checkpoint, locking, the catalog) dominates. At 123 MB (60,000 rows of 1 KB)
  creating a branch with hard links took 79 ms against 262 ms for backup +
  restore, and the branch shares those files on disk instead of duplicating
  them.
* **Views**: the incremental aggregate view is 5× cheaper than recomputing
  (1.7 ms vs 9.0 ms). **The diff-refreshed materialized view is 3× slower than
  a recompute** (29.7 ms vs 9.0 ms) because it recomputes the query, reads the
  stored table and then writes the differences; it saves writes, not reads.
* **Live queries**: a single-table live query costs the update itself plus
  about 1 ms to maintain (32 ms at 20,000 rows, almost all of it the engine's
  update). A live query over a join re-runs the join: 5.4 s per event on a 2,000-row
  self-join when this was measured, 12 ms after the hash join (see below).
* **Cache**: a hit is 3 µs against 7.6 ms for the 10,000-row aggregate
  (2,500×); the `CacheWriteInvalidationOverhead` row is an update on a 1,000-row table with the cache enabled, to compare with `TemporalUpdateWithoutHistory`-style plain updates.
* **Advisor**: recording statements costs 3%. A pass of the auto-indexer
  costs 0.12 ms.
* **Search**: 5,000 rows scored in 6 ms (text), 24 ms (32-dimension cosine),
  32 ms (hybrid with sort) or 23 ms (fuzzy), i.e. 150,000–800,000 rows/s.

## HTTP

Over a loopback `httptest` server, including JSON encoding and one TCP round
trip per call.

| Benchmark | Time/op | Memory/op | Allocs/op | Throughput |
|---|---:|---:|---:|---|
| HTTPQueryPoint | 66.6 µs | 10.9 KiB | 144 |  |
| HTTPQueryPointViaSession | 145.8 µs | 95.4 KiB | 746 |  |
| HTTPEventsEmit | 134.7 µs | 34.2 KiB | 232 |  |
| HTTPEventsPollAck | 760.3 µs | 448.6 KiB | 4,084 |  |
| HTTPSyncPush100Entries | 12.68 ms | 6.4 MiB | 49,172 | 10,464 entries/s |
| HTTPAsOf | 416.8 µs | 401.4 KiB | 4,421 |  |

A request through a session costs 2.3× a plain one (the policy rewrite and the
CTE). Pushing 100 change-log entries takes 10–16 ms (6,000–10,000 entries/s).

## Problems the benchmarks found and fixed

These were measured, then fixed in this change (before → after):

| Benchmark | Before the fix | After | Speed-up |
|---|---:|---:|---:|
| EventsEmit | 76.5 µs | 86.0 µs | 1× |
| EventsOutboxInTx | 412.7 µs | 362.4 µs | 1× |
| EventsPollAck | 12.66 ms | 629.6 µs | 20× |
| EventsConsume1Worker | 32.80 s | 195.49 ms | 168× |
| EventsConsume4Workers | 37.13 s | 279.43 ms | 133× |
| SyncReplicate1000Changes | 364.25 ms | 40.73 ms | 9× |
| SyncBidirectional500Each | 1.14 s | 52.21 ms | 22× |
| SyncCounterMerge500 | 222.41 ms | 21.67 ms | 10× |

* Consumer-group claims joined `_cq_events` with `_cq_deliveries`, and the
  engine's nested-loop join made each claim quadratic. Claims now scan the
  events table by primary-key range from a per-group low-water mark and read
  the delivery rows with one range query.
* Sync looked up the destination's change log once per incoming entry. It now
  reads it once per batch.
* The exact edge-distance pass refined every edge; it now refines only edges
  within 0.3% of the best planar candidate (all edges near the poles).
* `integerPrimaryKeyColumn` wrote a per-table cache under a read lock, a data
  race that the new cross-handle consumer test exposed. The cache saved
  nothing measurable and is gone.

## Engine fixes made after these measurements

The benchmarks showed four problems in the engine itself. They are fixed;
before and after, same machine and benchmark files:

| Benchmark | Before | After | |
|---|---:|---:|---:|
| `CoreJoin1k` (1,000 × 1,000 equi-join) | 1.52 s | 5.4 ms | 280× |
| `CoreUpdateByPK` (10,000 rows) | 9.7 ms | 0.19 ms | 50× |
| `CoreUpdateSubqueryWhere` (2,000 rows) | 7.2 s | 2.9 ms | 2,500× |
| `ChangeAmbiguityCheckJoin` (200 × 200) | 51 ms | 0.89 ms | 58× |
| `LiveUpdateLatencyRerun2k` (live query over a join) | 5.4 s | 12 ms | 440× |
| `TemporalUpdateWithHistory` | 14.9 ms | 0.43 ms | 35× |
| `LogUpdateWithLog` | 4.7 ms | 0.23 ms | 20× |
| `SecRawUpdate` (UPDATE ... WHERE id = ? AND grp = ?) | 3.6 ms | 0.045 ms | 80× |
| `ChangePKUpdateMovesRow` | 9.6 ms | 1.8 ms | 5× |

* **Hash join.** The equality conjuncts of `ON` / `USING` (and of the `WHERE`
  of comma-separated sources) index one side by key; every candidate pair still
  goes through the full original predicate, so results, order and outer-join
  behaviour are those of the nested loop. It is skipped when keys are not
  safely hashable (mixed types, BLOBs, non-binary collations).
* **Updates.** `UPDATE ... SET v = ? WHERE id = ?` sliced the argument list, so
  the primary-key lookup failed and every row was scanned and copied. Equality
  conjuncts inside `AND` now narrow the candidate rows too, and `OLD.` / `NEW.`
  values in a trigger count as constants (history and log triggers use this).
* **Uncorrelated subqueries** run once per statement instead of once per row
  (static correlation check; anything it cannot prove independent still runs per
  row; trigger steps clear the cache).
* Two wrong-result bugs found while testing the join: `ORDER BY ja.id, jb.id`
  with two output columns named `id` sorted by the wrong one, and a join's `ON`
  ignored column collations (`COLLATE NOCASE`).

Still slow: `CoreGroupBy10k` (9 ms, the generic path builds a map per row) and
`CoreScriptThreeStatements` (the price of atomic scripts).

## Replicated database (`cluster`)

Three nodes in one process over the in-memory network (a send and its reply
each cross it), Raft log in memory unless noted. Writes are sequential from one
client.

| Benchmark | Result |
|---|---|
| `ClusterExecSingleNode` | 0.41 ms/write (2,400 writes/s) |
| `ClusterExec3NodesMemoryLog` | 0.39 ms/write (2,600 writes/s) |
| `ClusterExec3NodesDurableLog` (log in a cqlite database) | 0.75 ms/write (1,300 writes/s) |
| `ClusterExec5NodesMemoryLog` | 0.41 ms/write (2,400 writes/s) |
| `ClusterLinearizableRead` | 0.13 ms |
| `ClusterStaleRead` | 2.4 µs |

A write costs the same on 1, 3 or 5 nodes here because the in-memory network
has no latency; over real links add one round trip to the slowest quorum
member. Most of the 0.4 ms is applying the statement in a transaction that also
records the applied index. A linearizable read costs one heartbeat round
(confirming leadership with a quorum) and no log entry.

## Sharding (`shard`)

Four in-process shards (no network) against one database holding the same rows
(`make bench-shard`; 4,000 customers, 20,000 orders unless noted). The router
runs shard queries in parallel, so the scatter gains come from using several
cores; over a network each shard adds a round trip.

| Benchmark | Router | One database | |
|---|---:|---:|---|
| Point read by shard key | 5.3 µs | 2.5 µs | router adds ~2.8 µs (parse and plan) |
| `ORDER BY ... LIMIT 20` over all shards | 15.7 ms | 52 ms | 3.3× |
| `GROUP BY` with count, sum, avg | 8.0 ms | 20 ms | 2.5× |
| Co-located join + `GROUP BY` | 37 ms | 97 ms | 2.6× |
| Subquery (gathered to the router) | 536 ms | 425 ms | the fallback moves the data |
| Point `UPDATE` on an unindexed column | 0.69 ms | 2.4 ms | each shard scans a quarter of the rows |

Scan scaling (one aggregate over 100,000 rows, 10 cores): 1 shard 135 ms,
2 shards 82 ms, 4 shards 43 ms, 8 shards 36 ms.

Writes: a transaction on one shard takes 1.3 ms; the same statements spread over
two shards take 3.0 ms (two-phase commit adds a validating run, a decision
record and a commit on each shard). Bulk inserts of 100 rows per statement run at
19,000 rows/s on one shard and 18,000 rows/s over four shards: the spread
inserts are atomic (two-phase) and the per-statement work is dominated by the
engine's insert path, so sharding does not speed up this particular load.

Joins and filters (engine, `make bench` core set): `CoreJoinPointFilter`
(`c JOIN o ON o.cid = c.id WHERE c.id = ?`, 4,000 x 20,000 rows, index on
`o.cid`) went from 17 ms to 29 µs. Two changes: WHERE conjuncts on one table
(`=`, ranges, `IN`, `BETWEEN`) are applied while that table is read, using the
primary key or an index for equalities; and when the left side has at most 64
rows, the right table is read through its index on the ON column instead of
being materialised. Without an index on the join column the right side is still
read in full: the router benchmark above (`orders.customer_id` has no index)
takes 16.9 ms on one database and 3.9 ms on a shard, down from 96 ms and 22 ms
(the filter on `customers` is pushed, the orders scan is not).

## Graph (`graph`)

5,000 nodes, 25,000 edges, in-memory (`go test ./graph -bench Match`).

| Query | Time |
|---|---:|
| `(a)-[:KNOWS]->(b) WHERE id(a) = $id` | 0.12 ms |
| two hops from one node, `count(DISTINCT c)` | 0.55 ms |
| reachable in 1..3 hops from one node | 74 ms |
| `(a:Person)-[:KNOWS]->(b) WHERE b.age > 70`, count (all edges) | 332 ms |
| `ShortestPath` between two nodes (BFS over indexed edge lookups) | 12 ms |

What the first numbers needed: `WHERE` conjuncts that mention only the start node
of a variable-length path are pushed into the recursive CTE's seed (reach 1..3
was 29.7 s, a walk from every node), and a single-table SELECT now narrows by
any indexed conjunct of its WHERE, not only a top-level equality (`src = ? AND
type IN (...)` scanned the edge table: shortest path 12.7 s, now 12 ms). The
property filter row is the cost of `json_extract` on every row (about 13 µs);
properties you filter on constantly belong in a column or an expression index.

## LSM store (`lsm`)

One goroutine, default options (4 MiB memtable, WAL without fsync per write),
32-byte values (`make bench` style: `go test ./lsm -bench .`).

| Benchmark | Result |
|---|---|
| sequential `Put` | 3.0 µs (330,000/s) |
| random `Put` | 3.8 µs |
| `Write` of 1,000-put batches | 1.1 million puts/s |
| `Get`, present (300,000 keys, several files) | 6.2 µs (one 4 KB block read and decoded; there is no block cache) |
| `Get`, absent | 0.27 µs (key-range and bloom filter checks) |
| scan of 1,000 keys | 151 µs |

## Column store (`columnar`)

500,000 rows (int, int, float, text, bool, text) in the column store and in a
cqlite row table; 11 bytes/row encoded against ~40 raw. Same SQL on both
(`go test ./columnar -bench Analytics`).

| Query | Column store | Row store |
|---|---:|---:|
| `sum(amount), count(*)` | 3.1 ms | 450 ms |
| filter two columns, `sum` | 0.76 ms | 672 ms |
| `GROUP BY region` with count, avg | 1.6 ms | 549 ms |
| `GROUP BY cat, region`, sum | 13.7 ms | 648 ms |
| `id BETWEEN` a narrow range (zone maps skip 30 of 31 groups) | 0.20 ms | 559 ms |
| append | 6.5 million rows/s | |

The row store's numbers are the engine's generic scan (about 1 µs per row), so the
ratio says how much a column layout, typed loops and pruning buy; it is not a
claim about other databases.

### The column store as a SQL table

The same aggregates through SQL on `CREATE VIRTUAL TABLE ... USING columnar`
and on a row table, 200,000 rows (`go test -bench CoreColumnarSQL`):

| Query | Columnar table | Row table |
|---|---:|---:|
| `sum(amount), count(*)` | 3.9 ms | 159 ms |
| `GROUP BY region` with count, avg, filter | 2.1 ms | 248 ms |
| `count(*)` over a narrow `id BETWEEN` | 1.6 ms | 198 ms |

Decoded groups are cached by the identity of their BLOB, so the first query after
a write or a restart pays the decode (gob, about a millisecond per 16,384-row
group) and later ones do not. The standalone `columnar.Table` is faster still
because it keeps groups in memory and prunes before decoding.

## Sambandha vs traditional relationship (FK + JOIN) — 2026-12-21

Dataset: 200 doctors, 2,000 patients, 50 drugs, 10 hospitals,
10,000 prescriptions. Traditional = normalized tables, FK indexes,
hand-written JOINs. Sambandha = one relation fact, path query.
Shared VM, Go 1.25.5, benchtime 100x (SQLite) / 50x (cQlite SQL).
Directional only; rerun on target hardware.

### vs SQLite (mattn/go-sqlite3, synchronous OFF)

| Workload | SQLite JOIN | Sambandha path | Ratio |
|---|---:|---:|---:|
| Doctor+drug -> patients | 85,747 ns | 98,977 ns | 0.87x (SQLite ahead) |
| Group-by doctor SUM/COUNT | 4,291,626 ns | 6,632,542 ns | 0.65x (SQLite ahead) |
| Multi-hop distinct drugs | 146,199 ns | 492,437 ns | 0.30x (SQLite ahead) |
| Insert relationship | 408,600 ns | 52,160 ns | 7.8x Sambandha |

### vs cQlite SQL (same engine, traditional tables + JOIN)

| Workload | cQlite JOIN | Sambandha path | Ratio |
|---|---:|---:|---:|
| Doctor+drug -> patients | 203,749,376 ns | 98,510 ns | ~2068x Sambandha |
| Group-by doctor SUM/COUNT | 132,138,267 ns | 5,738,856 ns | ~23x Sambandha |
| Multi-hop distinct drugs | 130,664,885 ns | 433,820 ns | ~301x Sambandha |
| Insert relationship | 512,196 ns | 73,249 ns | 7.0x Sambandha |

Honest reading: cQlite's current JOIN execution is the weak baseline
(it does not use the FK indexes effectively for these joins);
SQLite's mature join planner still beats Sambandha on read queries
at this scale, while Sambandha insert (one statement, no ID plumbing,
delta commit) beats both. Reproduce:
`go test ./benchmark -run XXX -bench 'SQLiteTraditional|Sambandha.*VsSQLite'`
and `go test ./sambandha -run XXX -bench 'Traditional|Sambandha'`.

### v2.5.0 columnar execution (median of 3 runs, benchtime 300x)

| Workload | SQLite JOIN | Sambandha path | Ratio |
|---|---:|---:|---:|
| Doctor+drug -> patients | 81,692 ns | 76,310 ns | 1.07x Sambandha |
| Group-by doctor SUM/COUNT | 3,889,245 ns | 2,400,186 ns | 1.62x Sambandha |
| Multi-hop distinct drugs | 136,977 ns | 139,432 ns | tie (shared-VM noise; separate 500x runs: 87us vs 139us) |
| Insert relationship | 319,531 ns | 56,665 ns | 5.6x Sambandha |

## One-million-row load and query run — 2026-12-21

Ran `BenchmarkScale` with `BENCH_SCALES=1000000 BENCH_CQLITE_MAX=1000000` and
`-benchtime=1x` on a 13th Gen Intel Core i9-13900K host. All seven result
comparisons passed against SQLite. This is a single run, so use it to find
bottlenecks rather than as a stable cross-engine ranking.

| Engine/workload | Time | Allocated bytes | Allocations |
|---|---:|---:|---:|
| cQlite load 1M rows | 2.99–3.01 s | — | — |
| Sambandha load 1M rows | 14.97–15.13 s | +2,634 MB live heap | — |
| cQlite joined point query, before fast aggregate change | 6.59 s | 9.14 GB | 46.4M |
| cQlite group by doctor, before fast aggregate change | 4.95 s | 5.59 GB | 40.2M |
| cQlite group by drug, before fast aggregate change | 5.28 s | 5.31 GB | 36.0M |
| cQlite filtered group, before fast aggregate change | 6.60 s | 9.52 GB | 47.1M |
| cQlite scalar sum/count/avg/min/max, before fast aggregate change | 1.27 s | 2.81 GB | 20.0M |
| cQlite having, before fast aggregate change | 6.08 s | 7.91 GB | 41.2M |
| cQlite multi-hop join, before fast aggregate change | 4.33 s | 7.01 GB | 51.7M |
| cQlite scalar sum/count/avg/min/max, after fast aggregate change | 38.1 ms | 22.6 KB | 47 |

The scalar-aggregate follow-up reloaded all three engines and again passed all
seven cross-engine result checks. The scalar aggregate now scans positioned
values directly. Generic joins and grouped queries still allocate multiple
gigabytes at one million rows and remain major scalability blockers.

### Allocation work and 2026-12-21 follow-up

The latest run used the same i9-13900K host, 100k and 1M rows, and `-benchtime=1x`.
It passed all seven result comparisons at both sizes. Load memory is Go heap and
does not include cgo SQLite allocations. It records live heap after GC plus
cumulative Go allocations during load.

| Engine/load | Rows | Time | Process heap increase | Process live heap after load | Go allocated | Go allocations |
|---|---:|---:|---:|---:|---:|---:|
| SQLite | 100k | 0.68 s | 0.8 MB | 0.8 MB | 50.2 MB | 1.46M |
| Sambandha | 100k, parser arena and hashed unique index | 1.71 s | 175.3 MB | 176.2 MB | 640.8 MB | 10.52M |
| cQlite | 100k, positional indexed rows and argument arena | 0.33 s | 35.4 MB | 190.9 MB | 208.2 MB | 1.49M |
| SQLite | 1M | 6.81 s | 0.8 MB | 0.8 MB | 501.0 MB | 14.60M |
| Sambandha | 1M, before history sharing | 13.37 s | 2,615.1 MB | 2,615.9 MB | 8,723.2 MB | 158.36M |
| Sambandha | 1M, parser arena and hashed unique index | 11.28 s | 1,713.9 MB | 1,714.7 MB | 6,481.0 MB | 105.16M |
| cQlite | 1M, positional indexed rows and chunked argument/position arenas | 3.01 s | 311.6 MB | 1,833.8 MB | 4,044.4 MB | 25.52M |

Recent cQlite query results (single execution, after aggregate fast paths):

| Query | Rows | Time | Bytes/op | Allocs/op |
|---|---:|---:|---:|---:|
| Scalar sum/count/avg/min/max | 1M | 123.5 ms | 22.6 KB | 47 |
| Group by doctor | 1M | 111.7 ms | 16.5 MB | 2,804 |
| Group by drug with average | 1M | 38.1 ms | 43.5 KB | 469 |
| Joined patient lookup, before in-place join merge | 1M | 5.24 s | 7.88 GB | 40.35M |
| Joined patient lookup, after in-place join merge | 100k | 559 ms | 661 MB | 3.63M |
| Joined patient lookup, after map capacity correction | 100k | 507 ms | 531 MB | 3.63M |
| Joined patient lookup, after map capacity correction | 1M | 3.30 s | 5.31 GB | 36.31M |
| Joined patient lookup, after projection pruning | 100k | 502 ms | 355 MB | 3.31M |
| Joined patient lookup, after projection pruning | 1M | 2.92 s | 3.55 GB | 33.12M |
| Joined patient lookup, after key-form and rowid pruning | 100k | 237–248 ms | 128 MB | 1.79M |
| Joined patient lookup, after key-form and rowid pruning | 1M | 1.48–1.61 s | 1.28 GB | 17.91M |
| Joined patient lookup, after key-form and rowid pruning | 2M | 2.75 s | 2.55 GB | 35.81M |
| Joined patient lookup, with inner-join filter propagation | 100k | 64.5–69.0 ms | 12.1 MB | 200k |
| Joined patient lookup, with inner-join filter propagation | 1M | 206 ms | 117 MB | 1.99M |
| Joined patient lookup, with inner-join filter propagation | 2M | 370–564 ms | 234 MB | 3.97M |
| Multi-hop join, with propagated filter and IN set | 100k | 88.2 ms | 5.8 MB | 45.7k |
| Multi-hop join, with propagated filter and IN set | 1M | 323 ms | 58.7 MB | 454k |
| Multi-hop join, with propagated filter and IN set | 2M | 596–832 ms | 118.7 MB | 908.6k |
| Grouped COUNT with supported HAVING fast path | 100k | 5.3 ms | 2.2 MB | 1.86k |
| Grouped COUNT with supported HAVING fast path | 1M | 107 ms | 16.6 MB | 3.21k |
| Grouped COUNT with supported HAVING fast path | 2M | 85–237 ms | 33.0 MB | 4.74k |

The one-candidate join merge reduced the 100k lookup from the immediately
preceding run's 689 ms / 788 MB / 4.04M allocations to 559 ms / 661 MB / 3.63M.
The SQL join executor still builds map-backed row contexts; the 1M generic join
workloads remain too allocation-heavy for billion-row targets. Projection
pruning cuts lookup allocations by about one third at both tested sizes, while
runtime improves modestly. Only referenced bare/qualified keys are now stored
in join row contexts, and rowid aliases are omitted unless referenced. Inner
join equalities now propagate filters from WHERE-constrained dimensions into
fact scans; large IN filters use prebuilt scalar key sets, and propagation
falls back without truncating key lists above the cap. At 1M rows this cut the
joined lookup to 117 MB / 1.99M allocations and multi-hop join to 58.7 MB /
454k allocations. A regression test checks that a key set over the cap returns
all 5,000 matching rows.
Sambandha's
history sharing cut its 1M live heap delta by 836 MB and load allocations by
835 MB. These results are measured improvements, not evidence of billion-row
readiness.

### Two-million-row stress run — 2026-12-21

Reran the complete load and seven-query correctness gate at 2M rows after the
current cQlite and Sambandha changes. All comparisons against SQLite passed.
SQLite loaded in 13.57 s, Sambandha in 22.75 s (3,514.4 MB live Go heap,
13.47 GB allocated, 210.30M allocations), and cQlite in 5.69 s (623.0 MB heap
increase, 3,667.4 MB cumulative process live heap, 7.99 GB allocated,
51.13M allocations). cQlite's joined lookup took 469 ms and allocated 234 MB
across 3.97M allocations; multi-hop took 496 ms and allocated 118.7 MB across
908.6k allocations; grouped COUNT with HAVING took 179 ms and allocated 33.0 MB
across 4.74k allocations. The run completed without an out-of-memory failure. This
confirms scaling through 2M only; it does not establish billion-row capacity.

### Remaining scale blockers

The measured load heap is still too large for a billion-row target. Linear
extrapolation from the 1M and 2M runs gives roughly 337 GB of cQlite live heap
and 1.75 TB of Sambandha live heap per billion rows. These are estimates from
two points, not billion-row test results.

cQlite still keeps row versions and runtime index structures in Go memory;
positional storage reduced per-row overhead but did not add partitioned or
out-of-core query execution. Several general joins and aggregates still build
large row-context or group maps, while fast paths cover only specific query
shapes. Sambandha still retains a Node and field/link maps for each fact, and
its JSON transaction payload is materialized in memory before hashing. Schema
catalog scaling for billions of tables or columns has not been tested. These
remain the next architectural work items before a billion-scale capacity claim
can be made.

The supported `GROUP BY ... HAVING COUNT(*) <op> constant-or-parameter` path
also avoids constructing a row map per fact: at 1M it took 74.8 ms and
allocated 16.6 MB / 3.21k objects, versus the prior generic path's 896 ms and
611 MB / 9.82M allocations. Other HAVING forms still use the generic executor.

Sambandha MERGE checks indexed natural-key candidates directly without a
temporary result slice or probe map. A statement-local parser arena reuses
nested object and field storage, unique relation keys use fixed-size hashes
with exact collision checks, and commit hashing no longer copies the entire
serialized record. At 100k rows, load allocations fell to 641 MB / 10.52M and
live heap to 176 MB. At 2M rows, the current load used 13.47 GB of allocations
and retained 3.51 GB. This is a measured reduction, but retained heap still
rules out claiming billion-row readiness. cQlite now stores non-unique indexed
rows positionally and copies transaction arguments into chunked storage. At
2M this cut load allocations from 8.80 GB / 58.33M to 8.04 GB / 51.19M; its
live heap increase rose from 623 MB to 673 MB, trading retained arena space
for fewer allocations.

Ordinary cQlite rows with no uniqueness, foreign-key or check constraint now
retain only positional values, including rows with non-unique indexes. The
1M cQlite heap contribution measured about 119 MB. Checkpoint/reopen and
indexed-lookup tests pass. Validation still creates a temporary input map, so
cumulative cQlite load allocations did not change.

The position arena starts with a small chunk for one-row transactions and uses
larger chunks after that on bulk workloads. At 1M rows it reduced cQlite's live
heap increase from 336.5 MB to 311.6 MB; at 2M rows, from 672.8 MB to 623.0 MB.
Load object counts changed only slightly, so this is a retained-memory
improvement, not a solution to the per-row allocation rate.

Sambandha history entries share field/link maps with live nodes until a later
mutation, which detaches the live maps. Its 1M load retained 836 MB less heap
and allocated 835 MB fewer bytes after this change. The B+ tree delete path
removes entries and prunes empty nodes locally instead of rebuilding the full
tree. Sambandha node creation sizes field/link maps from the node kind and only
creates a field map when fields exist. Its warm relationship insert benchmark
went from 16.9 KB / 177 allocs to 8.3 KB / 133 allocs per operation. The
focused Go suites and scale correctness gates passed. A prior full-repository test run still had SQLite parity failures for
FTS5 availability, `mod`, `%U`, Unicode case/LIKE behavior, and UNIQUE handling;
the UNIQUE failure reproduced with the original B+ tree implementation.

Reproduce the full initial run from the `benchmark` module with:
`BENCH_SCALES=1000000 BENCH_CQLITE_MAX=1000000 go test . -run '^$' -bench 'BenchmarkScale/rows=1000000$' -benchtime=1x -timeout=60m -v`.
To rerun only scalar aggregate timing plus the full correctness checks, use
`-bench 'BenchmarkScale/rows=1000000/sum_all$'`.
