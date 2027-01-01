## Unreleased — SQLite compatibility (2027-01-01)

Behaviour changes, now matching SQLite:
- `ORDER BY`, `min`, `max`, `nullif` and window ordering compare by storage
  class; text such as `'9'` and `'10'` is no longer compared as numbers.
- `UNIQUE` treats `'1'`, `'1.0'` and `'01'` as different text, and `7` and `'7'`
  as different values in an untyped column.
- Column affinity converts on write: `'5.0'` in an `INTEGER` column is stored as
  5, and `1.0` in a `TEXT` column as `'1.0'`. Rows already stored keep their old
  values.
- Integer arithmetic that overflows returns `REAL` instead of failing.

Added: `UPDATE OR IGNORE/REPLACE`, `DEFERRABLE INITIALLY DEFERRED` foreign keys,
`SAVEPOINT` outside a transaction, short and untyped generated columns, explicit
rowids in full-text inserts, and `fts3`/`fts4` (FTS5 query syntax).

Fixed: `timediff()`, `total_changes()` resetting after a schema change,
`quote()` of number-like text, and rowid lookups missing a row that had moved to
a deleted row's id.

Memory use on large tables:
- `Close` releases the tables, even while statements or handles still refer to
  the database.
- Reopening decodes checkpoint segments as it reads them, without holding
  their records or pages.
- Index leaves filled in ascending order stay full instead of half empty.
- With a memory limit, a database that stays over it no longer copies its
  trees after every statement.
- Rows of tables with a text primary key, `UNIQUE`, `CHECK` or foreign keys
  are kept once, not as both an array and a map. Loading 1M such rows peaks
  near 0.9 GB instead of 1.4 GB, and they can now spill under a memory limit.
- Index builds spill as they go under a memory limit.
- The spill file reuses the space of rewritten rows and index leaves.
- Under a memory limit, statements no longer slow down as a database stays
  open: each one left another GC cleanup behind on the index trees.
- Faster updates, above all under a memory limit: rows are handled in blocks
  of 128 instead of 256, and a commit no longer copies the table's whole block
  list.
- Security: an encrypted database no longer leaves plaintext on disk. Saved
  index files held index keys unencrypted; they are no longer written, and
  existing ones are removed on open. The temporary spill file used under a
  memory limit is now encrypted.
- Paged storage, opt-in (`Options.PagedStorage`, DSN `paged_storage=1`): rows
  are kept on disk in chunks and indexes node by node, and read when first
  used. At 4M rows, opening takes under a millisecond and 20 updates leave a
  few MB on the heap, where loading every row took seconds and over 1 GB. A
  database stays paged once checkpointed this way, and older versions cannot
  read it.
- Reopening after a crash no longer reads whole tables when the log holds a
  changed primary key or a table or view that was created or dropped.
- `PRAGMA integrity_check` on a table with an `INTEGER PRIMARY KEY` took time
  quadratic in its rows; it is now linear.
- `BETWEEN`, and a pair of bounds such as `id >= ? AND id < ?`, on an indexed
  column or the primary key now read only the rows in the range, in `SELECT`,
  `UPDATE`, `DELETE` and the aggregates. `BETWEEN` read the whole table before,
  as did a range matching no rows in some tables.
- Paged storage now keeps at most 128 MB of rows and index leaves in memory
  (`Options.MemoryLimit` changes it; a negative value removes the bound).
  Before, everything read or changed stayed in memory until close.
- Rewriting a paged database's data file no longer loads the database into
  memory: what is not already in memory is copied as it is.
- The rewrite runs in the background while statements carry on; before, one
  statement waited for all of it. Changed rows are also written out as
  statements commit rather than all at once by a checkpoint.
- With a memory limit, an update no longer takes longer the larger the table is.
- New DSN option `memory_limit` (bytes).
- A rowid deleted and reused across delta segments was loaded twice.

Fixed, foreign keys and integrity:
- Deleting or updating a parent whose child table was still only in the
  checkpoint did not see the children, leaving orphan rows.
- A child insert was refused when its parent had been inserted with bound
  parameters earlier in the same transaction.
- `PRAGMA integrity_check` reported deleted rows in delta segments as
  corruption.

## Unreleased — primary key lookups, range scans and deletes (2027-01-01)

- A column-level `PRIMARY KEY` or `UNIQUE` column (binary collation) now has an
  automatic ordered index, like SQLite's: lookups, ranges and joins no longer
  scan the table. It costs memory for the extra tree.
- `ORDER BY col LIMIT n` walks the index in order and stops after `n` rows.
- `DELETE` moves only the deleted rows out of the indexes instead of rebuilding
  them all.
- Fixed: a range on a `BLOB` value panicked.
- Fixed: prepared `UPDATE`/`DELETE ... WHERE col = ?` on an indexed column
  changed rows where `col IS NULL` when given NULL, and missed REAL values,
  affinity conversions and NOCASE matches.
- Behaviour change: `UPDATE` and `DELETE` now apply column collation and type
  affinity in `WHERE`, as `SELECT` and SQLite do (`k IN (1)` matches TEXT '1').

## Unreleased — least-RSS work (2026-12-31)

- `Options.MemoryLimit` now actually bounds memory far better: at 2M rows peak
  RSS is ~200 MiB with a 64 MiB limit (was ~1.2 GiB unlimited, ~440 MiB with the
  old limit). Linux-measured; see `docs/P9_DESIGN.md`.
  - Fixed a quadratic eviction scan: a limited database's first query took
    20 s at 2M rows, now ~2 s.
  - A database opened with a limit holds the GC target at 25% while open
    (restored by `Close`; never loosens a lower or disabled GOGC).
  - Index trees are persisted beside the checkpoint segments
    (`itree_*.cqx`, written after the first build, verified by CRC and a
    schema/segment fingerprint, ignored and rebuilt on any mismatch) and loaded
    without reinserting keys; `CQLITE_DISABLE_INDEX_SIDECAR=1` disables them.
  - The delta-segment merge tree is sealed incrementally and legacy index page
    verification streams, which removed most of the open-time memory peak.
- `internal/wal`: `Append` rejects record types above 0x3F instead of silently
  storing them as a different type (found by fuzzing).
- New tools: `benchmark/ycsb` (cross-engine KV workloads) and
  `benchmark/openscale` (open time and RSS against row count);
  `scripts/fuzz-all.sh` and a nightly fuzz workflow.

## 2.12.0 — HA, rebalance, SFTP, FUSE, tenancy, console, SDKs (2026-12-25)

- Metadata HA: log shipping leader->follower (Export/ApplyMetaChanges,
  idempotent, ErrMetaGap on gaps, Options.ReadOnly follower, promotion by
  reopening writable); cmd -meta-role/-meta-leader with HTTP sync.
- Placement rebalancing: RebalanceChunks cluster->cluster, local->cluster,
  cluster->local, reads live throughout, -rebalance-nodes one-shot.
- Index snapshot fast-open (tail-only replay; ~7% at 10k objects — DB open
  dominates, stated honestly).
- SFTP: SSH transport + SFTP v3 from stdlib primitives, verified against
  real OpenSSH sftp client; -sftp-addr with persisted host key.
- FUSE: raw Linux /dev/fuse protocol subset, protocol-tested over
  socketpair; mount untested on build VM (no /dev/fuse), loud stub elsewhere.
- Tenants (scoped buckets/quotas, no listing leak), embedded web console at
  /console, usage auto-flush, lifecycle prefix scoping.
- SDKs: TypeScript + Python (SigV4, verified vs AWS vector and live server).
- examples/storage_ha added.

## 2.11.0 — cluster backend + node daemon (2026-12-25)

- objectstore: `Options.ClusterNodes/ClusterToken/ClusterK/ClusterM` wires
  chunkcluster in as the chunk backend — non-inline chunks are erasure-coded
  shards across nodes, zero local chunk files, dedup skips re-upload, GC
  deletes shards (errors instead of leaking when nodes are down), scrub +
  `RepairChunks` heal corrupt/missing shards, get reconstructs with m nodes
  down. Local-disk mode unchanged when unconfigured.
- chunkcluster: `Exists`, sidecar shard checksums, k-shard fast-path Get.
- cmd/cqlite-storage: `-mode gateway|node|all`, `-node-addr`,
  `-cluster-nodes/-cluster-token/-cluster-k/-cluster-m`; hourly repair.
  One binary is gateway, chunk node, or both.
- examples/storage_cluster now also proves objectstore-over-cluster:
  0 local chunk files, 2 nodes killed, byte-identical get, repair.

## 2.10.0 — storage gaps closed + complete examples (2026-12-25)

- objectstore: metadata log compaction (`CompactMetadata`), small-object
  inlining (1KB Put 312us -> 94us measured), durable config KV, bucket quotas
  (`ErrQuotaExceeded`), cross-store `SyncBucketTo` replication, `ObjectChunks`.
- s3api: CORS/policy/bucket-tags/website persist across restart; `?lifecycle`
  endpoint + `RunLifecycleNow`; per-user IAM policies (allow/deny, prefix
  scope, presigned checked); admin users/usage/quota APIs; usage metering.
- fsapi: FTP server (passive, MLSD/MLST, REST resume) beside WebDAV/share links.
- chunkcluster: erasure-coded chunk placement across nodes, get with m nodes
  down, repair of missing/corrupt shards, health.
- Six complete examples under examples/storage_* (each README + test.sh):
  s3, filesystem, metadata, platform, cluster, edge. cmd/cqlite-storage now
  wires FTP (-ftp-addr) and hourly lifecycle/GC/compaction.

# Changelog

## 2.9.0 — storage platform (2026-12-25)

### Storage platform: S3 object storage, filesystem, metadata, platform services

- `objectstore`: buckets, streaming put/get/range/delete/list, content-defined
  chunking with dedup+refcounts, compression, AES-256-GCM chunk encryption,
  versioning/delete markers, multipart, zero-byte copy, tags, lifecycle, GC,
  scrub, events, SQL over metadata. Metadata is an append-only log in cQlite
  with an in-memory index; bytes are content-addressed chunk files.
- `server/s3api`: SigV4 + presigned URLs, path/virtual-host style, multipart,
  copy, batch delete, tagging, versioning, CORS, bucket policy public-read,
  website hosting, S3 XML errors.
- `server/fsapi`: WebDAV filesystem + signed share links.
- `erasure`: Reed-Solomon GF(256). `edgecache`: LRU HTTP cache with ETag
  revalidation, range-from-cache, request coalescing.
- `platform`: KV+TTL, durable queue+DLQ, cache, versioned encrypted secrets,
  website hosting. `cmd/cqlite-storage` serves all of it on one port;
  `examples/storage` demonstrates it. See STORAGE.md for measured numbers
  and honest limits (single-node chunk store, in-memory metadata index).

### Faster updates of indexed columns

- Changing an indexed column moves only the changed rows between index keys
  instead of rebuilding every index. On 200k rows a single-row update went
  from 70ms to under 0.1ms (190ms to 0.3ms or less under `MemoryLimit`).

### Added

- `->` and `->>` JSON operators, with SQLite's rules: a `$` path, a bare object
  label, or an array index (negative counts from the end). Paths also accept
  `[#-N]`.
- JSONB: `jsonb()`, `jsonb_array`, `jsonb_object`, `jsonb_extract`,
  `jsonb_insert/replace/set/remove/patch` and the `jsonb_group_*` aggregates,
  using SQLite's binary format. Every JSON function, `->`/`->>` and `json_each`
  accept a JSONB blob; `json_valid(x, flags)` takes the flags argument.
- `examples/json_documents`: JSON and blob queries end to end.

### Fixed

- `json_each` / `json_tree` over a column of an earlier table
  (`FROM t, json_each(t.col)`, `JOIN`, `LEFT JOIN`) returned no rows because
  its arguments were evaluated without the outer row. They now run once per
  row.

- `json_each` / `json_tree` return object members in document order (they
  were sorted by key), quote odd keys in `fullkey` (`$."a b"`), and use
  SQLite's `id`, `parent` and `path` values.
- `json_each` over a column in `RIGHT` / `FULL` joins now behaves as SQLite
  does instead of returning nothing.

### Fixed (reliability)

- `LIKE`, `NOT LIKE`, `GLOB` and `like()` now treat BLOB operands as their
  text bytes, like SQLite, instead of never matching.

- Concurrent transactions could lose an update when one wrote a value that did
  not change, or when replay reached rows the transaction never saw. Both now
  return `ErrConflict`.
- Rows inserted by a transaction that committed after another could be missing
  from secondary indexes.
- After recovery from the log, an index could list an updated row twice.
- With several handles on one file, a handle could miss another's checkpoint,
  losing updates or failing with "unknown table".
- Data races: caching row values in shared rows, and spilling rows or index
  pages that could still be written (`MemoryLimit`).
- SQL `ROLLBACK` inside a transaction kept the old conflict snapshot and copied
  shared state without the exclusive lock.
- `DROP TABLE` now drops the table's triggers. `ALTER TABLE ... RENAME TO`
  updates triggers and foreign keys, and refuses an existing name.

- Fixed lost updates under concurrent transactions (since `52616ac`): a
  store forked before another appended could overwrite that committed row.
- Changing a primary key updates the rowid index instead of rebuilding
  every index; column sums are faster; snapshots share index posting
  lists and allocate their per-table copies together.

- Fixed slowdowns found by comparing with `26d52fd`: Sambandha reverse
  paths (multi-hop at 100k rows 43µs -> 8µs), a 36 KB allocation on every
  full-text `MATCH`, and per-row callbacks in join and scalar aggregates.

- Join pipeline accepts single-table `ON` filters, `<>` between tables,
  scalar expressions in the select list and `count(DISTINCT integer)`:
  graph two-hop-by-id 183µs -> 51µs, neighbours-by-id 42µs -> 23µs.
- Single-column hash joins key on the value, not a formatted string.
- Sambandha encodes the common fact-log record without reflection,
  byte-identical to `json.Marshal`: insert 79 -> 63 allocs.

## 2.8.0 — remaining-floors pass (lower allocations everywhere)

- Core planner: `WHERE pk IN (...)` probes the PK index directly
  (128 absent ids: 1,280,051 -> 178 allocs with params; literals
  ~178ms -> 0.12ms); IN-subquery probes + cached candidate set
  (24k-row scan 27,812 -> 110 allocs). Whole WHERE still evaluated,
  so NULL/duplicate/affinity semantics are the general path's.
- Search SQL: typed float evaluation + shared arena, text/similarity
  scan 5,059 -> ~42 allocs, hybrid 15,079 -> 76. Overrides still win.
- New `BulkInsert`/`BulkInsertOwned` + ephemeral `ScratchDB`:
  shard gather 112,102 -> 28,762 allocs (remainder is the final
  query), CSV import ~47k -> 359 allocs/10k rows, branch merge
  fast apply. Ownership/mutation semantics tested.
- Sync/events direct positioned apply/claim/ack under strict gates
  with SQL fallback: sync 51,985 -> 10,748, events consume
  37,815 -> 7,559 allocs. Insert autocommit 11 -> 7 allocs.
- Branch: encoded base snapshot + encoded-compare diff,
  42,255 -> 7,683 allocs. Live map snapshot floor documented
  (2 allocs/row API shape; typed snapshot ~89 allocs/10k).
- Graph typed column scan: filter-count bytes 1.13MB -> 145KB.
  Temporal history bytes 140KB -> 10.4KB (geometric carve).
  Cluster write bytes -85% (geometric log-args chunks; a fixed
  128 KiB chunk was the floor). Sambandha multi-hop 542 -> 95,
  lsm scan 1,052 -> 53, columnar group-by-two 439 -> 172 allocs,
  advisor 2,038 -> 61, matview incremental 2,533 -> 561.
- Regression caught in integration: lazy nil catalog maps in state
  clone made CREATE VIEW vanish (value-receiver catalog methods);
  maps now always allocated, view/RLS/example tests pass again.

## 2.7.0 — heavy-items pass (remaining BENCHMARKS.md floors)

- Graph filter-count: typed zero-alloc JSON property scanner + flat
  scans, 690,213 -> 27 allocs; general SQL fallback for unprovable
  shapes. Note: fast count uses two scans (separate statements, same
  precedent as ShortestPath); explicit BEGIN is respected.
- Shard gather fallback: single-row fast positioned INSERT in one
  uncommitted scratch transaction (multi-row VALUES took the general
  path), 326,793 -> 112,120 allocs; wide tables (>32 cols) now gather.
- Sync/events: batched apply/claim/ack, 134,597 -> 51,968 and
  89,929 -> 37,791 allocs; per-entry fallback where batching is not
  provably equivalent.
- Search: direct scalar dispatch, SQL scan 20,058 -> 5,059 allocs
  (1/row result-boxing floor), fuzzy 10,066 -> 67; typed batch API
  (TextScores/Similarities) 0 allocs/row. User function overrides win.
- Branch diff/merge 96,819 -> 42,115 allocs; live snapshot
  29,987 -> 20,086, opt-in typed snapshot 84 allocs; CSV import
  in-place scanner with arena-safe field handling.
- WAL/insert: checkpoint rotates WAL by rename instead of copy,
  catalog JSON out of per-insert records, rowStore tail-chunk claim
  COW (upsert B/op -75%), encoder append variant. Synchronous-mode
  durability guarantees unchanged, crash/recovery tested.
- Bug fixes: concurrent RETURNING writes serialized (capture slot was
  shared); parameterized INSERT ... RETURNING now returns rows (fast
  insert path ignored RETURNING); empty-string live key removal event.

## 2.6.0 — allocation/performance pass over BENCHMARKS.md

- Columnar aggregates/group-by/append are O(groups+output) allocations
  (sum 958,945 -> 83 allocs, group-by-two 2,812,401 -> 439, Append
  47,368 -> 53 at 500k/10k rows); graph reach/filter/shortest-path and
  SQL columnar vtab similarly cut (see BENCHMARKS.md 2026-12-22 section).
- Core: branch diff/merge, UPDATE..IN subquery, recursive CTE, scalar
  functions, FTS, CSV import/export, join/group key building.
  GROUP BY/DISTINCT treat 1 and 1.0 as one key (SQLite parity);
  IN-subquery column count validated on empty results; LIKE/GLOB with
  a BLOB operand/pattern never match (SQLite parity).
- Modern: search scans, RLS session inline predicate (point query
  1,506 -> 126 allocs, no-leak tested), temporal history/AS OF,
  live snapshot, change-log/events/sync decode and claiming, cache
  clone, advisor, KV, CSV streaming.
- Sambandha group/having/path, shard gather (540MB -> 43.6MB/op),
  LSM zero-copy block reads + cache (GetHit 258 -> 5 allocs),
  cluster command encoding, HTTP response encoding.
- Statement overhead: no case-folding copies of the whole statement;
  point lookup/prepared run 11 -> 8 allocs, tiny query 22 -> 11.

- **Sambandha over the Postgres protocol**: with `cqlited -sambandha`, a Postgres session runs
  Sambandha after `SET cqlite.language = 'sambandha'` (`SHOW` and `RESET` too); rows come back as
  ordinary result rows in select-list order and messages as notices.
- **TLS for the CLI**: `-tls-ca`, `-tls-cert` / `-tls-key`, `-tls-server-name`, `-tls-insecure` for
  `tcps://` and `https://`; refused for plaintext addresses rather than ignored.
- `binaryproto.Server.Serve` now applies `TLSConfig` to the listener it is given (it used to do so
  only through `ListenAndServe`, so a caller's own listener was silently plaintext).

- **Remote client**: the new `client` package dials `tcp://`, `tcps://`, `http://` or
  `https://` and runs SQL (`Query`, `Exec`, named and positional parameters on both
  transports) and Sambandha (`Sambandha(ctx, sambandha.Request{...})`) through one `Conn`.
  `cqlited -sambandha <file>` serves Sambandha over the binary protocol (`MsgSambandha`) and
  HTTP (`POST /sambandha`); named SQL parameters travel as a `tagNamed` value (binary) and
  `{"$named":...,"value":...}` (HTTP). `cqlite -connect <addr> -token <t>` is the shell on a
  server; `.dump`, `.backup`, `.integrity` and `.sambandha open` report that they need the
  file. A connection has no transaction of its own: BEGIN/COMMIT/ROLLBACK are refused and
  `Request.Atomic` runs a script as one transaction (`DB.ExecAtomic`). `DB.Do`, `DB.ExecAuto`,
  `FromJSON`, `ResultFromJSON` are the transport-neutral pieces.
- A trailing `ORDER BY` / `LIMIT` / `OFFSET` after `UNION` / `INTERSECT` / `EXCEPT` now
  orders and limits the whole result (it used to bind to the last select).
- New examples: `sambandha_privacy` (PURGE, proved on the log file), `sambandha_legacy_sql`
  (ADOPT TABLE + ExecSQL over existing tables), `sambandha_remote` (both transports).

- **cqlite CLI**: runs Sambandha as well as SQL (`-lang sambandha`, `.lang`, `.sambandha
  open|verify|stats|compact`, `-sambandha <file>`), with the cQlite database attached so
  `ADOPT TABLE` and plain SQL writes to adopted tables go through contracts. Multi-line
  statements end at a `;` outside strings, quoted names, comments, brackets and trigger
  `BEGIN ... END` bodies (shared splitter `internal/stmtsplit`); in Sambandha mode `;` is
  optional. `-cmd` and the last statement of a script need no `;`. Statements with
  `RETURNING`, `WITH` or `VALUES` print their rows; several statements on one line run
  one by one. Named parameters: `.param set|unset|clear|list`, `-param name=value`.
  `.read`, `-f`, `-mode table`, `.timer`, `-noheader`, `-bail`. Non-interactive runs exit 1
  when a statement failed. The shell prompts only on a terminal.
- **Sambandha queries**: `WITH` / `WITH RECURSIVE` (with `:round`), `UNION [ALL]` /
  `INTERSECT` / `EXCEPT`, `IN (SELECT ...)`, `NOT IN`, scalar subqueries, computed and
  constant columns, multi-key `ORDER BY` (and `ORDER BY` an aggregate), `IN` with a bound
  slice, `Result.Columns` (select-list order), `DB.Kinds`, `DB.AdoptedTables`.
- **Sambandha binding**: structs (embedded too), pointers, string-keyed maps of any value
  type, `cqlite.Named` / `sql.Named`, scalars and slices work everywhere; `ExecBatch` and
  `QueryBatch` accept a slice, an array or a single record of any of those, scalar records
  and positional lists. `ExecSQL` resolves its own parameters for the source database.
- **Sambandha fixes**: writes lost after the first commit, in transactions and by batch;
  history aliased by later updates; `PURGE` now deferred to commit and reaches cascades
  and owned data (statement text of purged records is redacted); `RELEASE` persists;
  values keep their types across reopen; the adopted-table guard cannot be bypassed;
  `ExecSQL` refuses unparsed SQL and logs before it mirrors; the fact log verifies its
  hashes; update enforces natural keys and `unique`; exact decimal arithmetic in `SET`;
  `LIMIT ?`; `INSERT ... KEY ... RETURNING` replay; positional `?` across statements.
- **Sambandha speed**: columnar and ungrouped aggregates read contiguous ids (about 40x
  SQLite at 1M rows on the benchmark), overflow and missing values fall back to the exact
  path, insert cost no longer grows with table size, global decimal cache (a data race)
  removed. See `benchmark/scale_compare_test.go`.

## 2.5.0 — Sambandha columnar execution + rightmost result keys

- Result keys use the rightmost path segment (`patient.name` displays
  as `name`); colliding rightmost names widen only as needed
  (`patient.name` + `doctor.name` stay qualified). Aliases unchanged.
- Columnar materialization (kind.field value slices, kind.role target
  slices, scaled-decimal columns by node ID), columnar group-by,
  set-at-a-time DISTINCT path traversal with visited stamps and
  name-keyed reverse adjacency, WHERE candidate coverage skipping
  per-root recheck, lexer cache.
- Sambandha now beats SQLite traditional JOIN on path query,
  aggregate and insert, ties multi-hop (median of 3, shared VM;
  see BENCHMARKS.md).

## 2.4.0 — Sambandha limits fixed + traditional-join benchmarks

- Delta fact log (changed facts only), sorted adjacency/field/unique
  indexes with candidate intersection, binary CSR mmap segment,
  exact decimal aggregates, ExecSQL contract translation for adopted
  tables with bypass refusal, statement-atomicity without whole-state
  cloning (insert relationship 1.6ms -> 52us on benchmark dataset).
- Benchmarks vs traditional FK+JOIN in SQLite (mattn) and in cQlite
  SQL: `benchmark/sambandha_compare_test.go`,
  `sambandha/bench_compare_test.go`, results in BENCHMARKS.md.

## 2.3.0 — Sambandha relationship-first engine

### Added
- `sambandha` package: things + n-ary relations declared with contracts
  (OWNED/OWNED-BY/SHARED/REFERENCED RESTRICT/CASCADE, NATURAL KEY,
  REQUIRED AUTO), nested/MERGE/reference insert, path SELECT with no
  JOINs (reverse, multi-hop, aggregates, NOT EXISTS, nested shape,
  AS OF, WHY), contract-driven UPDATE/DELETE with EXPLAIN dry-run,
  hash-chained encrypted fact log, Verify/Compact segments, ADOPT
  existing cQlite tables, strict mode, idempotency keys.
- `cmd/sambandha` CLI and `examples/sambandha_complete` complete example.
- `SAMBANDHA.md` complete architecture document.

### Added

**Column store as a SQL table.** `CREATE VIRTUAL TABLE readings USING
columnar(ts INTEGER, region TEXT, temp REAL, ok BOOLEAN, rowgroup=16384)`.
Rows are appended with any INSERT form (VALUES, `?` and `:name` parameters,
`VALUES :rows` payloads, INSERT ... SELECT, column lists, string-to-number
affinity); they wait in a row-oriented tail table and are sealed into encoded
column groups (one BLOB row each, with zone maps) as the tail fills. Both are
ordinary shadow tables, so transactions, rollback, the WAL, checkpoints,
replication, backup and `ExportSQL`/`ImportSQL` cover them. A SELECT over one
columnar table runs in the column engine when it fits (filters, `count/sum/avg/
min/max`, `GROUP BY`, `ORDER BY`, `LIMIT`); anything else (joins, subqueries,
`HAVING`, expressions, functions, `count(DISTINCT)`, OR) reads the table through the
generic executor, so every statement works. UPDATE and DELETE are refused: it is
append-only. 40x to 120x faster than the same query on a row table at 200,000 rows
(`CoreColumnarSQL`). Tests compare every query shape with an identical row
table, including the fallback ones, and check rollback, reopen and export/import.
Along the way: `DROP TABLE` on any virtual table failed with "table does not
exist" after dropping it; a virtual table's column named `rank` or `score` was
read as an FTS relevance score outside FTS5; and INSERT into a virtual table
ignored `?` parameters and `VALUES :rows` payloads.

**Graph (`graph`): Cypher `MATCH` over node and edge tables.** A property graph in
two ordinary tables, queried with a Cypher subset compiled to SQL: patterns with
labels, property maps, `->` `<-` `-`, `[:A|B]`, `*min..max` variable length
(recursive CTE, paths never revisit a node), several patterns sharing variables,
named paths with `length(p)`, WHERE with `AND/OR/NOT`, comparisons, `IN` (list or
`$list`), `STARTS WITH/ENDS WITH/CONTAINS`, `IS [NOT] NULL`, RETURN with
`DISTINCT`, aggregates (`count/sum/avg/min/max/collect`), `ORDER BY`, `SKIP`,
`LIMIT`; `$name` parameters; `AddNode/AddEdge/DeleteNode`, `ShortestPath`,
`Compile` (shows the SQL). Tests compare results with hand-checked answers and
with a Go depth-first oracle over random graphs. Example: `examples/graph`.

**LSM store (`lsm`).** An embeddable log-structured merge tree: WAL, skip-list
memtable, SSTables with block index and bloom filter, levelled background
compaction (versions and tombstones dropped only when no snapshot or deeper
level needs them), atomic batches, snapshots, ordered iterators, manifest, crash
recovery (a torn WAL tail is ignored). Verified against a map under random
operations with a tiny memtable, snapshot isolation across compaction,
reopen and crash copies, and concurrent readers/writers under the race detector.

**Column store (`columnar`).** An append-only analytics table: row groups with
per-column encodings (bit-packed integers, dictionary text, raw floats, bit
booleans, NULL bitmaps) and zone maps; a parallel, vectorised scan with
filters, `count/sum/avg/min/max`, `GROUP BY`, `ORDER BY`, `LIMIT/OFFSET` through
a SQL subset (named and positional parameters); one file per group when it has a
directory; `Import` from a cqlite query. Verified against the SQL row store on
random data and queries. 150 to 2,800 times faster than the row store's scan on
500,000 rows. Example: `examples/lsm_columnar`.

The LSM store is a separate engine with no SQL layer. The column store is also a
SQL table type (below).

**Planner.** A single-table SELECT narrows rows by any indexed conjunct of its
WHERE (`a = ? AND b IN (...)` used to scan).

**Joins read less.** WHERE conjuncts that compare one table's column with
constants (`=`, `<`, `<=`, `>`, `>=`, `IN`, `BETWEEN`) are applied while that
table is read (index or primary-key lookup for equalities), valid for inner and
outer joins because such a conjunct rejects NULL. A left side of at most 64 rows
narrows the right table through an index on the ON column (inner and left
joins). A selective join over an indexed column: 17 ms to 29 µs. The sqlite3
differential test now includes outer joins with filters and key narrowing.

**Multi-region (`region`).**
- `raft.Node.TransferLeadership` (`cluster.Node.TransferLeadership`): the leader
  brings the target up to date and tells it to elect itself, no pre-vote.
  `raft.Network.SetLinkDelay` models inter-region distance.
- `region.Group`: replicas in regions, `EnsureHome` keeps the leader in the home
  region, leader selection by highest term when a cut-off member still claims
  leadership. `region.View` (a `shard.Backend`) binds a group to a client
  region with read modes `Strong` (leader, linearizable), `Nearest` (closest
  replica, may trail) and `Bounded` (closest replica within N log entries of the
  leader, else the leader); `Topology.Simulate` adds the round-trip latency.
- `shard`: geo-partitioned tables (`TableSpec.Lists` maps key values such as a
  region name to a shard), `Config.ShardRegions` / `LocalRegion` so reads any
  shard can answer (reference tables) stay in the local region. A lost region
  takes only its own rows with it; a statement needing it fails instead of
  returning partial results.
- Tests: write and read latency by region, a region cut off and regained
  (nothing acknowledged lost, leader returns home), a geo-partitioned users
  table through a region outage. Example: `examples/multiregion`.

**Named parameters and row payloads everywhere.** `shard.Router` accepts
`:name`, `@name`, `$1` and mixed parameters (rewritten to positional so key
routing works), and `INSERT ... VALUES :rows` / `:row` with a slice of maps or
structs, one object, or a positional payload: the rows are expanded, routed by
shard key and sent as values, atomically across shards, with `ON CONFLICT` tails.
`cluster` replicates `cqlite.Named` arguments and row payloads (as JSON).
`cqlite.ExpandInsertRows` exposes the engine's expansion. The example tests
now require named parameters in `quickstart`, `database_sql`, `sharding` and
`multiregion`.

**Sharding (`shard`).** One SQL interface over several databases or replicated
groups (`shard.Backend`: `cluster.Local`, or `shard.NewReplicated` for Raft groups).

- Placement: hash buckets on a shard key (co-located across tables), integer
  range bounds, and reference tables copied to every shard. Registry, bucket map
  and transaction log live in a metadata shard.
- Reads: a statement that pins the key goes to the shards that can hold the rows
  (any SQL shape); scatter-gather merges `ORDER BY`, `LIMIT/OFFSET` and
  `DISTINCT`; `count/sum/total/min/max/avg` with `GROUP BY` merge at the router;
  joins on the shard keys and joins with reference tables run on each shard;
  everything else (subqueries, CTEs, set operations, windows, joins on other
  columns, `HAVING`, non-default collations) is gathered into a scratch database
  and run there, so the answer is always right. `Router.Explain` shows which.
- Writes: rows are routed by key (multi-row `INSERT` is split); `UPDATE`/`DELETE`
  go to the pinned shards or all; `INSERT ... SELECT` runs through the router.
  A write that touches several shards, and `Router.Atomic`, use two-phase commit:
  participants lock the tables, validate and store the statements durably;
  the decision is logged by compare-and-set in the metadata shard so a
  recovering router cannot undo a commit; `Recover` finishes in-doubt
  transactions after a crash.
- `AddShard` adds a shard and moves its share of buckets online, crash-safe
  (copy, flip the layout, remove originals; an interrupted move is rolled back or
  finished on the next `Open`).
- `cluster`: `Node.Batch` (atomic multi-statement entry) and the participant side
  of two-phase commit (`Prepare`, `Commit`, `Abort`, `Prepared`) as replicated
  commands, so a prepared transaction and its table locks survive a leader
  change; `cluster.Local` provides the same for a stand-alone database.
- Tests: a differential test runs random workloads through a router and a single
  database and compares every result (120 seeds under the race detector),
  failure injection for prepare/commit, rebalancing under traffic, replicated
  shards through a leader crash, and lock contention between concurrent
  multi-shard transactions. Example: `examples/sharding`.
- **New examples**, each a self-checking scenario with a header explaining what it
  shows: `upsert_import` (idempotent supplier feed), `job_queue` (durable queue
  with crashes, retries, dead letters and delayed jobs), `metrics_retention`
  (rollups and retention on a schedule), `inventory` (no overselling under
  contention) and `ledger` (double-entry rules in triggers). The basics
  (`quickstart`, `transactions`, `data_types`, `database_sql`, `concurrency`,
  `sql_features`) were rewritten as small stories. `go test ./examples/` runs
  every example and checks each one is documented.
- **`MergeWith` / `MergeOptions{ApplySchema}`.** A branch's schema changes can
  now be promoted to the target in the same transaction as its row changes, so
  everything lands or nothing does. Applied: added columns, dropped columns
  (unless the branch also added one to that table, which may be a rename and
  would lose data), created/changed/dropped indexes (built after the rows are
  merged, so a unique index on a backfilled column works), indexes of new tables,
  and dropped tables (only if the target's rows are unchanged since the fork).
  Refused with an explanation: renames, primary-key changes, changes to an
  existing column's definition, and a target that was migrated independently.
  `MergeResult.SchemaApplied` lists what was done; `Merge` and `MergeRows` are
  unchanged and still refuse a branch whose columns differ.
- **Branch expiry.** `CreateBranchWithOptions(name, BranchOptions{TTL or
  ExpiresAt})` gives a branch a lifetime. `ExpireBranches` deletes expired
  branches and their files, `RunBranchJanitor` does so on a timer, an expired
  branch cannot be opened (`ErrBranchExpired`) and is deleted when it is,
  `ExtendBranch` / `SetBranchExpiry` move or clear the deadline and
  `BranchInfos` lists branches with their expiry. Only branches are ever deleted,
  never the database they were forked from.
- **Column-level merge.** `Branch.Merge` now merges a row changed on both sides
  column by column and reports a conflict only for a column both sides changed
  to different values. `Branch.MergeRows` keeps whole-row conflict detection for
  tables with cross-column rules.
- **Event rules.** `DB.EmitOn(EventRule{...})` turns row changes into events
  declaratively, so applications no longer call `Tx.Emit` for them. A rule
  compiles to `AFTER INSERT/UPDATE/DELETE` triggers that append to `_cq_events`
  inside the writing transaction (a rollback emits nothing). Default payload is
  `{table, op, before, after}` plus `dirty`, the list of changed columns, on
  updates; no-op updates (and updates that only touch excluded columns) emit
  nothing. Options: `Topic` (`{table}`/`{op}`), `When` predicate, `Columns`
  (fire only when one of them changes), `Include`/`Exclude` (keep secrets out of
  events; BLOBs are omitted by default), custom `Payload` expressions (with
  `$dirty`), `Key` (defaults to the primary key), and `IncludeRemote` (changes
  applied by `Sync` do not re-emit by default). Rules persist in
  `_cq_event_rules`; `ALTER TABLE` (also inside a transaction) regenerates the triggers so new
  columns show up in later events.
  Also `DropEventRule`, `EventRules`. `Tx.Emit`/`DB.Emit` remain for events that
  are not a row change.
- **GeoJSON storage and queries.** `DB.ImportGeoJSON` loads a FeatureCollection
  (or Feature/geometry) into a table in one transaction, with name, verbatim
  properties, compact geometry and bounding-box columns; `DB.ExportGeoJSON`
  returns it with every coordinate intact. `GEOMETRY` columns now validate
  GeoJSON strictly (coordinate ranges, closed rings) and store it compact.
  SQL functions: `geojson_valid`, `geo_geometry_type`, `geo_bbox`,
  `geo_contains(g, lat, lon)`, `geo_intersects_bbox`, `geo_area_km2`,
  `geo_centroid[_lat|_lon]`, `geo_vertices`. `DB.BuildGeoJSONIndex` +
  `SearchGeoJSONContaining` / `SearchGeoJSONBBox` give R-tree + exact
  point-in-polygon lookups (~2M/s on Nepal's 777 municipalities).
  Parsed geometries are cached; large rings use a latitude-slab index
  (~2000x faster than naive ray casting on a 30k-vertex ring).
- `geo_distance(lat1, lon1, lat2, lon2 [, unit])`, distance literals
  (`5km`, `2.5mi`, `100yd`) and `geo_distance(...) < '5km'` comparisons.
- **Polygon places.** A place can be any GeoJSON geometry (Point, Polygon,
  MultiPolygon, LineString, collections), not just a lat/lon pair:
  `geo_distance_to(g, lat, lon [, unit])` (0 inside a polygon, else the distance
  to the nearest edge), `geo_intersects(a, b)`, `geo_within(a, b)`, and
  index searches `SearchGeoJSONNearest` (exact boundary distance),
  `SearchGeoJSONWithin` (radius) and `SearchGeoJSONIntersecting`. The VS Code
  Geo search panel can search shape columns (nearest / within radius /
  containing). Existing lat/lon functions and indexes are unchanged.
- **Pattern matching.** `REGEXP` / `NOT REGEXP` and `regexp(pattern, text)`
  (RE2, cached), PostgreSQL-style `~`, `~*`, `!~`, `!~*`, `ILIKE`,
  `SIMILAR TO`. `LIKE` is now character-aware with SQLite's ASCII-only case
  folding, and `LIKE`/`GLOB` run in linear time (no catastrophic backtracking).
- **CTEs.** `VALUES` as a CTE body, subquery or compound arm (and as a
  statement); `WITH ... INSERT/UPDATE/DELETE` (including `RETURNING`);
  `LIMIT`/`OFFSET` on a recursive CTE; a CTE joined to itself.
- **Multi-statement scripts** in `Exec`/`Query` (and on `Tx`): statements run in
  order, `Query` returns the last statement's rows. Trigger bodies, strings and
  comments are split correctly. Bound parameters are not allowed in scripts.
- Example `examples/geojson_nepal` (downloads real boundaries).
- **Durable change log and resumable subscriptions.** `EnableChangeLog(tables...)`
  installs triggers that append every insert/update/delete to `_cq_log` inside
  the writing transaction (rolled-back work leaves nothing). `ReadLog`,
  `ConsumeLog(name, ...)` (a named consumer whose position is stored in the
  database, so it resumes after a restart; at-least-once; a failing batch stops
  the consumer instead of being skipped), `TrimLog`, `BackfillChangeLog`.
- **Events.** Transactional outbox (`Tx.Emit` commits with the data or not at
  all), topics with consumer groups (`Consume`: workers of a group share events,
  groups each see all), retries with exponential backoff, dead-letter queue
  (`DeadLetters`, `RetryDeadLetter`), scheduled events (`EmitOptions.At`),
  HMAC-signed webhooks (`WebhookHandler`, `VerifyWebhookSignature`) and
  `ForwardLog` (change log -> topic).
- **Jobs and durable workflows.** `ScheduleJob`/`RunJobs` keep SQL schedules in
  the database. `RegisterWorkflow`/`StartWorkflow`/`RunWorkflows`: ordered
  steps with retries, backoff, timeouts and compensation, progress saved after
  every step so a crashed process resumes at the step in flight.
- **Row-level security, column masks, sessions.** `CreatePolicy` (per command,
  per role, `session.<name>` variables), `CreateMask`, `db.Session(...)`. Reads
  see protected tables through filtered/masked CTEs of the same name; UPDATE and
  DELETE get the policy added to their WHERE; every write is verified against
  the policies (including rows changed by triggers) and rolled back with
  `ErrPolicyViolation`. Scripts, DDL, PRAGMA, `_cq_` tables, views over
  protected tables and CTEs that reuse a protected name are refused.
- **Temporal tables.** `EnableHistory` (trigger-maintained versions with
  validity intervals), `QueryAsOf(ts, select)` (joins and subqueries see the
  past), `History`, `RestoreAsOf`, `PurgeHistory`.
- **Branches.** `CreateBranch` forks a consistent snapshot into an independent
  database; `Diff`; `Branch.Merge` is a three-way merge against the fork point
  with conflict detection (`ConflictManual|Theirs|Ours`), new-table support and
  an atomic apply. (A full copy, not copy-on-write.)
- **Materialized views.** `CreateMaterializedView` (any query; refresh applies
  only the row differences; `RunMaterializedViews` keeps them fresh) and
  `CreateAggregateView` (count/sum with GROUP BY and WHERE, maintained
  incrementally from the change log: a change touches one group row).
- **Local-first sync and replication.** `Sync(a, b)` exchanges change-log
  entries both ways with last-writer-wins per row and no echo; `Replicate`
  follows a primary; a server can relay between clients. Each transfer batch is
  applied atomically with its position.
- **Search and analytics helpers.** `text_score`, `similarity`, `hybrid_score`,
  `fuzzy_match`, `levenshtein`, `time_bucket`; an index advisor
  (`EnableQueryStats`, `RecommendIndexes`, `ApplyIndexRecommendation`); a result
  cache invalidated by writes (`EnableQueryCache`, `QueryCached`); key-value
  namespaces with TTL (`KV`); optimistic concurrency (`UpdateVersioned`);
  CSV/JSONL import and export.
- Examples for each: `examples/changelog`, `events`, `rls`, `temporal`,
  `branching`, `views_jobs`, `search_advisor`, `workflow`, `sync`, `live`.
- **Live queries.** `DB.Live(ctx, query, LiveOptions{}, args...)` keeps a SELECT
  open: a `snapshot` event with the current result, then `added` / `updated`
  (with per-column old/new values) / `removed` events whenever a commit changes
  the result, each with a monotonically increasing cursor. Filters, joins (a
  change to either table updates the joined rows), aggregates, ORDER BY and
  subqueries all work because the query is re-run on relevant commits and
  diffed; bursts of commits are coalesced and slow consumers never slow
  writers. `POST /subscribe` on the HTTP API streams the same events as
  server-sent events. Example `examples/live`.
- **Scripts take bound parameters.** Positional arguments are consumed in order,
  each statement taking as many as it has placeholders; named arguments are
  visible to every statement.
- **Polygons across the antimeridian.** A ring whose edge jumps from 178 to
  -178 is read the short way round and stored cut at +/-180, so
  `geo_contains`, `geo_distance_to`, areas, intersects/within and the R-tree
  index work for Fiji, Chukotka and similar shapes.

### Fixed

**Wrong results found by differential testing against sqlite3** (`differential_test.go`: random
joins, subqueries, aggregates and DML over indexed tables, compared with the reference binary;
`CQ_DIFF_SEEDS=1000 go test -run Differential` soaks it). Most of these predate the modern layer:

- Index range scans (`a > 1`, `BETWEEN`) treated exclusive bounds as inclusive, never excluded NULL,
  ordered REAL keys as text (`price > 9.6` returned nothing) and missed REAL values in an INTEGER
  column. Range scans now return a superset (whole key classes where byte order is not value order)
  and the rows are always rechecked.
- `ORDER BY` through an index returned REAL columns in text order and put NULLs in the middle. The
  index order is used only when the index holds no REAL keys, with NULLs first.
- Equality on an index missed across INTEGER/REAL (`r = 10` against 10.0, `n = 2.0`), ignored column
  affinity (`n = '7'`), and `col = NULL` matched NULL rows.
- Integer-primary-key ranges with fractional or text bounds (`id < 2.5`, `id < 'x'`) dropped rows.
- The single-table fast path compared values without SQLite's storage-class ordering, so an integer
  was never less than text.
- A comparison of two columns used the right operand's collation when the left was BINARY; SQLite
  uses the left operand's. Column lookup also ignored table qualifiers.
- A LEFT/RIGHT/FULL join against an empty table returned the preserved side's
  `id` for `o.id` (aliased columns of the missing side were not NULLed), so
  `count(o.id)` counted rows that matched nothing. Found by the sharding
  differential test, where an empty shard exposed it.
- Raft: a delayed AppendEntries could move a follower's commit index backwards.
- `cluster.Exec` rejected `int8/16`, `uint*` and `float32` arguments.
- **Trigger `OLD`/`NEW` could read as NULL after a garbage collection.** Names the
  parser lowercased (`OLD`, `NEW`, capitalised identifiers) were heap strings
  referenced only from the parser's arena, memory the collector does not scan, so
  a collection could free them while a reused trigger body still pointed at them.
  Change-log entries were then written with every value NULL (about 1 run in 14
  of a replication test). Lowercased identifiers are now interned in a bounded
  table, and the other heap objects an arena node pointed to (row-value item
  lists, `RAISE` action literals, multi-word type names) are stored in the arena.
- **Change-log and history timestamps could repeat.** `cq_now_us()` returned the
  raw clock, so two changes in the same microsecond (an insert then a delete of
  one row) had identical stamps, and last-writer-wins sync, which treats an equal
  stamp from the same peer as "the very change being re-applied", could skip the
  second. With the real clock the stamp is now strictly increasing; a clock
  installed with `SetClock` is still used as given.
- **The index advisor recommended indexes on the engine's own tables**
  (`_cq_workflows`, `_cq_events`, ...), which are polled constantly and so always
  looked hot, and the automatic indexer could have created them. Both now ignore
  `_cq_*` tables.
- **`INSERT OR REPLACE` deleted rows it did not collide with.** A partial unique
  index (`... WHERE active = 1`) only constrains rows inside its `WHERE`, but
  replace treated any two rows with the same indexed value as colliding, so
  replacing one inactive row deleted another. It now respects the predicate.
- **Declared unique indexes were checked by exact type, and scanned in the general
  path.** A unique index on a `NOCASE` column let `'A'` and `'a'` coexist, one
  on numeric-looking text let `'1'` and `'1.0'` coexist (the engine treats them
  as equal everywhere else), and two rows with NULL in a composite unique index
  were reported as a duplicate (SQL says NULLs never collide). They are now
  checked with lookups keyed the way the engine compares values, with the NULL
  rule, which also removes the per-row table scan from inserts, updates, upserts
  and `REPLACE`.
- **`TxOptions.Isolation: SerializableIsolation` did nothing** (and neither did
  `sql.LevelSerializable` through the driver). A serializable transaction that
  writes now commits only if nothing else committed since it began, which rules
  out write skew; snapshot isolation (the default) keeps first-committer-wins on
  rows. Documented on `TxOptions`.
- **Lost updates between concurrent transactions.** `ErrConflict` was documented
  as "rows changed since snapshot" but only ever fired for schema changes. When
  another commit landed first, a transaction's statements were replayed on the
  new state, so two buyers each taking stock from the same row both committed
  (62 units sold from 40) and a conditional `UPDATE` that matched in one
  transaction quietly did nothing at commit while the `INSERT` beside it still
  ran. Commit now does first-committer-wins on rows: if another commit changed
  or deleted a row this transaction also changed or deleted, the commit returns
  `ErrConflict` and the caller retries on fresh data. Transactions that touch
  different rows, or only insert, still commit side by side.
- **Parent and child rows could end up attached to the wrong parent.** A
  transaction that inserted an order and then items using the generated id had
  the order renumbered when its statements were replayed after another commit,
  while the items kept the old id (1 of 20 pointed at its own order). A newly
  inserted row whose rowid another commit already used is now a conflict, so the
  retry gets a fresh id and everything stays together. Inserts that name their
  own ids never conflict.
- **`CHECK` constraints only understood AND-ed comparisons.** `IN`, `NOT IN`,
  `BETWEEN`, `LIKE`, `OR`, `NOT`, `CASE`, arithmetic and function calls such as
  `length()` made every insert fail with "unsupported check expression". `CHECK`
  now evaluates any expression (parsed once and reused), matching SQLite on
  every case tested including NULL.
- **A `CREATE VIEW` written across several lines produced a view that could never
  be queried**, because its body was found by searching for the text `" as "`
  and `AS` followed by a newline or tab was missed. The body is now located by
  tokenizing. Views that start with `WITH` (common table expressions) could not
  be created or queried at all; both now work.
- **`GROUP BY 1, 2` grouped by the constants** `1` and `2` (everything in one
  group), and `ORDER BY 1` in an aggregate query ordered by nothing. Column
  positions are now resolved as in SQLite.
- **Expressions around aggregates over no rows returned NULL.** An aggregate
  query without `GROUP BY` always returns one row; `COALESCE(max(x), 0)`,
  `IFNULL(sum(x), 0)` and `count(*) + 1` over an empty table now give 0, 0 and 1
  instead of NULL (a common "highest id so far, or 0" idiom).
- **`strftime()` was off by one second at exact boundaries**:
  `strftime('%H:%M:%S', 1773136800, 'unixepoch')` gave `09:59:59` for `10:00:00`
  and `%s` returned one less than the epoch. It now works in whole milliseconds
  like `datetime()`. `%W` (Monday-first week number, 00-53) used the wrong
  convention, and `%U` and `%u` were missing.
- **An upsert reported a change when its `DO UPDATE ... WHERE` was false.**
  `RowsAffected` is now 0 in that case, as in SQLite, so an import can count the
  rows it really changed.
- **`RetryDeadLetter` silently did nothing once the consumer group had moved on.**
  Groups skip events at or below a low-water mark that advances past finished and
  dead events; the retried event sat behind it. The mark is now moved back.
- **A crash ("ran out of hash bits") after the parser's arena was reused.** A
  function name written in capitals was lowered into the parser's reusable arena
  and then cached as a map key; the next parse changed the key's bytes. Strings
  the parser returns no longer live in the arena.
- **`ON CONFLICT` ignored its target.** `ON CONFLICT(code) DO UPDATE` updated
  whichever row collided on any unique key, so a row that collided only on the
  primary key was silently upserted by that key instead of failing, and
  `ON CONFLICT DO NOTHING` swallowed every insert error, including `NOT NULL`
  and `CHECK` failures. The clause now acts on the row its target collides with
  and nothing else, matching SQLite (verified against the `sqlite3` binary):
  a collision on a different key, or a constraint other than uniqueness, is an
  error; a collision on the target wins even if the new row also collides
  elsewhere.
- **A multi-row `UPDATE` could give a unique column the same value on several
  rows.** Each row was checked against stale data. The second row now sees the
  first's new value and the statement fails.
- **UNIQUE constraints ignored an existing row whose rowid is 0.** Inserts passed
  `0` as "no row of my own" to the constraint check, so the row holding rowid 0
  was taken for the row being written and nothing could ever conflict with it
  (any `UNIQUE` column, unique index or text primary key). Inserts now use a
  dedicated sentinel.
- **Quadratic inserts into tables with a non-rowid unique key.** Column-level
  `UNIQUE` and non-integer single-column `PRIMARY KEY` constraints, and unique
  indexes against rows staged in the current transaction, were checked by
  scanning every row (32,000 inserts took over a minute). They now use runtime
  indexes maintained with the real ones, and a keyed lookup over staged rows
  (32,000 inserts take about 70 ms in a transaction and about 1 s one by one).
  The keys mirror the engine's own equality (numbers compare as numbers,
  numeric-looking text as numbers, NOCASE and RTRIM fold), so the lookup finds
  exactly the duplicates a scan would, for every collation and column type.
  `INSERT OR REPLACE` and `ON CONFLICT` find the colliding row through the same
  indexes instead of scanning the table and rebuilding every index per statement.
- **Data loss merging a branch that changed a table's primary key.** The row
  keys no longer matched, so the target's rows were deleted under one key and not
  re-inserted under the other (the table ended up empty while `Merge` reported
  rows applied). `Merge` now refuses, before changing anything, when the primary
  key or the column set differs between the branch and its target, with an error
  saying to migrate the target first. Previously an added or renamed column
  failed half way, and a dropped column was silently ignored. Index changes on a
  branch are now reported (`Result.Schema`, `Diff`) instead of being invisible;
  they are never applied by a merge.
- **Runtime crash `fatal error: found bad pointer in Go heap`.** The parser
  reuses its arena between statements but did not zero it. AST nodes are written
  into the arena through typed pointers, so each store carries a GC write
  barrier; while a collection was marking, the barrier read the stale text left
  by an earlier parse (for example `old`) as a pointer and aborted the process.
  It needed a GC cycle to overlap a parse, so it was rare (about one run in four
  of the full test suite, more often under `GOGC=10`). `arena.reset` now zeroes
  the memory it keeps.
- **AST lifetime hardening.** Parsed ASTs live in arena memory the garbage
  collector does not scan, so a tree is valid only while its parser and source
  string stay reachable. `sqlparser.ParseExpression` dropped its parser and could
  return a tree spanning several slabs; it now guarantees a single slab.
  `parseOneUnpooled` and `parseViewSelectStatement` returned an AST with nothing
  keeping the parser alive; they now return a release function that pins it,
  which every caller defers.
- **Quadratic bulk `UPDATE`.** Every updated row re-scanned the whole table to
  check unique and primary-key constraints, even when the update did not touch
  those columns. An unchanged key is now skipped (an 8,000-row update went from
  1.3 s to 28 ms, and cost is linear in rows). A new row whose `INTEGER PRIMARY
  KEY` is the rowid is checked with the rowid lookup instead of a scan, which
  makes insert-heavy trigger bodies (such as event rules) linear too.
- **Global trigger lock.** Statements on tables with triggers took a
  process-wide exclusive lock and every query took its read side, so unrelated
  databases and readers serialized behind trigger-firing writes. OLD/NEW
  bindings are now scoped to the executing state (and goroutine), the lock is
  gone, and parsed trigger programs are reused instead of re-parsed per row.
- `ORDER BY ja.id, jb.id` with two output columns named `id` sorted by the wrong
  one; a join's `ON` ignored column collations (`COLLATE NOCASE`).
- `DropBranch` removes the branches directory once its last branch is gone
  (it was left behind, one empty directory per database), including after the
  database was reopened under a different internal path.
- `Branch.Diff` / `Merge` now report a column added by `ALTER TABLE` as a schema
  change; the comparison only looked at the stored `CREATE TABLE` text, which
  `ALTER TABLE` does not rewrite.
- Updating an `INTEGER PRIMARY KEY` left the old rowid in place, so
  `WHERE id = <new value>` found nothing and the row could not be deleted.
- A subquery in the WHERE of an `UPDATE`/`DELETE` was re-evaluated after the
  statement had changed earlier rows (`DELETE ... WHERE rowid IN (SELECT ...
  LIMIT 1)` removed every matching row).
- A data race between `Exec` and concurrent readers on the connection counters.
- `INSERT ... ON CONFLICT DO UPDATE` did not fire UPDATE triggers.
- `GROUP BY <select alias>` grouped every row together when the alias named an
  expression.
- **Crash:** `LIMIT 9223372036854775807 OFFSET n` (and similar sums near the
  int64 limit) panicked the process; limit windows are now overflow-safe.
- **`IN` / `NOT IN` three-valued logic.** `x NOT IN (..., NULL)` now yields no
  rows as in SQL; the probe's collation and affinity are honoured (`1 IN ('1')`
  is false); `IN ()` is accepted; row values work: `(a, b) = (1, 2)`,
  `(a, b) IN (SELECT x, y ...)`, `(a, b) < (c, d)`.
- **`UPDATE ... FROM` never updated any row.** A primary-key fast path read the
  join condition `w.id = src.id` as a constant lookup; the same mistaken
  assumption affected equality/range pushdown for `col = other_col` in
  SELECT/UPDATE/DELETE.
- **`NOT` precedence:** `NOT a > b` parsed as `(NOT a) > b`. `!` is now accepted
  as a synonym for `NOT` (`!flag`, `!(a > 1)`, `!EXISTS (...)`).
- `GLOB`: `[!x]` negated (SQLite negates only with `^`) and an unterminated `[`
  matched literally.
- `CASE x WHEN ...` and `ORDER BY ... COLLATE NOCASE` ignored the collation;
  text such as `'1abc'` was not true in a boolean context (SQLite uses the
  numeric prefix).
- `sqlite_schema` / `sqlite_master` did not support aggregates, `GROUP BY`,
  `ORDER BY`, `LIMIT`, `DISTINCT` or aliases.
- Subqueries and CTEs inside `UPDATE ... SET` and `INSERT ... VALUES`.
- Recursive CTEs: `LIMIT -1` is unlimited and a negative `OFFSET` is zero;
  duplicate CTE names and a CTE column list that does not match its query are
  errors.
- Scripts: empty statements (`;;`, comment-only) are no-ops, `SELECT` inside an
  `Exec` script is allowed, `MaxSQLBytes` applies to the whole script, and
  `?NNN` numbered parameters are supported.
- GeoJSON: Features with `"geometry": null` and empty geometries
  (`"coordinates": []`) are accepted and stored as NULL / without a bounding
  box; numeric `name` properties; `ExportGeoJSON` refuses invalid stored JSON
  instead of emitting a broken document; radius search and distance work across
  the antimeridian; empty tables give an empty index; added
  `RefreshGeoJSONIndex` and `DropGeoJSONIndex`.
- **Placeholder numbering.** Positional `?` are now numbered by their textual
  position (assigned by the parser), so they bind correctly inside CTEs,
  derived tables (`FROM (SELECT ... ?)`, previously no arguments at all),
  `IN`/`EXISTS` subqueries, `JOIN ... ON`, select lists and short-circuited
  expressions.
- Subqueries nested inside `CASE`, `LIKE`, `BETWEEN`, function arguments,
  `JOIN ON` and recursive CTE steps failed ("unsupported expression").
- Aggregates inside `CASE` / `CAST` / `BETWEEN` ... in grouped queries were not
  computed (`CASE WHEN count(*) > 2 ...`).
- `ORDER BY` placed NULLs unsorted in grouped queries; NULLs now sort first
  ascending / last descending, honouring `NULLS FIRST|LAST`.
- `x LIKE 'a' || 'b'` parsed as `(x LIKE 'a') || 'b'`; `||` now binds tighter
  than `LIKE`/`GLOB`/`MATCH`/`REGEXP`.
- `t JOIN t u` over one CTE returned wrong or no rows.
- `WITHOUT ROWID` tables accepted a NULL primary key after the rowid-alias fix.
- In-memory extension indexes were never released when a database closed.
- The sqlite3-oracle parity tests now compare floats the way sqlite3 >= 3.46
  prints them and strip the newer `Error in Nth command line argument:` prefix,
  so they pass against current sqlite3 releases.
- **Data loss on checkpoint:** a record whose rowid has low byte `0x7B`
  (123, 379, 635, ...) was decoded as legacy JSON, making any table that
  reached rowid 123 unreadable after a checkpoint/reopen. Corrupt table pages
  are now reported as such instead of "missing checkpoint table pages".
- `INSERT ... VALUES (NULL, ...)` into an `INTEGER PRIMARY KEY` auto-assigns
  the rowid instead of failing.
- Positional `?` in a SELECT list failed on multi-row tables and shifted
  WHERE parameters.
- Scalar functions wrapping aggregates (`round(avg(x), 2)`) returned NULL.
- `INSERT ... ON CONFLICT DO UPDATE ... RETURNING` returned no row.
- `vector_distance_*` / `vector_norm` returned `float32` (broke `round()`).
- `DatabaseSize()` failed on an open `.cq` database.
- `database/sql` driver rejected `:name` arguments on prepared statements.
- `AND` / `OR` now short-circuit like SQLite.
- The generic SELECT path no longer clones every row map for the first table
  (about 2x faster).

### Changed (former known limitations, now fixed)
- **Replicated database (`cluster`, `cluster/raft`).** A dependency-free Raft
  implementation (pre-vote, log replication, commit by majority, snapshots and
  compaction, linearizable reads, fault-injecting in-memory network) and
  `cluster.Node`, which replicates SQL statements: every node executes the same
  statements in the same order against its own cqlite database, the applied
  index is committed with each statement (a restart cannot repeat one), logs
  live in a cqlite database (`DBStorage`) and nodes talk over HTTP
  (`HTTPTransport`, `RaftHandler`). Non-deterministic statements (`random()`,
  `now()`, `uuid()`, `date('now')`) are refused. Tested with partitions,
  crashes, restarts, snapshot catch-up and a chaos run (thousands of writes,
  none lost). Membership is fixed at start-up. Example `examples/cluster`.
- **Engine performance** (see `BENCHMARKS.md`): hash joins (a 1,000 × 1,000
  join 1.5 s → 5 ms), `UPDATE ... SET v = ? WHERE id = ?` no longer scans the
  table (9.7 ms → 0.19 ms), equality conjuncts inside `AND` use indexes, OLD/NEW
  in triggers count as constants, and uncorrelated subqueries run once per
  statement (a 7 s update → 3 ms).
- **Benchmarks** for every feature and change: `BENCHMARKS.md`, `make
  bench-modern`, `make bench-compare` (A/B against a git ref). They led to:
  consumer-group claims without a join (about 170× faster), sync reading the
  destination log once per batch (10–20× faster), a cheaper exact
  polygon-distance pass (4–5× faster than the first version), removal of a
  racy primary-key cache, and `Options.NonAtomicScripts` (scripts of two or
  more writes are atomic by default, about 5× the cost of the old
  statement-by-statement run).
- **HTTP API** exposes the modern layer: `/events/*` (emit, poll, ack, nack,
  dead letters), `/log`, `/log/cursor`, `/sync/push`, `/sync/cursor`, `/asof`,
  `/history`, `/workflows/*`, `/jobs`, `/advisor`, and under `/admin/*` (needs
  `AdminToken`, `cqlited --admin-token`) change logs, history, policies,
  masks, jobs, views and branches (create, query, exec, diff, merge, drop).
  `SessionResolver` maps each request to a policy session.
- **Branches are file-level copy-on-write.** Segment files are write-once, so
  a branch (and its merge base) hard-links them instead of copying the data.
- **Policies can be enforced on plain handles**: `Options.EnforcePolicies` /
  `SetEnforcePolicies`; `Trusted(ctx)` opts trusted code out;
  `ErrProtectedTable`.
- **Index advisor can act**: `AutoIndexOnce` / `EnableAutoIndexing` create the
  most valuable missing indexes within caps (`MaxIndexes`, `MaxPerPass`) and
  retire the `cq_auto_*` indexes nothing wants any more.
- **Consumer groups work across handles and processes**: claims are
  compare-and-set statements on the delivery row.
- **Column merge strategies for sync**: `SetMergeStrategy` with `counter`
  (concurrent increments/decrements all count), `max`, `min`, `set` (union).
- **Tables without a primary key** work with history (rows identified by
  content), branch merge and sync (rows treated as a multiset).
- **Live queries on a single table are incremental** (filter + projection,
  expressions allowed): cost is proportional to the changes, not the result.
- **Ambiguous columns are an error.** An unqualified name present in two joined
  sources (`SELECT n FROM t t1, t t2`) now fails with `ambiguous column name: n`
  as in SQLite. USING / NATURAL columns, select-list aliases in ORDER BY /
  GROUP BY / HAVING and qualified names are unaffected. The check is static and
  only reports collisions it can prove (it skips derived tables and
  table-valued functions), so it can miss an ambiguity but never invents one.
- **Unknown functions are reported up front**, even in a branch that never runs
  (`0 AND no_such_fn(1)` -> `no such function: no_such_fn`). CREATE statements
  are not checked, so a view or trigger may name a function registered later.
- **Recursive CTEs honour an outer LIMIT.** `WITH RECURSIVE r(n) AS (SELECT 1
  UNION ALL SELECT n+1 FROM r) SELECT n FROM r [WHERE ...] LIMIT 10` generates
  only as many rows as needed (the budget grows until the LIMIT is met, up to
  `SetMaxRecursiveCTERows`). This applies when the outer query reads that one
  CTE with no ORDER BY, aggregate, DISTINCT, join or subquery; otherwise the
  CTE still needs its own termination condition.
- **Multi-statement scripts are atomic.** A script of plain data/DDL statements
  runs in one transaction (or behind a savepoint inside `BEGIN` / a `Tx`): if a
  statement fails, none of the earlier ones stays applied. Scripts that manage
  their own transaction, or run PRAGMA / ATTACH / VACUUM, keep the
  statement-by-statement behaviour of `sqlite3_exec`.
- **Distances to polygon edges are exact** (sphere, any latitude, any edge
  length) instead of approximate near the poles. Edges are straight in
  longitude/latitude as RFC 7946 defines them.

### Known limitations
- Geometry: `geo_within` is exact for simple shapes and polygons with holes
  but does not repair invalid (self-intersecting) polygons. A ring that
  encircles a pole cannot be cut at the antimeridian and is stored as given.
  A point exactly on longitude +-180 is treated as inside a cut polygon when it
  is inside on either side.
- Not implemented (out of scope for an embedded single-process engine, or
  future work): distributed consensus, sharding, multi-region replication,
  WebAssembly extensions, graph `MATCH` queries, columnar/LSM/tiered storage,
  GraphQL/gRPC endpoints, CRDT *text* types, resource-group quotas, Parquet and
  Arrow, and new SQL syntax (`SUBSCRIBE`, `AS OF`, `CREATE BRANCH`, `CREATE
  POLICY` are Go APIs, mirrored over HTTP).
- Live queries over joins, aggregates, DISTINCT, LIMIT, subqueries, views and
  CTEs are maintained by re-running the query per relevant commit batch, so
  they suit result sets of up to thousands of rows; only single-table
  filter/projection queries are maintained row by row (`LiveQuery.Incremental`).
  Live queries are not durable and have no per-user authorization beyond the
  database's own.
- Branches hard-link the write-once checkpoint segment files, so creating one
  costs time proportional to the number of files plus the catalog and
  write-ahead log, not to the data; a filesystem without hard links falls back
  to copying. A changed table writes new segments in its own directory;
  unchanged ones stay shared.
- Counter and set merge strategies count each change once per peer, so peers
  must form a tree (clients around a server, or a chain), not a mesh with two
  routes between peers. Text columns still merge last-writer-wins.
- With `EnforcePolicies`, a statement is blocked by the names it mentions (a
  column named like a protected table is blocked too), and the change log and
  history of protected tables are unreadable without a trusted context.
  Administrative functions on protected tables (history seeding, import,
  materialized views, branches, backup) need `Trusted(ctx)`. Without it, `DB`
  handles are trusted and only a `Session` enforces policies.
- Automatic indexing only creates and retires indexes it named `cq_auto_*`.
- GeoJSON indexes are in-memory snapshots; call `RefreshGeoJSONIndex` after the
  table changes. `ImportGeoJSON` reads the whole document into memory
  (`MaxBytes`, default 512 MiB).
- The generic SELECT executor (anything beyond simple column predicates)
  costs about 1.5 us per row, so a plain `WHERE geo_contains(...)` over a few
  hundred large geometries takes about a millisecond; narrow with the bbox
  columns in a CTE first, or use the in-memory index (see
  `examples/geojson_nepal`).
- The SQL R-tree virtual table is not index-accelerated.

## 2.2.0 — 2026-12-20

SQL correctness and data-types release, driven by an oracle audit: 111
cases run against both cQlite and sqlite3 3.45.1. The first audit passed
44/103 and found wrong-result bugs; this release fixes them and passes
107/111 (remaining 4 are deliberate divergences below and blob-printing
differences in the harness). Regression tests: `sql_robustness_test.go`.

### Fixed wrong results
- Joins: LEFT/RIGHT/FULL outer joins, USING, NATURAL, self-joins
  (previously inner/cross-join-like wrong rows).
- Aggregates: FILTER, DISTINCT and ORDER BY inside aggregate calls were
  ignored or unparseable; HAVING can reference output aliases; group keys
  are type-safe.
- Expressions: three-valued NULL logic, comparisons return 1/0/NULL,
  simple CASE, SQLite CAST semantics, `NULL || 'x'` is NULL, IS [NOT]
  DISTINCT FROM, COLLATE, GLOB, bitwise/shift operators, unary `~`,
  column collation + comparison affinity in WHERE.
- Correlated scalar/EXISTS/IN subqueries evaluate per outer row.
- Generated columns compute on write; UNIQUE allows multiple NULLs;
  upsert `DO UPDATE ... WHERE` is honored; `changes()`,
  `total_changes()`, `last_insert_rowid()` work; date/time rounding and
  `datetime(0, 'unixepoch')` fixed.

### SQL surface added
- Subquery, VALUES and table-valued functions in FROM: `json_each`,
  `json_tree`, `generate_series`, `pragma_table_info/xinfo`,
  `pragma_index_list/info/xinfo`, `pragma_foreign_key_list`,
  `pragma_function_list`, `pragma_module_list`, `pragma_list`,
  `pragma_database_list`, `pragma_compile_options`; `sqlite_master`.
- `UPDATE ... FROM`, CTE `MATERIALIZED`/`NOT MATERIALIZED`,
  INSERT/UPDATE/DELETE `RETURNING` through `DB.Query`, rtree virtual
  table (`rtree`, `rtree_i32`, `rtree_geopoly`), WITHOUT ROWID,
  AUTOINCREMENT, typeless and multi-word type names, `[bracket]`
  identifiers, keywords as column names, hex integer literals,
  double-quoted string fallback.

### Data types
- Any declared type name is accepted with SQLite affinity. Extended
  types additionally validate and canonicalize on write: BOOLEAN/BOOL
  (stored 0/1), UUID (canonical lowercase), JSONB (validated JSON),
  VECTOR(n)/EMBEDDING (dimension-checked), ARRAY / `type[]`, DATE/TIME/
  DATETIME/TIMESTAMP (validated ISO text), ENUM/SET (member check),
  INET/CIDR/IP, POINT/GEOMETRY/GEOGRAPHY, DECIMAL/NUMERIC/MONEY in
  STRICT tables (exact canonical decimal text), SERIAL/BIGSERIAL
  (auto-incrementing integer PK).

### Deliberate divergences from SQLite
- `sqlite_version()` returns the cQlite version, not a SQLite version.
- STRICT tables accept the extended types above (SQLite rejects e.g.
  BOOLEAN in STRICT).
- `json_each`/`json_tree` object keys are sorted, not document order.
- VIRTUAL generated columns are materialized on write like STORED.
- No `sqlite_sequence` table; AUTOINCREMENT monotonicity comes from the
  persisted next-rowid counter.

## 2.1.0 — 2026-12-20

Performance release targeting the four workloads where v2.0.0 trailed
SQLite (insert-in-tx, point lookup, batch insert, large payload).

### Storage & checkpointing
- Segment checkpointing: a checkpoint writes only rows changed since the
  previous checkpoint as a delta segment (tombstones for deletes);
  segments merge on load and compact to a single base after 8 segments
  or when most of a table changed. Checkpoint cost is now O(changed
  rows), not O(table).
- Exact write-set tracking through the WAL encoder, pending-insert
  transactions and the simple-plan fast path: commits no longer diff the
  whole state to find changed rows, and pending-only commits skip the
  before-state clone entirely.
- Streaming record writer: checkpoint/compaction writes pages in batched
  writes without materializing the whole record stream.
- Auto-checkpoint default raised 4 MiB -> 16 MiB WAL; retained/archived
  WAL segments are stream-copied (copy_file_range), not loaded in memory.
- synchronous=OFF now skips fsync everywhere, including checkpoint
  segment and marker writes (previously only the WAL honored it).

### Read path
- Clean-checkpoint marker is a double-buffered fixed-size file updated
  in place and mmap'd by readers: cross-process freshness check is one
  WAL fstat, no file open/read per query. Legacy markers still parse.
- Statement validation, simple-plan and integer-PK lookups are cached;
  maintenance-pragma and statement-kind checks no longer lowercase the
  whole query; JSON column validation no longer copies the document.

### CDC
- Simple-plan autocommit insert/update/delete now emit CDC events
  (previously only generic-path commits did).

## 2.0.0 — 2026-12-20

Storage, durability and modern-feature overhaul. Existing v1 databases open
in place (legacy row/page codecs remain readable); new checkpoints use the
packed v2 formats.

### Storage & durability
- Delta WAL: commits write only changed rows (catalog/pragmas when changed),
  replacing whole-state WAL records for non-simple commits.
- WAL truncation after checkpoint with one retained previous segment;
  recovery rebuilds from retained segments when checkpoint metadata or
  table files are missing/corrupt.
- Incremental checkpoint: only dirty tables/indexes are rewritten;
  generation cleanup keeps current + one previous generation for
  concurrent readers.
- Packed record pages (v2): many records per page instead of one record
  per 4 KiB page. Row codec v2 with stable column IDs (schema evolution
  safe) and strict decode errors instead of silent JSON fallback.
- Database header (`db.meta.json`): format version, UUID, page size,
  encryption parameters; incompatible opens fail loudly.
- Auto-checkpoint by WAL bytes (default 4 MiB); `PRAGMA wal_checkpoint`,
  real `VACUUM`, `ANALYZE` with persisted statistics, `REINDEX`,
  `integrity_check`/`quick_check`/`foreign_key_check` that verify pages,
  row codecs, unique indexes and foreign keys.
- Options are validated at Open; previously silent no-op pragmas/options
  (`journal_mode`, `synchronous`, `page_size`, `cache_size`,
  `application_id`, `auto_vacuum`, `wal_autocheckpoint`, `busy_timeout`,
  `secure_delete`, `recursive_triggers`, `encoding`, `compile_options`)
  are wired or rejected with an error.

### Security & data protection
- AES-256-GCM encryption at rest (passphrase via PBKDF2-HMAC-SHA256 600k
  iterations, or raw 32-byte key), wrong-key detection, `Rekey`.
- Optional flate compression of WAL/page payloads.
- Read-only databases and transactions; SQL/parameter/result limits;
  query timeout; authorizer hook and table-level `RBACAuthorizer`.
- Hash-chained audit log (`NewFileAuditLogger`, `VerifyAuditLog`).
- Change data capture subscriptions with drop counting.
- Verified backup/restore, SQL dump/load, WAL archiving and
  point-in-time restore to a transaction id.
- `random()`/`randomblob()` now use crypto/rand.
- Single-file archive unpack hardening (entry/size/ratio limits);
  atomic pack via temp file + fsync + rename.

### Modern SQL & APIs
- Functions: `uuid()`, `uuid_valid()`, exact `decimal_*`, `sha256_hex()`,
  `mask_email()`, `mask_phone()`, `vector_distance_*`, `vector_dims()`,
  `vector_norm()`, `haversine_m()`, `geo_distance_km()`.
- `RegisterFunction` for user-defined scalar functions.
- HNSW vector index and R-tree geo index APIs; bloom filter package.
- Prepared statements with syntax validation and `NumInput`;
  `QueryEach` row streaming callback.
- Pure-Go SQLite 3 file import (`ImportSQLiteFile`).
- database/sql driver: DSN URI (`file:path?mode=ro&_pragma=...&
  busy_timeout=...&synchronous=...&passphrase=...`), read-only
  transactions, `Ping`, session reset, prepared `NumInput`.

### Protocols & tools
- Native binary wire protocol with pipelined client (`server/binaryproto`).
- PostgreSQL wire subset for psql simple-query flow (`server/postgres`).
- HTTP/JSON API (`server/httpapi`). Token auth + TLS on all three.
- `cmd/cqlited` serves binary/postgres/http; the old MySQL listening stub
  was removed rather than shipped claiming support.
- CLI: `-readonly`, `-version`, `-cmd`, `.help`, `.dump`, `.backup`,
  `.import-sqlite`, `.stats`, `.integrity`, `.mode json`.
- README, LICENSE, CI workflow, Makefile test/race/bench targets.
- Go directive lowered to 1.24; unused external sqlparser dependency
  removed — the module is now zero-dependency.

## 1.x

Initial engine: SQLite-compatible SQL surface (CTEs, window functions,
triggers, views, ATTACH, FTS5, JSON, upsert/RETURNING, STRICT), snapshot
storage, CRC WAL, database/sql driver, CLI and VS Code bridge.
