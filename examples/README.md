# cQlite examples

Runnable Go programs for the embedded engine and its `database/sql` driver.
Each one tells a small, realistic story (a shop, a bank, a support desk), prints
what happens, **checks its own results and exits non-zero if something is
wrong**. Every file starts with a header comment saying what it shows, how to run
it and what to expect.

Run any of them from the repository root with Go 1.26 or newer:

```sh
go run ./examples/quickstart
```

`go test ./examples/` builds and runs all of them (about a minute) and checks
that every example is documented here. `go test -short ./examples/` skips them.

All examples use private temporary databases, so they can be rerun without
cleanup. Exceptions: `complex_queries` stores its demo files in
`examples/complex_queries/data/`, and `geojson_nepal` downloads data the first
time (set `CQLITE_EXAMPLES_NETWORK=1` to include it in the test).

## Where to start

| If you want to... | Read |
|---|---|
| open a database and run your first queries | `quickstart`, then `transactions` |
| relationships without JOINs (Sambandha) | `sambandha_complete`, `sambandha_checkout`, `sambandha_support`, `sambandha_traceability`; every query form incl. CTEs: `sambandha_queries`; GROUP BY and analytics: `sambandha_analytics`; erase personal data for good: `sambandha_privacy`; put contracts on existing SQL tables: `sambandha_legacy_sql`; reach a server over TCP and HTTP: `sambandha_remote` |
| use it through `database/sql`, ORMs or `sqlx` | `database_sql` |
| understand types and parameter binding | `data_types` |
| query JSON documents and search blobs in SQL | `json_documents` |
| know what is safe under concurrency | `concurrency`, `inventory` |
| react to changes (events, queues, feeds) | `events`, `cdc`, `job_queue`, `live` |
| sign users in with a second factor and apply one allow/deny policy to files, keys and records, with a verifiable audit log | `saas_identity` |
| sessions, leaderboards, rate limits and locks on the embedded key-value store | `session_and_leaderboard` |
| run a large database in a small container (memory limit, persisted indexes) | `bounded_memory` |
| run an S3-style object store with metadata SQL, clustering, HA, an edge cache, WebDAV/FTP and platform services | `storage`, `storage_metadata`, `storage_cluster`, `storage_ha`, `storage_edge`, `storage_filesystem`, `storage_s3`, `storage_platform` |
| keep rules in the database | `ledger`, `rls`, `sql_features` |
| load data safely and repeatedly | `upsert_import` |
| work with time (history, metrics, retention) | `temporal`, `metrics_retention`, `views_jobs` |
| try changes safely before they go live | `branching`, `branch_environments` |
| sync devices or replicate | `sync`, `cluster`, `masterslave`, `cascadingreplica` |
| spread data over several databases | `sharding` |
| run across regions | `multiregion` |
| graph queries (Cypher MATCH) | `graph` |
| write-heavy key-value or analytics storage | `lsm_columnar` |
| run it as a server | `servers`, `http_modern` |
| secure, back up and recover | `security`, `durability`, `modern` |
| move off SQLite | `migration` |

## The examples

### Basics

- **quickstart** (`go run ./examples/quickstart`): a customer directory in one
  file. Schema with constraints, positional and named parameters, JSON profiles
  queried and updated in SQL, a duplicate rejected by `UNIQUE`, then close and
  reopen to show the data persisted.
- **transactions** (`go run ./examples/transactions`): moving money between two
  accounts. A committed transfer, an overdraft refused by a `CHECK` and rolled
  back, an abandoned transaction, and a savepoint that undoes only part of one.
- **data_types** (`go run ./examples/data_types`): sensor readings. The Go type
  that comes back for each stored kind of value (integers, floats, booleans as
  0/1, blobs, timestamps, JSON, NULL) and binding a whole struct as columns.
- **json_documents** (`go run ./examples/json_documents`): support tickets with
  JSON payloads and binary attachments. `->` and `->>`, paths and negative array
  positions, `json_each` over a column (joined and left-joined back to its row),
  `json_group_array`, `LIKE`/`GLOB` on blobs, object members in document order,
  JSONB (`jsonb()`, `jsonb_set()`), and the JSON column type rejecting invalid
  text.
- **database_sql** (`go run ./examples/database_sql`): a notes repository over
  the standard library: prepared statements, `sql.Named`, a transaction,
  `sql.NullString`, `sql.ErrNoRows` and a connection pool with concurrent readers.
- **sql_features** (`go run ./examples/sql_features`): sales analytics in single
  statements: CTEs, `RANK`, running totals with `SUM() OVER`, `LAG`, `GROUP BY`
  column positions, JSON, an audit trigger, an upsert counter and full-text search.
- **complex_queries** (`go run ./examples/complex_queries`): order-management
  reporting through both the embedded API and `database/sql`: joins, aggregates,
  subqueries, views, indexes, `EXPLAIN QUERY PLAN` and struct/map row binding.
- **extensibility** (`go run ./examples/extensibility`): your own SQL functions,
  typed STRICT columns (UUID, DECIMAL, JSONB), generated columns, upsert with
  `RETURNING`, streaming with `QueryEach`, window functions, FTS5 and savepoints.

### Sambandha: relationship-first workflows

These programs use `sambandha.Open`, `Exec` and `Query` directly. Sambandha's
contract language and result maps differ from the SQL API shown below.
The focused examples bind `:name` parameters using maps, structs and slices of
binding sources, without `cqlite.Named` wrappers.
Run them from the repository root; no external services or downloads are needed.

- **sambandha_complete** (`go run ./examples/sambandha_complete`): the broad API
  tour: declarations, nested inserts, path queries, ownership, shared data,
  history, adoption of existing cQlite tables and compaction.
- **sambandha_checkout** (`go run ./examples/sambandha_checkout`): a tea shop
  accepts an order and retries the same delivery with per-insert idempotency
  keys. Checks one order and one item remain, sums an exact decimal total,
  rejects an unknown product and verifies the failed transaction left no order.
  This sequential example does not implement stock reservation or payment processing.
- **sambandha_support** (`go run ./examples/sambandha_support`): a support desk
  reassigns and resolves a ticket, checks its earlier owner and status using
  `AS OF`, then closes and reopens a temporary file to verify current and
  historical answers persist. Ticket lookup uses its natural-key number.
- **sambandha_traceability** (`go run ./examples/sambandha_traceability`): trace
  a recalled supplier lot through shipments to affected stores, deduplicate
  the contact list, total units per store, exclude an unaffected lot and verify
  reference contracts prevent deletion of a lot still used by shipments. Uses
  `ExecBatch` with a slice of shipment structs and `QueryBatch` with lot filters.

- **sambandha_analytics** (`go run ./examples/sambandha_analytics`): sales analytics
  for a six-store pharmacy chain, 240 sales loaded with one `ExecBatch` from a typed
  slice. Revenue per store, per category and per region with `SUM`/`COUNT`/`AVG`/`MIN`/`MAX`,
  two stores in one city grouping into one group by value, `WHERE` and `HAVING` with named
  parameters, top-N with `ORDER BY` an aggregate and `LIMIT`/`OFFSET` parameters, exact
  decimal totals, and `QueryBatch` with struct and scalar records. Every figure is checked
  against a total computed independently in Go.
- **sambandha_queries** (`go run ./examples/sambandha_queries`): a cookbook of every query
  form on a company directory: filters (`BETWEEN`, `LIKE`, `IN` with a bound slice, `NOT IN`),
  paths up and down links and in reverse, `DISTINCT`, `EXISTS`, nested shapes, multi-key
  `ORDER BY`, aggregates with `GROUP BY`/`HAVING`, computed columns, `UNION`/`INTERSECT`/`EXCEPT`,
  `IN (SELECT ...)` and scalar subqueries, `WITH` (chained, with a column list),
  `WITH RECURSIVE` down and up a reporting chain, `AS OF`, `EXPLAIN`, `UPDATE ... RETURNING`,
  and batches of structs, positional lists and scalars. Each answer is checked against a
  value computed in Go from the same data.

- **sambandha_privacy** (`go run ./examples/sambandha_privacy`): a shop erases two customers
  for good. A plain `DELETE` still leaves the old values readable `AS OF` an earlier
  transaction; `EXPLAIN PURGE` previews the effect; one `PURGE ... WHERE email IN (:emails)`
  removes the customers, their owned addresses and their orders; the example then reads the
  log file back from disk to prove none of their emails, names, phones, streets or order
  numbers remain, that the statements which carried them are redacted, that `Verify` still
  passes, that the anonymous sales ledger is untouched, and that a reopened database agrees.
- **sambandha_legacy_sql** (`go run ./examples/sambandha_legacy_sql`): a billing database of
  three plain SQL tables gets contracts with `ADOPT TABLE`, without moving the tables or changing
  the old code. Path queries, `GROUP BY` and a CTE read the tables with no JOIN; legacy
  `INSERT`/`UPDATE` go through `ExecSQL` bound from structs and maps; eight
  bad statements (a missing customer, a restricted delete, a duplicate key, an unknown
  column, `OR 1 = 1`, a second statement) are refused with no row changed; direct SQL against
  the tables is refused; and `RELEASE` hands a table back.
- **sambandha_remote** (`go run ./examples/sambandha_remote`): a warehouse server started
  in-process (what `cqlited -sambandha ... -protocols binary,http` does) and a client
  connected over both TCP and HTTP: SQL with named and positional parameters, a Sambandha
  model, a `WITH` query and a `UNION ... ORDER BY ... LIMIT` over the wire, an atomic script
  that rolls back, `BEGIN` refused on a shared connection, an adopted table written through
  its contracts, a wrong token refused, a server without Sambandha saying so, and 40
  concurrent calls on one connection.

The focused workflows check every displayed query result and clean up
their databases. Validate the Sambandha programs with:

```sh
go test ./examples -run 'TestExamplesRun/sambandha_|TestExamplesAreDocumented' -count=1
```

### Correctness under concurrency

- **concurrency** (`go run ./examples/concurrency`): a box office where four
  buyers race for 200 seats, each seat sold exactly once, with readers that never
  see the count go backwards, and context cancellation and deadlines.
- **inventory** (`go run ./examples/inventory`): a flash sale that must never
  oversell. 120 shoppers against 40 pairs, handled two ways: one atomic
  conditional `UPDATE`, and read-decide-write with retry on `ErrConflict`. The
  books are checked afterwards.
- **masterslave** (`go run ./examples/masterslave`): a primary with two read
  replicas, log shipping, witness-fenced automatic failover, and recovery of a
  returning primary as a replica.
- **upsert_import** (`go run ./examples/upsert_import`): a nightly supplier feed
  imported idempotently with `ON CONFLICT DO UPDATE ... WHERE`, counting only
  real changes, logging price changes with a trigger, discontinuing dropped
  products, and why `INSERT OR REPLACE` loses history.
- **ledger** (`go run ./examples/ledger`): double-entry bookkeeping whose rules
  live in triggers: journals post only when balanced, posted entries are
  immutable, a failed post rolls back, mistakes are fixed by reversal.

### Reacting to change

- **events** (`go run ./examples/events`): a shop's order lifecycle. Event rules
  (`EmitOn`) turn inserts and status changes into `order.created`,
  `order.paid` (with the changed columns), `fraud.review` and `order.cancelled`
  inside the checkout transaction; a rolled-back checkout emits nothing and
  `card_token` never leaves the table. Consumer groups, dead letters and a
  signed, retried webhook follow.
- **cdc** (`go run ./examples/cdc`): a live feed of order changes with before and
  after images, delivered without ever blocking writers.
- **changelog** (`go run ./examples/changelog`): a bank's audit trail: before and
  after images including deletes, a search indexer that crashes mid-batch and
  resumes at-least-once after a restart, independent cursors, trimming.
- **job_queue** (`go run ./examples/job_queue`): a durable work queue for image
  thumbnails: workers `Poll` and `Ack`; a worker that crashes mid-job loses
  nothing (the visibility timeout hands the job to another); a corrupt file fails
  three times and lands in the dead-letter list, then succeeds after an operator
  retry; a delayed job waits for its time.
- **live** (`go run ./examples/live`): a support desk's "urgent, unassigned"
  wallboard that updates itself as tickets arrive, are assigned and resolved.
- **workflow** (`go run ./examples/workflow`): an order-fulfilment saga with
  retries, idempotency keys and compensation (release the stock when the charge
  fails for good), resumable after a crash.
- **views_jobs** (`go run ./examples/views_jobs`): a sales dashboard kept up to
  date incrementally (aggregate and materialized views) plus a scheduled archive
  job.
- **metrics_retention** (`go run ./examples/metrics_retention`): API latency
  samples every minute for three simulated hours. A scheduled job rolls finished
  five-minute buckets up with an idempotent upsert and another deletes raw
  samples older than an hour, so the rollup keeps full history while raw data
  stays bounded.

### Time, branches and sync

- **temporal** (`go run ./examples/temporal`): subscription prices as of any date,
  full version history and restoring a mistyped price.
- **branching** (`go run ./examples/branching`): rehearse a Black Friday sale on
  a branch, see its impact and diff, merge column by column (only a column both
  sides changed is a conflict; `MergeRows` is the strict whole-row variant), then
  rehearse a schema migration and promote it to live with
  `MergeOptions{ApplySchema: true}`.
- **branch_environments** (`go run ./examples/branch_environments`): branches as
  long-lived environments: a month-end snapshot that stays put while live trades,
  a sales demo scrubbed of real customers, a QA copy carrying next week's
  migration. They have lifetimes (`BranchOptions{TTL}`), are extended or swept
  (`ExtendBranch`, `ExpireBranches`, `RunBranchJanitor`), reopened by name after a
  restart, and a job inside the demo ages out old data. It also shows that a
  branch keeps its pre-scrub base on disk, so hand out the export, not the branch.
- **sync** (`go run ./examples/sync`): technicians' phone and laptop edit offline
  and sync through the office server (last writer wins per row, inserts merge); a
  read replica feeds the reports.
- **cluster** (`go run ./examples/cluster`): three nodes replicate through Raft.
  Writes are acknowledged by a majority, the leader is killed, a new one takes
  over and nothing acknowledged is lost.
- **masterslave** (`go run ./examples/masterslave`): one primary and two read
  replicas (package `replica`), fenced by a tiny 3-node witness group instead of
  making every replica a Raft voter. Shows per-replica lag, the primary crashing,
  automatic promotion of the most caught-up replica with every acknowledged write
  intact, and the old primary rejoining to find itself fenced into a replica.
- **cascadingreplica** (`go run ./examples/cascadingreplica`): a two-tier
  topology where a region's hub replica re-streams what it receives to its
  own local readers (bounding the primary's fan-out), alongside a delayed
  replica that holds every write back for a second (`Config.ApplyDelay`)
  before applying it, giving an operator a window to catch a mistake before
  it replicates there too.
- **sharding** (`go run ./examples/sharding`): customers and orders spread over
  three shards by key, routed and merged queries, an atomic two-shard transfer,
  and a fourth shard added online.
- **multiregion** (`go run ./examples/multiregion`): a group with one replica per
  region (simulated latency): leader placement, strong/nearest/bounded reads, a
  region cut off and regained, and users partitioned by region.
- **graph** (`go run ./examples/graph`): people, firms and who knows whom,
  queried with Cypher MATCH (paths, variable length, aggregation) compiled to SQL.
- **lsm_columnar** (`go run ./examples/lsm_columnar`): an LSM store absorbing
  overwrites (snapshots, recovery, compaction) and a column store answering
  analytics with zone-map pruning, checked against the SQL database.

### Search

- **search_advisor** (`go run ./examples/search_advisor`): hybrid keyword + vector
  product search, typo tolerance, time buckets, an index recommended from real
  traffic and a result cache invalidated by writes.
- **vector_geo** (`go run ./examples/vector_geo`): a travel recommender:
  similarity search (exact and HNSW) and nearest/within-radius queries (R-tree).
- **geojson_nepal** (`go run ./examples/geojson_nepal`): real administrative
  boundaries stored and queried: which region contains a point, largest
  districts, nearest municipalities, lossless round trip, R-tree speed-up.
  Downloads its data on first run.

### Security, serving, durability

- **rls** (`go run ./examples/rls`): a multi-tenant invoicing SaaS: tenant
  isolation, a finance role, e-mail masking and confined writes.
- **security** (`go run ./examples/security`): a vault: encryption at rest, a
  refused wrong passphrase, key rotation, read-only handles, RBAC with masking,
  resource limits and a tamper-evident audit log.
- **servers** (`go run ./examples/servers`): one database behind HTTP JSON, a
  binary protocol and the PostgreSQL wire protocol, each with token auth.
- **http_modern** (`go run ./examples/http_modern`): row-level security, an event
  queue, as-of queries, branches and change-log push, all over HTTP.
- **durability** (`go run ./examples/durability`): a disaster-recovery drill:
  checkpoint, verified backup and restore, point-in-time recovery after an
  accidental `DELETE`, dump and load, vacuum and integrity check.
- **modern** (`go run ./examples/modern`): a one-screen tour: encryption and
  compression, change feed, audit log, vectors, geo and backup.

### Identity and key-value

- **saas_identity** (`go run ./examples/saas_identity`): one account signs in
  with a password and a one-time code; the same allow/deny policy governs its
  files, sessions and records; refusals and logins are verified in the audit
  chain.
- **session_and_leaderboard** (`go run ./examples/session_and_leaderboard`):
  expiring sessions, a live leaderboard, a request limit and a fenced lock on
  the embedded key-value store.

- **bounded_memory** (`go run ./examples/bounded_memory`): a 120,000-ticket
  support archive opened with and without `Options.MemoryLimit`. Identical
  answers, a smaller heap, indexes persisted by the first query and attached on
  the next open, a damaged index file ignored and repaired,
  `CQLITE_DISABLE_INDEX_SIDECAR=1`, and the GC target restored by `Close`. For
  numbers at millions of rows see `docs/P9_DESIGN.md` and `benchmark/openscale`.

### Storage platform

- **storage** (`go run ./examples/storage`): Storage platform end to end: dedup and compression, SQL over metadata, ranges, multipart, versioning, key-value and queue.
- **storage_cluster** (`go run ./examples/storage_cluster`): Erasure-coded chunk cluster (6 nodes, 4+2): reads survive two dead nodes, repair restores redundancy, and an object store runs on it.
- **storage_edge** (`go run ./examples/storage_edge`): Edge cache in front of an S3 bucket: MISS then HIT, ranges, ETag revalidation, and stale-until-max-age by design.
- **storage_filesystem** (`go run ./examples/storage_filesystem`): One bucket as a filesystem: WebDAV, signed share links and FTP over the same data.
- **storage_ha** (`go run ./examples/storage_ha`): Metadata high availability: a leader ships a sequenced change log to a read-only follower, which is then promoted.
- **storage_metadata** (`go run ./examples/storage_metadata`): The metadata service: SQL over objects, tags, versioning and delete markers, lifecycle expiry, GC, scrub and events.
- **storage_s3** (`go run ./examples/storage_s3`): S3-compatible API over raw HTTP with SigV4: buckets, objects, ranges, multipart, presigned URLs and refused unsigned requests.
- **storage_platform** (`go run ./examples/storage_platform`): Platform services: key-value with TTL, queue, cache, encrypted secrets and website hosting, over Go and HTTP.

### Governance and custody

- **records_retention** (`go run ./examples/records_retention`): contracts
  locked for seven years and on legal hold; a clean-up schedule that respects
  holds.
- **patient_privacy** (`go run ./examples/patient_privacy`): classification,
  role and residency rules, consent, and erasure by destroying a subject's key.
- **evidence_custody** (`go run ./examples/evidence_custody`): a sealed item,
  a signed export, a custody ledger and a split master key.

- **case_file_search** (`go run ./examples/case_file_search`): a folder of
  documents imported into a searchable graph of passages and the people,
  organizations and references they mention.

### Migration

- **migration** (`go run ./examples/migration`): import a real SQLite 3 file and
  export portable SQL (needs the `sqlite3` tool to build the sample file).

## Basic API

The embedded API accepts a context and variadic bind arguments:

```go
db, err := cqlite.Open("app.cq", cqlite.Options{})
if err != nil { return err }
defer db.Close()

_, err = db.Exec(ctx, `INSERT INTO users(name) VALUES (:name)`,
    map[string]any{"name": "Ada"})
if err != nil { return err }
rows, err := db.Query(ctx, `SELECT id, name FROM users WHERE id = ?`, 1)
```

Use `?` for positional arguments and `:name`, `@name`, or `$name` for named
arguments. The embedded API accepts maps and structs (and `cqlite.Named` for a single value). The
`database/sql` driver accepts the standard `sql.Named` arguments.

## Durability and file layout

`cqlite.Open(path, cqlite.Options{})` uses FULL synchronization by default.
Choose `SyncNormal` or `SyncOff` only when their durability/performance tradeoff
fits the application. `:memory:` and an empty path create private temporary
databases that are removed on close. File-backed databases recover committed
changes from the write-ahead log; call `Checkpoint(ctx)` to checkpoint WAL data.

## Errors and contexts

Check every returned error, including `Close`, `Commit`, and `Rollback` errors.
Pass a deadline or cancellable context to operations that may wait on another
writer. `Options.BusyTimeout` can bound waiting for a writer in another process;
the operation context can cancel that wait sooner.

The engine implements a substantial SQLite-compatible SQL subset. Consult
[`../Tasks.md`](../Tasks.md) for known compatibility boundaries and unsupported
features; SQLite file-format compatibility is not a goal.
