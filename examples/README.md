# cQlite examples

Runnable Go examples for the embedded engine and its `database/sql` driver.
Run commands from the repository root with Go 1.26 or newer:

```sh
go run ./examples/quickstart
go run ./examples/transactions
go run ./examples/data_types
go run ./examples/database_sql
go run ./examples/concurrency
go run ./examples/sql_features
go run ./examples/complex_queries
go run ./examples/modern
go run ./examples/security
go run ./examples/durability
go run ./examples/cdc
go run ./examples/vector_geo
go run ./examples/extensibility
go run ./examples/servers
go run ./examples/migration
go run ./examples/geojson_nepal   # needs network the first time
```

All examples except `complex_queries` use private temporary databases, so they
can be rerun without cleanup. `complex_queries` demonstrates a larger
persistent application schema and stores its demo files in
`examples/complex_queries/data/`.

## Example guide

- **quickstart** — open and close a database, create a schema, bind positional
  and named parameters, query rows, and checkpoint a file-backed database.
- **transactions** — commit a group of changes atomically and roll back a
  second transaction.
- **data_types** — bind integers, floating-point values, text, blobs, booleans,
  NULL, timestamps, JSON, and Go structs; inspect the returned values.
- **database_sql** — open the `cqlite` driver with `database/sql`, prepared statements, `sql.Named`,
  transactions, `QueryRow`, and `Scan`.
- **concurrency** — share one `*DB` across goroutines, mix reads and writes,
  and stop work through a context.
- **sql_features** — run CTE and window queries, JSON extraction, a trigger,
  and FTS5 full-text search.
- **complex_queries** — see joins, aggregates, subqueries, views, indexes,
  `EXPLAIN QUERY PLAN`, struct/map row binding, and the driver in one application.
- **modern** — a quick tour: encryption, compression, audit log, CDC, HNSW and
  R-tree search, backup, and integrity check in one program.
- **security** — AES-256-GCM encryption at rest with `ErrWrongKey` and
  `Rekey`, read-only handles, `RBACAuthorizer` grants, resource limits
  (`MaxResultRows`, `MaxSQLBytes`), and a hash-chained audit log whose
  tampering `VerifyAuditLog` detects.
- **durability** — checkpoints and WAL truncation, verified `Backup` /
  `RestoreBackup`, point-in-time recovery after an accidental `DELETE`,
  SQL dump/load, `Analyze`, `Vacuum`, and `IntegrityCheck`.
- **cdc** — row-level insert/update/delete events with before/after images,
  transactional delivery (rollbacks emit nothing), and drop accounting.
- **vector_geo** — `vector_distance_*` SQL functions, the HNSW index
  (`BuildVectorIndex`/`SearchVector`), `geo_distance_km`/`haversine_m`, the
  R-tree (`BuildGeoIndex`/`SearchGeoNearest`), and a hybrid query.
- **extensibility** — `RegisterFunction`, STRICT tables with UUID / DECIMAL /
  BOOLEAN / JSONB columns, generated columns, prepared statements, upsert with
  `RETURNING`, `QueryEach`, window functions, FTS5, and savepoints.
- **servers** — the HTTP JSON API, native binary protocol (pipelined), and
  PostgreSQL wire protocol on one database, each with token auth, in-process
  on ephemeral ports. The Postgres demo uses a tiny hand-rolled client.
- **migration** — import a real SQLite 3 file with `ImportSQLiteFile` and
  export portable SQL. Needs the `sqlite3` CLI to generate the legacy file and
  skips cleanly without it.
- **geojson_nepal** — downloads Nepal's real administrative boundaries
  (country, provinces, districts, municipalities), stores them with
  `ImportGeoJSON`, proves a lossless `ExportGeoJSON` round trip after a
  close/reopen, and queries them: which region contains a place, largest
  districts by area, bounding-box windows, centroid joins and nearest
  municipalities. It also treats every municipality as a polygon place: nearest
  places by boundary distance (0 inside), a radius search, region intersection and
  neighbour detection. It ends with a speed comparison of the R-tree index versus
  SQL. Data is cached under the user cache dir after the first run.

## Basic API

The embedded API accepts a context and variadic bind arguments:

```go
db, err := cqlite.Open("app.cq", cqlite.Options{})
if err != nil { return err }
defer db.Close()

_, err = db.Exec(ctx, `INSERT INTO users(name) VALUES (:name)`,
    cqlite.Named("name", "Ada"))
if err != nil { return err }
rows, err := db.Query(ctx, `SELECT id, name FROM users WHERE id = ?`, 1)
```

Use `?` for positional arguments and `:name`, `@name`, or `$name` for named
arguments. The embedded API accepts `cqlite.Named`, maps, and structs. The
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
