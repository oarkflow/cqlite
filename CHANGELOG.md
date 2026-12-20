# Changelog

## Unreleased

### Added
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

### Fixed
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

### Known limitations
- Ambiguous unqualified column names (the same name in two joined tables) are
  resolved to one of them instead of raising "ambiguous column name"; qualify
  columns in joins.
- An unknown function that sits in a branch that is never evaluated
  (`0 AND no_such_fn(1)`) is not reported, because functions are resolved when
  evaluated.
- Recursive CTEs are materialised eagerly: one that only stops because an outer
  `LIMIT` is reached needs a termination condition (or `LIMIT`) inside the CTE.
  The guard is 1,000,000 rows, adjustable with `SetMaxRecursiveCTERows`.
- Multi-statement scripts cannot take bound parameters, and statements already
  run before a failing one are not rolled back unless the script uses
  `BEGIN ... COMMIT` (the same as `sqlite3_exec`).
- Geometry: polygon edges that themselves cross the antimeridian are not
  supported (GeoJSON data is split at +-180, as RFC 7946 requires); distance to
  an edge uses a local flat projection (well under 1% error for edges up to a
  few hundred km, degrading within about a degree of a pole); `geo_within` is
  exact for simple shapes and polygons with holes but does not repair invalid
  (self-intersecting) polygons.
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
