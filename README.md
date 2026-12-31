# cQlite

A modern, embeddable SQL database in pure Go — a robust SQLite alternative
with zero dependencies. No CGO, no external modules: `go get` and go.

```go
package main

import (
	"context"
	"fmt"

	db "github.com/oarkflow/cqlite"
)

func main() {
	ctx := context.Background()
	d, err := db.Open("app.cq", db.Options{}) // single file, or a directory path
	if err != nil { panic(err) }
	defer d.Close()

	d.Exec(ctx, `CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT)`)
	d.Exec(ctx, `INSERT INTO users VALUES (1, 'Ada')`)
	rows, _ := d.Query(ctx, `SELECT name FROM users WHERE id = ?`, int64(1))
	row, _ := rows.Next()
	fmt.Println(row[0]) // Ada
}
```

Or through `database/sql`:

```go
import _ "github.com/oarkflow/cqlite/driver"
sqlDB, _ := sql.Open("cqlite", "file:app.cq?mode=rwc&_pragma=foreign_keys(1)")
```

## SQL surface

SQLite-compatible core: CTEs (recursive, MATERIALIZED), window functions,
triggers, views, ATTACH, FTS5 with MATCH/BM25/highlight/snippet, rtree,
JSON functions, date/time functions, upsert + RETURNING (also via
`DB.Query`), `UPDATE ... FROM`, STRICT and WITHOUT ROWID tables,
partial/expression/covering indexes, savepoints, generated columns,
foreign keys, subquery/VALUES/table-valued functions in FROM
(`json_each`, `generate_series`, `pragma_table_info`, ...), `VALUES` bodies,
`WITH ... INSERT/UPDATE/DELETE`, recursive CTEs with `LIMIT`, and
multi-statement scripts in `Exec`/`Query`. Correctness
is audited against sqlite3 as an oracle (see CHANGELOG 2.2.0).

Data types: any declared type name works with SQLite affinity. Extended
types validate and canonicalize on write — BOOLEAN, UUID, JSONB,
VECTOR(n), ARRAY/`type[]`, DATE/TIME/DATETIME/TIMESTAMP, ENUM/SET,
INET/CIDR, POINT/GEOMETRY, DECIMAL(p,s) (exact in STRICT tables),
SERIAL/BIGSERIAL. STRICT accepts these extended types (SQLite does not),
and `sqlite_version()` returns the cQlite version.

Modern additions:

- **Replication**: `cluster.Open` replicates a database across nodes with Raft
  (`cluster/raft` is a standalone, dependency-free implementation): a node can
  crash and nothing acknowledged is lost. Voters can be promoted or removed
  with `Node.Raft().AddVoter` and `RemoveVoter`; commit position and membership
  survive restart and log compaction. Non-voting learners (`Config.Learners`)
  replicate for read scaling without touching write-quorum latency. Every new
  node must be reachable through the configured transport before promotion.
  See `examples/cluster`.
- **Master-slave replication**: package `replica` streams a primary's durable
  change log to any number of replicas over a push-based `Transport`
  (in-process or HTTP), without making every replica a Raft voter. A small
  Raft witness group gives fenced automatic failover (`replica.WitnessGroup`);
  without one, `Set.Promote` is a manual, operator-driven failover.
  `replica.Router` splits reads across replicas by policy (round robin, least
  lag, nearest) while keeping writes on the primary, with a max-staleness
  bound. Replicas can cascade (a replica re-streams what it receives to its
  own sub-replicas, over a second `Set` bound to the same DB) or run delayed
  (`Config.ApplyDelay` holds a write back before applying it, as a guard
  against instantly replicating a mistake). `cmd/cqlited` wires this up with
  `-replica-id`/`-replica-members`/`-replica-tables`. See `examples/masterslave`
  and `examples/cascadingreplica`.
- **Sharding**: `shard.Open` spreads tables over several databases or
  replicated groups behind one SQL interface: hash or range placement by a shard
  key, reference tables copied everywhere, key lookups routed to one shard,
  scatter-gather for ORDER BY/LIMIT/DISTINCT and aggregates, co-located joins
  pushed down, anything else answered correctly by gathering, atomic multi-shard
  writes (two-phase commit with a durable decision log) and online `AddShard`
  rebalancing. Named parameters and `VALUES :rows` payloads work through the
  router. See `examples/sharding`.
- **Graph**: `graph.Open(ctx, db, "social")` stores nodes and edges in two
  tables and runs Cypher `MATCH ... WHERE ... RETURN` (variable-length paths,
  aggregates, `$params`) by compiling it to SQL. See `examples/graph`.
- **LSM and column stores**: `lsm` is an embeddable key-value LSM tree
  (batches, snapshots, iterators, crash recovery); `columnar` is an append-only
  column store with zone maps and a SQL subset for analytics, 150x+ faster
  than the row scan on aggregates. The column store is also a SQL table:
  `CREATE VIRTUAL TABLE t USING columnar(ts INTEGER, region TEXT, ...)`, append-only,
  queried with ordinary SELECTs. See `examples/lsm_columnar`.
- **Multi-region**: `region.Group` places the Raft leader in a home region,
  serves reads strong, nearest or bounded-stale from a client's region, survives
  losing a region, and `shard.TableSpec.Lists` keeps each region's rows on that
  region's own group. See `examples/multiregion`.

- **Change log, events and workflows**: `EnableChangeLog` (durable, resumable
  consumers), declarative events with `EmitOn` (row changes become events in
  the same transaction, with `dirty` columns for updates), `Tx.Emit` for
  non-row events, consumer groups, dead letters, signed webhooks, `ScheduleJob`, durable `RegisterWorkflow`.
- **Security**: `CreatePolicy` / `CreateMask` / `db.Session(...)` for
  row-level security and masking.
- **Time and branches**: `EnableHistory` + `QueryAsOf`, `CreateBranch` /
  `Diff` / `Merge` (column-level three-way, `MergeRows` for whole-row,
  `MergeWith(MergeOptions{ApplySchema: true})` to promote schema changes too). Branches
  can be long-lived environments (demo, QA, month-end snapshot) or expire:
  `CreateBranchWithOptions` with a TTL, `ExpireBranches`, `RunBranchJanitor`.
- **Views and sync**: `CreateMaterializedView`, incremental
  `CreateAggregateView`, `Sync` / `Replicate` for local-first apps.
- **Search**: `hybrid_score`, `text_score`, `similarity`, `fuzzy_match`,
  `time_bucket`; index advisor; result cache.
  Runnable examples of all of these are in `examples/` (`http_modern` shows
  them over HTTP; run `cqlited --admin-token ...` to enable `/admin`).

- **Live queries**: `d.Live(ctx, "SELECT ... WHERE status = ?", db.LiveOptions{}, "pending")`
  delivers a snapshot, then `added` / `updated` / `removed` events as commits
  change the result (joins and aggregates included); `POST /subscribe` streams
  them as server-sent events. See `examples/live`.

- `uuid()`, `uuid_valid()`, exact `decimal_add/sub/mul/div/cmp` (TEXT out,
  no float error), `sha256_hex()`, `mask_email()`, `mask_phone()`
- Vectors stored as JSON arrays: `vector_distance_cosine/l2/dot()`,
  `vector_dims()`, `vector_norm()`, plus an HNSW index
  (`BuildVectorIndex`/`SearchVector`, recall@10 ≈ 0.996 measured)
- Geo: `geo_distance(lat1, lon1, lat2, lon2 [, unit])` (units: `m`, `km`,
  `mi`/`mile`, `y`/`yd`/`yard`, `ft`, `in`, `cm`, `mm`, `nmi`; default metres),
  distance literals `5km`, `2.5mi`, `100yd` (evaluate to metres) and quoted
  distances comparable to it (`geo_distance(...) < '5km'`),
  `haversine_m()`, `geo_distance_km()`, R-tree index
  (`BuildGeoIndex`/`SearchGeoNearest`)
- **Logic**: `NOT` and `!`, three-valued `IN`/`NOT IN`, row values
  (`(a, b) IN (SELECT x, y ...)`), `?`, `?NNN`, `:name` parameters.
- **Pattern matching**: `LIKE` (ASCII-insensitive, `ESCAPE`), `GLOB`,
  `REGEXP` / `regexp()` (RE2), plus PostgreSQL-style `ILIKE`, `SIMILAR TO`,
  `~`, `~*`, `!~`, `!~*`. All run in linear time.
- **Polygon places**: a place can be any GeoJSON geometry.
  `geo_distance_to(geom, lat, lon [, unit])` (0 inside), `geo_intersects`,
  `geo_within`, and `SearchGeoJSONNearest` / `SearchGeoJSONWithin` /
  `SearchGeoJSONIntersecting` on the in-memory index.
- **GeoJSON**: `ImportGeoJSON` / `ExportGeoJSON` (lossless round trip),
  strict `GEOMETRY` validation, and SQL `geo_contains(geom, lat, lon)`
  (lat first, like the other geo functions; GeoJSON text itself is
  `[lon, lat]`), `geo_area_km2`, `geo_centroid`, `geo_bbox`,
  `geojson_valid`. `BuildGeoJSONIndex` / `SearchGeoJSONContaining` do R-tree +
  point-in-polygon in microseconds. See `examples/geojson_nepal`.
- User-defined scalar functions: `RegisterFunction(name, fn)`
- `random()`/`randomblob()` use `crypto/rand`

## Storage & durability

- Directory mode (per-table/index page files + WAL) or single-file `.cq`
  archive mode. Checkpointing writes only rows changed since the previous
  checkpoint as delta segments (compacting to a base segment after 8),
  records are packed many-per-page, and the WAL is truncated after each
  checkpoint (one previous segment retained for recovery).
- Commits write delta WAL records (changed rows only), not whole-state
  snapshots. CRC-protected WAL, torn-tail repair, recovery from missing or
  corrupt checkpoint files via retained WAL segments.
- Row codec v2 with stable column IDs: adding/dropping/renaming columns
  does not corrupt existing rows.
- Sync policies: `SyncFull` (default), `SyncNormal`, `SyncOff`.
  `CheckpointIntervalBytes` (default 16 MiB) bounds WAL growth.
- Cross-process writer lock; concurrent handles refresh from WAL and
  rebase; schema-change conflicts return `ErrConflict`.

## Security & data protection

- Encryption at rest: AES-256-GCM for WAL + page payloads.
  `Options{Passphrase: "..."}` (PBKDF2-HMAC-SHA256, 600k iterations) or
  `Options{EncryptionKey: key32}`. Wrong key → `ErrWrongKey`.
  `DB.Rekey(nil, "new-pass")` rotates (take a backup first; rekey is not
  crash-atomic).
- Optional flate compression: `Options{Compression: db.CompressionFlate}`.
- Read-only handles and read-only transactions (`ErrReadOnly` on writes).
- Limits: `MaxSQLBytes`, `MaxParams`, `MaxResultRows`, `QueryTimeout`.
- Authorizer hook + `RBACAuthorizer(Role{Grants: ...})` table privileges.
- Audit log with SHA-256 hash chain: `NewFileAuditLogger`,
  `VerifyAuditLog` detects edits/deletes/reordering.
- Change data capture: `DB.Subscribe` / `SubscribeHandle` row events.
- Backup/restore with SHA-256 manifest verification (`DB.Backup`,
  `RestoreBackup`), SQL dump/load (`ExportSQL`/`ImportSQL`), WAL archiving
  (`Options.ArchiveDir`) and point-in-time restore (`RestorePointInTime`).
  Use [`docs/restore-drill.md`](docs/restore-drill.md) to qualify restore on
  local filesystems, attached volumes, and S3-compatible backup storage.
- Import a real SQLite 3 file: `DB.ImportSQLiteFile(ctx, "old.db")`
  (pure-Go parser; source must be checkpointed).

## Servers

`cmd/cqlited` serves one database over three protocols, all with token
auth and optional TLS. The command requires both a token and TLS when any
enabled listener binds outside loopback; bind to loopback when TLS terminates
at a local proxy. Its defaults cap SQL at 1 MiB, parameters at 32,766, returned
rows at 100,000, query duration at 30 seconds, HTTP bodies at 1 MiB, binary
frames at 16 MiB, and concurrent HTTP requests at 128. These can be adjusted
with `-max-sql-bytes`, `-max-params`, `-max-result-rows`, `-query-timeout`,
`-http-max-body-bytes`, `-binary-max-frame-bytes`, and
`-http-max-concurrent`. `-memory-limit` bounds estimated row memory; indexes
and query intermediates are not included.

```sh
CQLITE_TOKEN=secret go run ./cmd/cqlited -data app.cq -protocols binary,postgres,http
```

- **binary** (127.0.0.1:7466): native length-prefixed protocol with
  pipelined concurrent requests; Go client in `server/binaryproto`.
- **postgres** (127.0.0.1:5433): PostgreSQL wire subset — `psql` simple
  query flow works.
- **http** (127.0.0.1:8080): JSON API, `POST /query`, `POST /exec`,
  `GET /health`, `GET /stats`, bearer-token auth.

For per-user HTTP roles and row-level security, use a protected sessions file:

```json
{
  "sessions": [
    {"token": "replace-with-a-long-random-secret", "roles": ["tenant"],
     "values": {"tenant_id": "acme"}}
  ]
}
```

```sh
chmod 600 sessions.json
go run ./cmd/cqlited -data app.cq -protocols http -sessions-file sessions.json
```

Each token gets the listed `SessionConfig` roles and values on `/query` and
`/exec`. These tokens cannot use admin endpoints, subscriptions, or Sambandha.
Use `-admin-token` for a separate privileged identity. The sessions file cannot
be combined with the shared `-token`; binary and PostgreSQL-wire listeners keep
their shared-token authentication. Never derive session values from request
fields controlled by the client. Applications that need identity federation
can embed `server/httpapi` with their own trusted `SessionResolver`.

## CLI

```sh
go run ./cmd/cqlite -data app.cq                        # interactive shell
go run ./cmd/cqlite -data app.cq -cmd "SELECT 1 + 1"    # one command; no ';' needed
go run ./cmd/cqlite -data app.cq -f schema.sql          # a script (or: ... < schema.sql)
go run ./cmd/cqlite -data app.cq -param min=10 -mode table \
    -cmd "SELECT name FROM users WHERE age > :min"
```

Statements may span lines; one ends at a `;` that is not inside a string, quoted name,
comment, bracket or trigger body, so a multi-line `CREATE TRIGGER ... BEGIN ...; END;` is one
statement. The end of the input ends the last one. Statements with `RETURNING`, `WITH` or
`VALUES` print their rows. Scripts exit 1 if any statement failed (`-bail` stops at the first).

```
cqlite> .tables                .mode json|csv|table|list|column|tabs
cqlite> .param set min 10      .param list        -- bind :min in any statement
cqlite> .read script.sql       .timer on          .headers off
cqlite> .backup backup.cqb     .dump dump.sql     .import-sqlite old.db
cqlite> .stats                 .integrity         .help
```

The same shell runs Sambandha, the relationship-first language, against the same database
(`ADOPT TABLE` brings existing tables under contracts):

```sh
go run ./cmd/cqlite -data app.cq -lang sambandha -sambandha app.sbd -f model.sbd
cqlite> .lang sambandha        .sambandha open app.sbd     .sambandha verify
sambandha> thing Customer { email: text NATURAL KEY, name: text }
sambandha> INSERT INTO Customer { email: :email, name: :name }
sambandha> WITH spend AS (
   ...>   SELECT customer.email AS email, SUM(amount) AS total FROM Purchase GROUP BY customer.email)
   ...> SELECT email, total FROM spend WHERE total > :min
```

To work on a running server instead of a file, connect to it over TCP (the binary
protocol) or HTTP. SQL and Sambandha both run on the server; `.dump`, `.backup`,
`.integrity` and `.sambandha open` need the file and say so:

```sh
go run ./cmd/cqlited -data app.cq -sambandha app.sbd -protocols binary,http -token $TOKEN
go run ./cmd/cqlite -connect tcp://127.0.0.1:7466   -token $TOKEN -lang sambandha
go run ./cmd/cqlite -connect http://127.0.0.1:8080  -token $TOKEN -cmd "SELECT COUNT(*) FROM users"
```

Encrypted servers: use `tcps://` or `https://`. The server certificate is checked against the
system roots, or against `-tls-ca ca.pem`; `-tls-server-name` sets the name to verify,
`-tls-cert`/`-tls-key` present a client certificate, and `-tls-insecure` skips verification
(testing only). These options are refused for a plaintext address instead of being ignored.

Postgres clients (`psql`, drivers that use the simple query protocol) reach Sambandha through a
session setting when the server was started with `-sambandha`:

```sql
SET cqlite.language = 'sambandha';      -- statements are now Sambandha; SHOW cqlite.language to check
thing Customer { email: text NATURAL KEY, name: text }
INSERT INTO Customer { email: 'ada@x.com', name: 'Ada' }
SELECT email, name FROM Customer;
RESET cqlite.language;                  -- back to SQL
```

Results arrive as ordinary rows, and messages such as "declared Customer" as notices. The
simple query protocol has no bound parameters, so values go in the statement (psql's
`:'name'` substitution works).

From Go, `client.Dial("tcp://host:7466", client.Options{Token: t})` (or `http(s)://`, `tcps://`)
returns one `Conn` with `Query`, `Exec` and `Sambandha(ctx, sambandha.Request{...})`; named
parameters (`cqlite.Named`) bind on both transports. A connection has no transaction of its
own, so a script that must be all-or-nothing is sent with `Atomic: true`.

In Sambandha mode the `;` is optional: a declaration ends at its closing brace and a line that
starts with a statement keyword starts a new statement; in the interactive shell an empty line
ends a statement too. `.tables` and `.schema` list the declared kinds. The standalone
`go run ./cmd/sambandha [file] [script]` reads the same way.

## Maintenance

`PRAGMA integrity_check / quick_check / foreign_key_check /
wal_checkpoint`, `VACUUM`, `ANALYZE` (persisted table/index statistics),
`REINDEX`, plus `DB.IntegrityCheck`, `DB.Vacuum`, `DB.Analyze`,
`DB.DatabaseSize`, `DB.Stats`.

## Sambandha: relationship-first queries (no JOINs)

Declare things and relations with contracts, write nested objects,
query by following paths:

```sql
thing Person { name: text, email: text NATURAL KEY }
relation Prescription {
  doctor: Person REFERENCED RESTRICT,
  patient: Person REFERENCED RESTRICT,
  drug: Drug REFERENCED RESTRICT,
  dose_mg: decimal > 0, on: date
}
INSERT INTO Prescription {
  doctor: MERGE Person { name: 'Dr. Asha', email: 'asha@hospital.np' },
  patient: MERGE Person { name: 'Sujit', email: 'sujit@x.com' },
  drug: MERGE Drug { name: 'Paracetamol' },
  dose_mg: 500.0, on: DATE '2026-12-20' };
SELECT patient.name, dose_mg FROM Prescription
WHERE doctor.name = 'Dr. Asha' AND drug.name = 'Paracetamol';
```

Existing tables are adopted without being moved or changed (`ADOPT TABLE prescriptions AS relation
Prescription { doctor_id -> doctor: Person REFERENCED RESTRICT, ... }`): they stay ordinary SQL
tables, their rows are read once into Sambandha, and legacy SQL keeps working through `ExecSQL`.
What that does and does not cover is in `SAMBANDHA.md` section 18.1.
Run the complete example: `go run ./examples/sambandha_complete`.
Architecture and honest v1 limits: `SAMBANDHA.md`, `sambandha/README.md`.

## Honest limits

- Storage is directory-of-page-files (or a `.cq` archive of the same), not
  yet a single random-access B+tree file. By default everything is held in
  memory, so large databases use more RAM than SQLite. Set
  `Options.MemoryLimit` to spill row chunks and index leaves to disk: at 2M
  rows peak RSS fell from about 1.2 GiB to about 200 MiB with a 64 MiB limit
  (the bound is soft; open takes longer; see `docs/P9_DESIGN.md`).
- Transactions are snapshot-clone based with schema-conflict detection,
  not full MVCC version chains; writers serialize on a lock.
- `QueryEach` streams to your callback but results are materialized
  internally; there is no spill-to-disk sort/hash yet.
- Vector/geo indexes are in-memory and rebuilt on demand, not persisted
  SQL index types. The column store (`USING columnar`) is append-only. Raft
  membership changes are explicit (`AddVoter`/`RemoveVoter`); node address
  discovery and deployment orchestration remain the operator's responsibility.
  Sharding (`shard`) has no cross-shard snapshot reads, global
  UNIQUE constraints (other than the shard key) or foreign keys.
- PostgreSQL wire support is the simple-query subset (no extended
  protocol/prepared statements over the wire). There is no MySQL wire
  protocol; use binary/postgres/http.

## Development

```sh
make test    # go vet + full test suite
make race    # race detector on core packages
make bench   # comparison benchmarks vs mattn/go-sqlite3 (benchmark/)
```

Requires Go 1.24+. The root module has zero dependencies; only the
separate `benchmark/` module pulls `mattn/go-sqlite3` for comparison.

## License

MIT — see [LICENSE](LICENSE).

## Storage platform (S3 + filesystem + metadata + platform services)

`cmd/cqlite-storage` serves S3-compatible object storage, a WebDAV
filesystem, share links, and platform services (KV, queue, cache, secrets,
website hosting) from one data directory, with an edge cache in front of
object reads. Metadata lives in cQlite (queryable with SQL); bytes live in a
deduplicated, content-addressed chunk store. See [STORAGE.md](STORAGE.md).

```sh
go run ./cmd/cqlite-storage -data ./storage-data -addr 127.0.0.1:9000 \
    -access-key mykey -secret-key mysecret
aws --endpoint-url http://127.0.0.1:9000 s3 mb s3://media
go run ./examples/storage
```
