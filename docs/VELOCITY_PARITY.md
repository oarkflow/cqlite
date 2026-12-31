# Velocity parity: what cQlite is missing, and how to build it

Compared on 2026-12-27: `~/Sites/velocity` (root engine, `pkg/*`, and the `v2/`
plugin rewrite) against this repository.

**How this was checked.** Velocity's features were taken from its v2 interfaces
(`v2/api`), READMEs, `Features.md` and function listings. Each was searched for
in cQlite's non-test source, and ambiguous hits were opened. Nothing was run or
benchmarked. Velocity's own performance and correctness claims are not verified
here. "Missing" means no implementation was found.

## Status on 2026-12-27

This section supersedes the "Missing" and "Partial" columns below, which record
the starting point. **Parity is not complete.** "Library" means a tested Go
package that no server or command uses yet.

| State | Items |
|---|---|
| Done | KV-1..12; AU-2, AU-3, AU-7; CO-2; SE-2, SE-4; OB-1; SG-1..4; OP-6, OP-7 |
| Done for some surfaces | AU-1, AU-8, CO-1 (Redis, S3, `cqlited` HTTP; not WebDAV, FTP, SFTP, share links, `/platform`); OP-1, OP-3 |
| Library only | AU-4 (OIDC), AU-5 (LDAP bind, no groups), AU-6 (temporary tokens, not S3 credentials), AU-9, AU-10 (review report; role assignment is not blocked); CO-3..16; SE-3, SE-5..7; OB-7, OB-8 (images and text) |
| Partly | SE-1 (versioned keys in `keys`; database `Rekey` is still not crash-atomic); SE-8 (core dumps, not memory wiping); OB-4 (Go webhooks kept in memory, no S3 notification API); SG-5 (directory source, job status not persisted); SG-6 (text and vector with linked entities, no graph traversal); OP-2 (trace headers); OP-4; OP-5 (signed file backup, writers must be stopped) |
| Not built | AU-11; OB-2, OB-3, OB-5, OB-6; SG-7; OP-8, OP-9, OP-10, OP-11 |

Verification not done: differential tests against a real `redis-server`, a
`go-redis` client check, and power-loss simulation.

Performance is in [benchmark/velocity/RESULTS.md](../benchmark/velocity/RESULTS.md).
The largest gap: full-text queries right after a write are 27-36x slower than
Velocity.

## 1. Where cQlite is already ahead (do not port)

| Area | cQlite | Velocity |
|---|---|---|
| SQL | SQLite-compatible core, FTS5, window functions, triggers, CTEs | A much smaller SQL subset |
| Consensus | Raft, replicas, sharding, multi-region | Gossip and async replication, no quorum |
| Object storage | Dedup chunking, cluster erasure coding, WebDAV, FTP, SFTP, FUSE | S3 and folders |
| Search and graph | FTS5, HNSW, Cypher subset, Sambandha | Simpler inverted index and BFS graph |
| Time and data | History, branches, live queries, CDC, workflows | Not present |
| Dependencies | Zero | Several external modules |

Also not worth porting: Velocity's LSM engine and `database/sql` driver
(duplicates), the plugin microkernel (an architecture choice, not a feature),
the `money` type (`DECIMAL` covers it), and licensing device fingerprinting.

## 2. Missing features

Status: **Missing** = nothing found. **Partial** = some of it exists.
Size: S (one file, little design), M (a package), L (several packages).

### 2.1 Key-value and Redis compatibility

| ID | Feature | Status | What exists today | Size |
|---|---|---|---|---|
| KV-1 | Scan by prefix with cursor, glob `Keys`, `Exists`, TTL query, `Expire`/`Persist` | Missing | `platform` KV has Set, Get, Delete, Incr | S |
| KV-2 | `SET NX/XX`, multi-get, atomic batch | Missing | | S |
| KV-3 | Background expiry reaper | Partial | Expired keys are deleted when read | S |
| KV-4 | Watch a key or prefix (SSE) | Partial | SQL live queries, not the KV API | S |
| KV-5 | Lists | Missing | A durable queue is not a list | M |
| KV-6 | Sets | Missing | | M |
| KV-7 | Hashes | Missing | | M |
| KV-8 | Sorted sets | Missing | | M |
| KV-9 | Pub/Sub channels | Missing | Durable change log and events | S |
| KV-10 | RESP2/RESP3 server (`redis-cli`, `go-redis`), `HELLO`, `AUTH`, TLS | Missing | | L |
| KV-11 | `MULTI`/`EXEC`/`DISCARD`/`WATCH` | Missing | | M |
| KV-12 | JSON documents with dot-path get, set, delete over KV | Partial | SQL JSON functions only | S |

### 2.2 Authentication and authorization

| ID | Feature | Status | What exists today | Size |
|---|---|---|---|---|
| AU-1 | One principal/authorizer interface shared by all servers | Missing | Each server authenticates its own way | M |
| AU-2 | User store with hashed passwords, disable, lockout | Missing | Static tokens and S3 access keys | M |
| AU-3 | JWT issue and verify (expiry, key rotation, no default secret) | Missing | | S |
| AU-4 | OIDC login (discovery, JWKS, code exchange) | Missing | | M |
| AU-5 | LDAP bind login | Missing | | L |
| AU-6 | STS: short-lived credentials, assume role, revoke | Missing | Static per-session tokens in `cqlited` | M |
| AU-7 | TOTP/HOTP multi-factor | Missing | | S |
| AU-8 | IAM policies (allow/deny, wildcards) across SQL, KV, secrets, objects | Partial | SQL RBAC and RLS; S3-only IAM | M |
| AU-9 | Break-glass grants: time-boxed, approver differs from requester | Missing | | S |
| AU-10 | Segregation-of-duties rules and access reviews | Missing | | M |
| AU-11 | S3 object and bucket ACLs | Missing | ACL writes are accepted and ignored | S |

### 2.3 Audit, compliance and data governance

| ID | Feature | Status | What exists today | Size |
|---|---|---|---|---|
| CO-1 | Audit of HTTP, S3, filesystem, KV, secret and admin actions, with actor and resource | Missing | Hash-chained audit of SQL statements only; no server wires it | M |
| CO-2 | Merkle inclusion proofs over audit blocks | Missing | Hash chain | S |
| CO-3 | Data classification (public to restricted) on tables, columns, objects, keys | Missing | | M |
| CO-4 | Automatic classification and PII detection | Missing | | M |
| CO-5 | Compliance tags with inheritance, checked on every operation | Missing | | L |
| CO-6 | Policy engine using classification, actor and operation | Partial | Row policies | M |
| CO-7 | Retention schedules, legal hold, scheduled archive or delete | Missing | History pruning and branch TTL are unrelated | M |
| CO-8 | Consent records per subject and purpose | Missing | | S |
| CO-9 | Anonymize or erase a data subject across tables, objects and history | Missing | | L |
| CO-10 | Data residency rules per table, row or bucket | Partial | `shard.TableSpec.Lists` places rows by region; nothing refuses a violation | M |
| CO-11 | Data lineage records | Missing | | S |
| CO-12 | Masking strategies (full, partial, redact) on non-SQL data | Partial | SQL `CreateMask`, `mask_email`, `mask_phone` | S |
| CO-13 | Violation log with rate-limited webhook alerts | Missing | | S |
| CO-14 | Importable rule packs (GDPR, HIPAA, PCI) | Missing | | M |
| CO-15 | Breach records with the 72-hour deadline | Missing | | S |
| CO-16 | Compliance reports and a management API | Missing | | M |

### 2.4 Keys, envelopes and secrets

| ID | Feature | Status | What exists today | Size |
|---|---|---|---|---|
| SE-1 | Versioned data keys, online rotation, old keys retired | Partial | `Rekey` is not crash-atomic | L |
| SE-2 | Shamir K-of-N split of the master key | Missing | | S |
| SE-3 | External key provider (environment, file, KMS hook) | Partial | Passphrase or raw key in `Options` | S |
| SE-4 | Secret list, version list, delete, rotate, access events | Partial | Set and Get by version | S |
| SE-5 | Evidence envelopes with a hash-chained custody ledger | Missing | | L |
| SE-6 | Envelope export/import with tamper rejection, bundles, time-locked unlock | Missing | | M |
| SE-7 | Run an allow-listed command with secrets injected as environment variables | Missing | | M |
| SE-8 | Wipe key material, disable core dumps | Missing | | S |

### 2.5 Object storage governance and content

| ID | Feature | Status | What exists today | Size |
|---|---|---|---|---|
| OB-1 | Object Lock (governance and compliance modes) and legal hold | Missing | | M |
| OB-2 | Storage classes and lifecycle transitions | Missing | Prefix-scoped expiry and multipart abort | M |
| OB-3 | Server-side encryption headers, per-bucket keys | Partial | Store-wide chunk encryption | M |
| OB-4 | Bucket event notifications to webhooks | Missing | In-process `Subscribe` | S |
| OB-5 | Per-bucket, per-prefix replication rules with retry queue | Partial | Whole-bucket sync | M |
| OB-6 | Single-node parity for self-healing | Partial | Scrub detects; repair needs `chunkcluster` | M |
| OB-7 | Text extraction: PDF, DOCX, XLSX, EML, HTML, CSV | Missing | | L |
| OB-8 | Previews and thumbnails | Missing | | M |

### 2.6 Search and knowledge graph

| ID | Feature | Status | What exists today | Size |
|---|---|---|---|---|
| SG-1 | Text chunking | Missing | Byte-level dedup chunking is different | S |
| SG-2 | Entity extraction (rule-based) | Missing | | M |
| SG-3 | Entity resolution with merge proposals, approve, split | Missing | | M |
| SG-4 | Ingestion pipeline: extract, chunk, embed hook, index, link | Missing | Parts exist separately | L |
| SG-5 | Import jobs with status, cancel, retry, and source connectors | Missing | | M |
| SG-6 | One query combining text, vector and graph context | Partial | `hybrid_score` | M |
| SG-7 | Automatic graph maintenance from row changes | Missing | | M |

### 2.7 Operations

| ID | Feature | Status | What exists today | Size |
|---|---|---|---|---|
| OP-1 | Prometheus `/metrics` | Missing | JSON `/stats` | S |
| OP-2 | Request tracing (`traceparent`, spans) | Missing | | S |
| OP-3 | Per-client rate limiting | Missing | Concurrency cap in `httpapi` | S |
| OP-4 | Component health and readiness | Partial | `/health`, `/healthz` | S |
| OP-5 | Signed (HMAC) backups covering database, objects and platform data | Partial | Database backup with SHA-256 manifest | M |
| OP-6 | Distributed locks with TTL, renew and fencing token | Missing | | S |
| OP-7 | Export and import KV namespaces as `.env` or JSON | Missing | | S |
| OP-8 | Tenant quotas across KV, SQL and objects | Partial | S3 tenants and bucket quotas | M |
| OP-9 | Atomic commit across SQL, KV and object metadata | Missing | SQL transactions only | L |
| OP-10 | CLI for KV, secrets, objects, compliance | Missing | SQL and Sambandha shell | M |
| OP-11 | Admin web UI for users, policies, audit | Partial | Storage console at `/console` | L |

## 3. Implementation plan

### 3.1 Rules for every phase

- The root module stays dependency-free. Everything here fits the standard
  library except XChaCha20 (skip it; AES-256-GCM is already used) and rich
  previews (optional separate module if wanted).
- Secure by default: no default secrets, no anonymous non-loopback listeners,
  and a feature that is not configured returns an error. It never reports
  success while doing nothing (Velocity v1 did this for consent and retention).
- Everything is opt-in. A program that only uses SQL pays nothing new.
- Each phase ships tests (`make test`, `make race`), crash tests for anything
  durable, and a runnable real-case example.

### 3.2 Proposed layout

```
kv/            keys, TTL, scans, lists, sets, hashes, zsets, pubsub, locks
server/resp/   Redis protocol
auth/          principals, users, JWT, OIDC, LDAP, STS, TOTP, IAM
governance/    classification, tags, retention, consent, erasure, violations
envelope/      custody envelopes
keys/          key versions, providers, Shamir
extract/       document text extraction
kgraph/        chunking, entities, resolution, ingestion
observe/       metrics, tracing, rate limits, health
```

### 3.3 Phases

Order is by dependency: identity and audit come first because later features
must record who did what.

**Phase 0: measurements and decisions (S)**

1. Benchmark `platform` KV at 10k, 100k and 1M keys. `STORAGE.md` records
   11-24 ms clone/scan cost at 5k rows for UPDATE/DELETE/SELECT; check whether
   that is still true.
2. Choose the KV substrate. Proposed: build `kv/` on the `lsm` package, which
   has batches, snapshots, iterators and a `SyncWrites` option. It has no TTL
   or encryption, so `kv/` adds both.
3. Define the migration of existing `platform_kv` rows.

Done when: numbers are recorded in `BENCHMARKS.md` and the substrate is chosen.

**Phase 1: identity, audit, observability**
Covers AU-1, AU-2, AU-3, AU-7, AU-8, CO-1, OP-1, OP-3, OP-4.

1. `auth.Principal`, `auth.Authenticator`, `auth.Authorizer`, carried on
   `context.Context`; map it onto the existing SQL `Session`.
2. Users, password hashing (`crypto/pbkdf2`), TOTP, JWT (HS256 and EdDSA,
   fixed algorithm per key).
3. IAM policy evaluation: deny wins, default deny. Move the S3 IAM onto it
   without changing stored policies.
4. One audit event type with actor, action, resource and outcome, using the
   existing hash chain; wire into `cqlited` and `cqlite-storage`.
5. Metrics, rate limiting and readiness as HTTP middleware.

Done when: one user can log in with password and TOTP, is denied by policy on
S3, KV and SQL alike, and each attempt appears in a verifiable audit log.
Example: `examples/saas_identity`.

**Phase 2: KV and Redis compatibility**
Covers KV-1 to KV-12, OP-6, OP-7.

1. `kv/` core: strings, TTL and reaper, scans, batch, NX/XX, watch.
2. Lists, sets, hashes, sorted sets, pub/sub, locks with fencing tokens.
3. `server/resp/`: RESP2 then RESP3, `AUTH` through Phase 1, TLS,
   `MULTI`/`WATCH`, request and frame limits.
4. Move `platform` KV and cache onto `kv/`.

Done when: a differential suite against a real `redis-server` passes for every
supported command, `redis-cli` and `go-redis` work, kill-during-write loses no
acknowledged write, and fuzzing the parser finds no panic.
Example: `examples/session_and_leaderboard`.

**Phase 3: object governance**
Covers OB-1 to OB-6, AU-11, CO-7.

1. Object Lock and legal hold, enforced in `objectstore` so that S3, WebDAV,
   FTP, SFTP, FUSE, lifecycle, GC and bucket sync cannot bypass it.
2. Retention scheduler honouring holds.
3. Storage classes and transitions, SSE, ACLs, webhooks, replication rules,
   and local parity so a single node can repair a corrupt chunk.

Done when: a locked object survives a delete attempt through every protocol,
and AWS SDK Object Lock calls pass.
Example: `examples/records_retention`.

**Phase 4: data governance**
Covers CO-2 to CO-6, CO-8 to CO-16, AU-9, AU-10.

1. Classification and tags stored as catalog data, enforced through the
   existing policy, mask and authorizer paths rather than a second engine.
2. Consent, lineage, violations, breach records, break-glass, reviews.
3. Subject erasure: it must cover history (`QueryAsOf`), branches, materialized
   views, FTS and vector indexes, the change log, WAL archives and backups.
   For immutable copies use per-subject keys and destroy the key. Design this
   before coding it.
4. Rule packs and reports. A rule pack helps with controls; it does not make a
   deployment compliant, and the docs must say so.

Done when: erasing a subject leaves no plaintext in live data, history,
branches or indexes, proven by scanning the files on disk.
Example: `examples/patient_privacy`.

**Phase 5: keys and envelopes**
Covers SE-1 to SE-6, SE-8, OP-5.

1. Versioned data keys wrapped by a master key; crash-atomic rotation. This
   changes the file format, so add a version and an upgrade test.
2. Shamir split, key providers, secret lifecycle.
3. Envelopes with custody ledger, export/import, time lock.
4. Signed backups that include objects and platform data.

SE-1 is needed by the per-subject keys in Phase 4, so do its design first.

Done when: killing the process at any point during rotation leaves a database
that opens, and a one-byte change to an envelope or backup is rejected.
Example: `examples/evidence_custody`.

**Phase 6: extraction, search, knowledge graph**
Covers OB-7, OB-8, SG-1 to SG-7.

1. Extraction with size, page and decompression limits (inputs are untrusted).
2. Chunking, rule-based entities, resolution with review.
3. Ingestion jobs and connectors on the existing workflow engine.
4. Combined text, vector and graph query; graph maintenance from CDC.

Embeddings come from a caller-supplied function; no model is bundled.

Done when: a folder of PDFs and DOCX files is ingested and one query returns
ranked passages with their linked entities.
Example: `examples/case_file_search`.

**Phase 7: operational extras**
Covers AU-4, AU-5, AU-6, SE-7, OP-2, OP-8 to OP-11.

OIDC and STS, then LDAP (a hand-written protocol client needs its own review),
tracing, CLI commands, admin UI, tenant quotas. SE-7 runs processes, so keep it
out of the servers by default. OP-9 needs a design note first: SQL, KV and
object metadata have separate logs today.

If enterprise sign-on matters soon, move AU-4 and AU-6 into Phase 1.

## 4. Velocity defects not to copy

From Velocity's own `Features.md` and v2 README: a default JWT secret that
allows forged admin tokens (v1), consent and retention calls that succeed while
doing nothing (v1), duplicate HTTP routes (v1), an unauthenticated RESP server
in the v2 quick start, and no consensus behind replication.
