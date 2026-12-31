# P9 design notes and measured baselines (2026-12-31)

Evidence first, then the smallest next step for each phase. Everything here
was measured or read in the code on an Apple M2 Pro; nothing is projected.

## P9.0 Measurement

`benchmark/ycsb` (YCSB A/B/C/F against cqlite-kv, SQLite, redis-server and
cqlite's Redis API) and `benchmark/openscale` (open time and RSS against row
count) exist. See `benchmark/ycsb/README.md` for the fairness caveats; the
main one is that Redis uses `F_FULLFSYNC` on macOS, so run the fsync tier on
Linux. Still missing: Postgres and DynamoDB Local adapters, RSS sampling in
ycsb, datasets larger than RAM, and a CI regression gate.

## P9.1 Disk-resident storage / least RSS

Measured on Linux (OrbStack container, arm64, `/proc` RSS) with
`benchmark/openscale`; macOS `ps` RSS overstates memory the Go runtime has
released, so use Linux numbers. Table with one secondary index, ~100-byte
rows, 8 delta checkpoint segments. Peak RSS is `VmHWM`; "after" is the RSS once
the first query has finished.

### What was wrong, and what changed

1. **Quadratic eviction** (`rowspill.go`). With nothing evictable, every chunk
   load swept the whole ring of weak pointers; a limited open spent 68% of its
   time there (2M rows: first query 20 s). A sweep is now capped at 512 entries
   and, after a fruitless full sweep, enforcement stands down until resident
   memory grows or something becomes evictable.
2. **GC headroom.** A database opened with `MemoryLimit` holds the GC target at
   25% for its lifetime (reference counted, restored by `Close`, never loosens
   a lower or disabled GOGC). Without a limit nothing changes.
3. **Index trees were rebuilt at every open** and held fully in memory while
   being built. Index trees are now persisted (`index_sidecar.go`, "sidecar"):
   written behind after the first rebuild of a segment list, attached on later
   opens without reinserting a key, leaves faulted in on demand and spilled
   again without being rewritten (`btree.FromLeaves`, `btree.EachLeaf`).
4. **Open-time peak.** The multi-segment merge builds a private rowid tree
   whose leaves were pinned until it finished (about 125 B per row); it is now
   sealed every 1024 inserts so the spill manager can evict it.
   `verifyIndexPages` loaded every record of every legacy index file into
   memory only to validate it; it now streams.

### Results (peak RSS, MiB; sidecar warm)

| Rows | Limit | Before | After | RSS after query | Open | First query |
|---:|---:|---:|---:|---:|---:|---:|
| 1M | none | 512 | 598 | 598 | 0.33 s | 0.30 s |
| 1M | 256 MiB | 531 (128) | 446 | 404 | 1.6 s | 0.27 s |
| 1M | 128 MiB | 531 | 253 | 224 | 1.5 s | 0.56 s |
| 1M | 64 MiB | 424 | 153 | 125 | 1.4 s | 1.0 s |
| 2M | none | 1193 | 1187 | 1187 | 0.68 s | 0.56 s |
| 2M | 256 MiB | ~1000 | 486 | 427 | 2.8 s | 1.3 s |
| 2M | 128 MiB | 565 | 289 | 239 | 2.8 s | 1.5 s |
| 2M | 64 MiB | 441 | 203 | 150 | 2.8 s | 1.7 s |

"Before" is the state at the start of this work (or after only fixes 1-2 where
that is what was measured). The unlimited rows are not a memory improvement:
without a limit every leaf is resident (live heap is identical, 413 MiB at 1M
and 826 MiB at 2M, with and without the sidecar), and they only get faster. At
1M rows peak RSS is about 86 MiB higher with the sidecar than with the rebuild
(598 vs 512 MiB) while at 2M it is equal (1187 vs 1193 MiB); the cause of the
1M difference (GC pacing of the transient decode) is not understood. Use a
limit if RSS matters. The price of a limit is open time: 1.4-2.8 s against
0.3-0.9 s unlimited, because the delta-segment merge goes through the spill
file.

Cold (no sidecar yet) at 2M rows / 64 MiB: peak 196 MiB but 505 MiB after the
first query, because the index is built then. The sidecar removes that.

### Sidecar safety

An accelerator, never a source of truth. Used only when the file's CRC32
verifies, its fingerprint matches (exact segment list, live row count, column
identity/type/collation, primary key, index definitions) and the table is
pristine (`rowStore.gen` unchanged since load, nothing staged, no WAL replay
touched it). Anything else rebuilds. Tests (`index_sidecar_test.go`): a
differential test runs identical workloads on a sidecar copy and a rebuilt copy
of the same database, compares every index tree entry by byte, and probes
every key through SQL; corruption, truncation, stale schema and WAL replay all
fall back; mutants that drop a leaf, shift a position or shift one entry are
caught. `CQLITE_DISABLE_INDEX_SIDECAR=1` turns the feature off at runtime.

### Still open

- Rows are not persisted lazily: the first query after open still decodes every
  row into the spilling store (O(rows) CPU, bounded memory). A row store backed
  by the segment pages would make first-query time independent of table size.
- The sidecar is copied into the spill file at load (one sequential pass that
  also verifies it). Reading leaves straight from the sidecar file would make
  that O(1); it needs an `Extent` source id and a lifetime story for the open
  file (Windows cannot delete open files).
- The non-dense rowid tree is not in the sidecar.
- Writes after load still build leaves on the path they touch; sustained
  random writes on a limited database have not been benchmarked.
- Without a limit, memory is unchanged (every leaf resident).

## P9.2 MVCC

Not started in code. README says transactions clone a snapshot and writers
serialize on one lock. Before designing version chains, measure where the
write ceiling is: run `ycsb` workload A with 1, 2, 4, 8, 16 threads against
the SQL engine (add an adapter) and record whether throughput scales at all.

## P9.3 Planner

Correction to the first audit: `ANALYZE` exists (`maintenance.go`, `Analyze`).
It records row count and distinct count per indexed column and persists them,
but nothing in the planner reads `d.stats` (only the CLI `.stats` and
checkpoint load/save touch it). It also builds distinct sets of
`fmt.Sprintf("%#v")` strings under the write lock, which will not scale.
`EXPLAIN QUERY PLAN` is a parse error, so plan choices cannot be inspected.

Next steps:
1. `EXPLAIN QUERY PLAN` output (access path per table), so planner work is
   testable.
2. Replace the string-set distinct count with a HyperLogLog or sampled count
   and run it without holding the write lock for the whole scan.
3. Use `Rows` and `Distinct` to order joins and choose between candidate
   indexes; compare against sqlite3 on the parity suite for result equality.

## P9.4 Protocol surfaces

Corrections: the RESP server already has about 80 commands, transactions and
RESP3. Remaining: `maxmemory` eviction (kv is LSM-backed, so the meaning is a
data-size cap with key sampling for LRU/LFU, which needs per-key access
metadata), Postgres extended protocol, and a DynamoDB-compatible API.

## P9.5 HA

Not started. Prerequisite is the Jepsen-style harness (P9.6), so failover work
has something to fail against.

## P9.6 Hardening

Done: nightly fuzz workflow and `scripts/fuzz-all.sh` (found and fixed a WAL
record-type truncation bug), Windows test job. Already present, contrary to
the first audit: `observe` has Prometheus metrics, `traceparent` tracing, a
rate limiter and health checks; it is wired into `cqlite-storage` and
`cqlited` user management but not yet into the `httpapi` query path (verify
before relying on it).
