# storage_ha — Metadata HA: leader/follower object stores

Two object stores share one erasure-coded chunk cluster (6 nodes, k=4+m=2).
The **leader** takes writes; its metadata changes are exported as a sequenced
log (`ExportMetaChanges`) and applied to a **read-only follower**
(`ApplyMetaChanges`, idempotent), which then serves object reads and SQL over
metadata. Direct writes to the follower fail with `ErrReadOnly`. Finally the
follower is **promoted** — reopened writable on the same directory — and
accepts writes with all replicated data intact.

Chunk bytes are not copied by metadata sync: both stores read the same
shards from the cluster. (With local-disk chunks, pair this with
`SyncBucketTo` or a shared cluster; metadata alone does not move bytes.)

## Run

```sh
go run ./examples/storage_ha
```

Expected output ends with `OK`. Everything runs in-process against temporary
directories; no external services or credentials needed.

## Production shape (cmd/cqlite-storage)

```sh
# leader gateway (serves GET /admin/meta/changes, bearer = secret key)
cqlite-storage -meta-role leader -data ./leader -addr 127.0.0.1:9000 \
  -access-key K -secret-key S -cluster-nodes http://n1:9100,... -cluster-token T

# follower gateway: read-only, pulls + applies metadata every interval
cqlite-storage -meta-role follower -meta-leader http://127.0.0.1:9000 \
  -data ./follower -addr 127.0.0.1:9001 \
  -access-key K -secret-key S -cluster-nodes http://n1:9100,... -cluster-token T
```

Promotion is an operator action: stop the follower, restart it with
`-meta-role leader` (or standalone) on the same `-data` directory, and point
writers at it. There is no automatic election/fencing — do not run two
leaders against one follower lineage.

## Test

```sh
./examples/storage_ha/test.sh
```

Runs the example and checks exit code 0 plus the `OK` marker.
