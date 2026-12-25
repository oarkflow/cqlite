# cQlite Storage Platform

One binary, one data directory: **S3-compatible object storage + filesystem +
metadata service + platform services** (KV, queue, cache, secrets, website
hosting), built on the cQlite database. Metadata lives in cQlite; bytes live
in a content-addressed chunk store — large files never go through SQL rows.

## Run it

```sh
go run ./cmd/cqlite-storage -data ./storage-data -addr 127.0.0.1:9000 \
    -access-key mykey -secret-key mysecret

# cluster mode: chunk nodes + gateway (one binary, three modes)
go run ./cmd/cqlite-storage -mode node -data ./node1 -node-addr 127.0.0.1:9101 -cluster-token t
# ... nodes 9102..9106 ...
go run ./cmd/cqlite-storage -mode gateway -data ./gw -addr 127.0.0.1:9000 \
    -access-key mykey -secret-key mysecret -cluster-token t \
    -cluster-nodes http://127.0.0.1:9101,http://127.0.0.1:9102,http://127.0.0.1:9103,http://127.0.0.1:9104,http://127.0.0.1:9105,http://127.0.0.1:9106

# any S3 client works:
aws --endpoint-url http://127.0.0.1:9000 s3 mb s3://media
aws --endpoint-url http://127.0.0.1:9000 s3 cp video.mp4 s3://media/courses/intro.mp4
aws --endpoint-url http://127.0.0.1:9000 s3 ls s3://media/courses/
rclone config   # type: s3, provider: Other, endpoint: http://127.0.0.1:9000
```

Without `-access-key/-secret-key` the server runs anonymous **loopback-only**
dev mode. Non-loopback binds are refused without credentials and TLS
(`-tls-cert/-tls-key`), or bind loopback behind a TLS proxy.

Routes on the one port:

| Route | What |
|---|---|
| `/` | S3 API (path-style and virtual-host-style) |
| `/dav/<bucket>/...` | WebDAV filesystem (Finder/Explorer/rclone mount) |
| FTP (`-ftp-addr 127.0.0.1:2121`) | FTP filesystem over one bucket (passive, password = secret key) |
| `/share`, `/s/<token>` | HMAC-signed expiring share links |
| `/platform/kv/ queue/ cache/ secrets/ site/` | platform services + website hosting |
| `/health` | liveness |

## What's implemented

**Object core** (`objectstore/`) — buckets; streaming Put/Get/Head/Delete;
content-defined chunking (gear-hash CDC, 256KiB/1MiB/4MiB) with global dedup
and refcounts; optional per-chunk flate compression and AES-256-GCM
encryption; byte-budget LRU chunk cache; atomic publish (chunks first, one
metadata insert makes the object visible — no torn objects); range reads;
conditional writes (create-only, ETag CAS); versioning with delete markers;
multipart upload; zero-byte-copy CopyObject (shares chunks); tags; lifecycle
expiry + abort-stale-multipart; GC of unreferenced/orphan chunks; scrub
(checksum-verify every chunk); object events (`Subscribe`); **SQL over
metadata** (`QueryMetadata`: `SELECT key,size FROM objects WHERE bucket=? …`,
metadata/tags as JSON text, `json_extract` works).

**S3 API** (`server/s3api/`) — SigV4 header + presigned-query verification,
aws-chunked streaming bodies, ListObjects V1+V2 (prefix/delimiter/pagination),
single/suffix/multi-range, conditional headers, multipart
(create/part/complete/abort/list), CopyObject with metadata directives,
DeleteObjects batch, tagging, versioning endpoints, bucket policy
(public-read honored), CORS + preflight, website index/error documents,
S3 XML errors. Anonymous access only to public buckets when credentials are
configured.

**Filesystem** (`server/fsapi/`) — WebDAV PROPFIND/GET/PUT/DELETE/MKCOL/
MOVE/COPY (recursive, range, bearer auth), FTP server (passive, MLSD/MLST,
REST resume, tree rename), directories as prefixes with markers, signed
share links with expiry. No FUSE: zero-dependency raw /dev/fuse is Linux-only
and macOS has no base-system FUSE — documented in the package, no stub.

**Erasure coding** (`erasure/`) — Reed–Solomon over GF(256), any k of k+m
shards reconstruct, parallel, table-driven.

**Edge cache** (`edgecache/`) — byte-bounded LRU HTTP cache in front of
object reads: ETag revalidation, ranges served from the cached object,
request coalescing (32 concurrent → 1 origin hit), `X-Cache: HIT|MISS`.
Caches only public/max-age responses and immutable `?versionId=` URLs.

**Platform** (`platform/`) — KV with TTL + atomic incr, durable queue with
visibility timeout and DLQ after 5 deliveries, in-RAM TTL cache, AES-GCM
versioned secrets, JSON HTTP API (raw body or `{"value_base64":…}`), website
hosting from a bucket with ETag/range.

Examples (each with README + test.sh): `examples/storage` plus
`storage_s3`, `storage_filesystem`, `storage_metadata`, `storage_platform`,
`storage_cluster`, `storage_edge`, `storage_ha`. SDKs in `sdk/` (TypeScript, Python). Console at `/console`.

**Also in 2.10.0** — metadata log compaction, small-object inlining
(<=4KiB default, no chunk file), bucket quotas, cross-store bucket sync
(replication building block), durable S3 config (CORS/policy/tags/website
survive restart), `?lifecycle` endpoint + hourly enforcement, per-user IAM
policies with admin users/usage/quota APIs and metering, and `chunkcluster`:
erasure-coded chunk placement across nodes with repair.

## Measured performance (shared VM, 4 cores, Go 1.25.5, directional)

Object core, sync off, `-benchtime=20x`:

| Workload | Result |
|---|---|
| Put 1KB (inline) / 1MB / 16MB | 94µs / 269 MB/s / 365 MB/s |
| Put 1MB dedup hit | 336 MB/s, no new bytes stored |
| Get 1MB / 16MB (chunk-cache hit) | 131µs / 1.68ms, 2–14 allocs |
| List 10,000 objects | 3.6ms |

Erasure 1MB 8+4: encode 404 MB/s, reconstruct 469 MB/s, verify 350 MB/s.
Edge cache HIT: 64KB at ~4.3 GB/s, 1KB in 2.6µs. Platform cache get ~1.9µs;
KV/queue ops ~0.34ms (durable fsync writes, not overhead).

These are single-VM numbers. They do **not** prove internet latency vs
R2/S3 — that needs edge locations and measurement from real geographies.
No MinIO/aws-cli was available on the build VM, so no head-to-head is claimed.

## Honest limits

- **Cluster mode is opt-in; rebalance to change the node set.**
  With `-cluster-nodes`, chunks are erasure-coded shards across nodes
  (1.50x bytes at k=4,m=2). `RebalanceChunks` / `-rebalance-nodes` moves
  shards to a new set with reads live throughout.
- **Metadata HA is leader/follower log shipping, no election.**
  `-meta-role follower -meta-leader URL` pulls changes and serves reads
  read-only; promotion is manual (reopen writable) — no fencing, so never
  run two leaders. Chunk bytes are not shipped: leader/follower must share
  cluster nodes (or inline objects). Platform KV/queue/secrets are not
  replicated to followers.
- **FUSE mount is untested on the build VM** (no /dev/fuse): protocol is
  socketpair-tested, first mount test belongs on a Linux box. SFTP is
  verified against the real OpenSSH client; password auth only.
- **Metadata index is in memory**, replayed from an append-only log in
  `meta.cq` at open (compaction now implemented + run hourly by the server).
  Open time and RAM still grow with object count. One Store owns a
  directory; external writers aren't observed until reopen.
- **IAM** covers S3 actions/resources incl. presigned; lifecycle rule prefix
  filters are stored but expiry is bucket-wide; usage counters flush on
  demand (two live handlers on one store can clobber snapshots).
- **Filesystem** is WebDAV + FTP + SFTP + FUSE (Linux) + share links. No
  SMB; POSIX lock/mmap semantics are not promised.
- **No hosted multi-region/anycast edge network or payments.** Tenants,
  metering, quotas, IAM, console and SDKs are the software half; PoPs,
  egress pricing and billing are a product decision. Self-hosted platform.
- Presigned URLs use this server's own signing (placeholder credential in
  the contract helper); standard SigV4 clients signing with configured keys
  work normally.

## Design notes

Metadata hot paths only INSERT into an append-only log: measured cQlite
UPDATE/DELETE/SELECT clone/scan state (11–24ms at 5k rows), which made a
naive SQL-per-operation design quadratic at 10k objects. The in-memory index
serves reads; `QueryMetadata` materializes an exact `objects` table on
demand. ETag is the hex SHA-256 of content (including multipart).
