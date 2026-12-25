# storage_metadata — Metadata service: SQL over objects, tags, versioning, lifecycle, events

Puts objects with typed metadata and tags, then queries them with SQL (`json_extract`, GROUP BY) without touching bytes — the part R2/S3 cannot do. Also: tag replacement, versioning (old version readable by ID), delete markers, lifecycle expiry + aborting stale multipart uploads, GC, scrub, stats, and object event subscription.

## Run

```sh
go run ./examples/storage_metadata
```

Expected output ends with `OK`. Everything runs in-process against a
temporary data directory; no external services or credentials needed.

## Test

```sh
./examples/storage_metadata/test.sh
```

Runs the example and checks exit code 0 plus the `OK` marker.
