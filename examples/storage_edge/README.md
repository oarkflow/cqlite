# storage_edge — Edge cache in front of a public S3 bucket

Puts a public, cacheable object behind the edge cache: first GET is a MISS, repeat is a HIT, range reads work through the edge, If-None-Match returns 304, and an origin overwrite is correctly not visible until max-age expiry.

## Run

```sh
go run ./examples/storage_edge
```

Expected output ends with `OK`. Everything runs in-process against a
temporary data directory; no external services or credentials needed.

## Test

```sh
./examples/storage_edge/test.sh
```

Runs the example and checks exit code 0 plus the `OK` marker.
