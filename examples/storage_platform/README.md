# storage_platform — Platform services: KV, queue, cache, secrets, website hosting

KV with TTL and atomic counter, durable queue (enqueue/dequeue/ack), in-RAM TTL cache, AES-GCM versioned secrets (old versions stay readable), website hosting from a bucket (index.html/error.html), then the same services over the token-wrapped HTTP JSON API, including anonymous-access refusal.

## Run

```sh
go run ./examples/storage_platform
```

Expected output ends with `OK`. Everything runs in-process against a
temporary data directory; no external services or credentials needed.

## Test

```sh
./examples/storage_platform/test.sh
```

Runs the example and checks exit code 0 plus the `OK` marker.
