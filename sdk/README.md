# cQlite Storage SDKs

Zero-dependency SigV4 clients for the S3-compatible API. Any AWS S3 SDK
also works against the endpoint; these are the small native ones.

## TypeScript (`typescript/client.ts`)

Node 18+ / browser (WebCrypto + fetch). Test: `node typescript/test.mjs`
(signing vector; live test when `CQLITE_ENDPOINT` is set).

```ts
import { Client } from "./client.ts";
const c = new Client({ endpoint: "http://127.0.0.1:9000",
  accessKey: "mykey", secretKey: "mysecret" });
await c.createBucket("media");
await c.putObject("media", "hello.txt", "hello");
const bytes = await c.getObject("media", "hello.txt");
const url = await c.presign("media", "hello.txt", 3600);
```

## Python (`python/cqlite_storage.py`)

Standard library only. Test: `python3 python/test_cqlite_storage.py`.

```python
from cqlite_storage import Client
c = Client("http://127.0.0.1:9000", "mykey", "mysecret")
c.create_bucket("media")
c.put_object("media", "hello.txt", b"hello")
data = c.get_object("media", "hello.txt")
```

Both expose `signV4`/`sign_v4` and are verified against the AWS SigV4
documentation test vector
(`5d672d79c15b13162d9279b0855cfba6789a8edb4c82c400e06b5924a6f2b5d7`)
plus a live round-trip in the Go test suite (`server/s3api/sdk_test.go`).
