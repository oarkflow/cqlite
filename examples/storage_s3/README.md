# storage_s3 — S3-compatible object storage over raw HTTP

Starts the S3 API in-process with credentials, then speaks the real S3 wire protocol with hand-rolled SigV4 signing (the same signing aws-cli/boto3/rclone do): create bucket, put with `x-amz-meta-*` metadata, get, range read, ListObjects V2, multipart upload (initiate/parts/complete), presigned URL fetch without credentials, and unsigned-request refusal (403) on a private bucket.

## Run

```sh
go run ./examples/storage_s3
```

Expected output ends with `OK`. Everything runs in-process against a
temporary data directory; no external services or credentials needed.

## Test

```sh
./examples/storage_s3/test.sh
```

Runs the example and checks exit code 0 plus the `OK` marker.
