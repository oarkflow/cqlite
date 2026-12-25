# storage_cluster — Erasure-coded chunk cluster + objectstore backend (k=4, m=2)

Six in-process chunk nodes, two layers:

1. **chunkcluster directly** — puts a 1 MiB blob as 6 erasure-coded shards, kills 2 nodes and still reads it byte-identical, wipes the dead nodes' shard files, restarts them, repairs the missing shards, verifies health reporting, and deletes the blob.
2. **objectstore over the cluster** — opens a store with `ClusterNodes` set (chunk cache disabled so reads really reconstruct), puts a 2 MiB object, asserts **zero local chunk files** (metadata only on disk, shards on nodes), kills 2 nodes, reads the object back byte-identical, wipes + restarts those nodes, and `RepairChunks` restores full redundancy.

## Run

```sh
go run ./examples/storage_cluster
```

Expected output ends with `OK`. Everything runs in-process against a
temporary data directory; no external services or credentials needed.

## Test

```sh
./examples/storage_cluster/test.sh
```

Runs the example and checks exit code 0 plus the `OK` marker.
