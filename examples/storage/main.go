// Command storage is a course-materials site on the universal storage
// platform: object storage with dedup and compression, SQL over object
// metadata, ranged reads, multipart upload, folder listing, versioning, and the
// platform services (key-value, queue) on the same store.
//
// Expect: two 2 MB objects stored in about 5 KB (dedup + compression), a byte
// range read, a SQL query over object metadata, a completed multipart upload,
// a folder listing, and "OK" at the end.
//
// Run: go run ./examples/storage
package main

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/oarkflow/cqlite/objectstore"
	"github.com/oarkflow/cqlite/platform"
)

func must(err error) {
	if err != nil {
		panic(err)
	}
}

func main() {
	ctx := context.Background()
	dir, err := os.MkdirTemp("", "cqlite-storage-example-*")
	must(err)
	defer os.RemoveAll(dir)

	store, err := objectstore.Open(dir, objectstore.Options{Compression: true, Sync: true})
	must(err)
	defer store.Close()

	must(store.CreateBucket(ctx, "media"))
	must(store.SetBucketVersioning(ctx, "media", true))

	// Upload the same 2 MiB payload twice under different keys: dedup means
	// the second copy stores (almost) no new bytes.
	payload := bytes.Repeat([]byte("cQlite universal storage! "), 80_000) // ~2 MiB
	for _, key := range []string{"courses/intro.txt", "backup/intro-copy.txt"} {
		obj, err := store.PutObject(ctx, "media", key, bytes.NewReader(payload), int64(len(payload)),
			objectstore.PutOptions{
				ContentType: "text/plain",
				Metadata:    map[string]string{"course": "go-101", "lang": "en"},
				Tags:        map[string]string{"kind": "course"},
			})
		must(err)
		fmt.Printf("put %-24s size=%d etag=%.16s… version=%s\n", key, obj.Size, obj.ETag, obj.VersionID)
	}

	stats, err := store.Stats(ctx)
	must(err)
	fmt.Printf("stats: objects=%d logical=%d stored=%d (dedup+compression saved %d bytes)\n",
		stats.Objects, stats.LogicalBytes, stats.StoredBytes, stats.LogicalBytes-stats.StoredBytes)

	// Range read (video seeking / resumable download shape).
	_, rc, err := store.GetObject(ctx, "media", "courses/intro.txt", "", 100, 27)
	must(err)
	b, _ := io.ReadAll(rc)
	rc.Close()
	fmt.Printf("range[100:127] = %q\n", b)

	// SQL over metadata — the thing R2/S3 cannot do.
	cols, rows, err := store.QueryMetadata(ctx,
		`SELECT key, size FROM objects WHERE bucket = ? AND size > ? ORDER BY key`, "media", int64(1_000_000))
	must(err)
	fmt.Printf("sql %v -> %v\n", cols, rows)

	// Multipart upload in two parts.
	uploadID, err := store.CreateMultipart(ctx, "media", "big.bin", objectstore.PutOptions{})
	must(err)
	var parts []objectstore.Part
	for i, chunk := range []string{strings.Repeat("A", 100_000), strings.Repeat("B", 50_000)} {
		p, err := store.UploadPart(ctx, uploadID, i+1, strings.NewReader(chunk), int64(len(chunk)))
		must(err)
		parts = append(parts, p)
	}
	obj, err := store.CompleteMultipart(ctx, uploadID, parts)
	must(err)
	fmt.Printf("multipart complete: %s size=%d\n", obj.Key, obj.Size)

	// List with delimiter (folder view).
	res, err := store.ListObjects(ctx, "media", objectstore.ListOptions{Delimiter: "/"})
	must(err)
	fmt.Printf("list /: prefixes=%v objects=%d\n", res.CommonPrefixes, len(res.Objects))

	// Platform services on the same store.
	plat, err := platform.Open(dir, store)
	must(err)
	defer plat.Close()
	must(plat.KVSet(ctx, "app", "feature:beta", []byte("on"), time.Hour))
	v, err := plat.KVGet(ctx, "app", "feature:beta")
	must(err)
	n, err := plat.KVIncr(ctx, "app", "counter", 1)
	must(err)
	id, err := plat.Enqueue(ctx, "jobs", []byte(`{"resize":"intro.txt"}`))
	must(err)
	_, body, err := plat.Dequeue(ctx, "jobs", 30*time.Second)
	must(err)
	must(plat.Ack(ctx, "jobs", id))
	fmt.Printf("platform: kv=%s counter=%d queue=%s\n", v, n, body)
	fmt.Println("OK")
}
