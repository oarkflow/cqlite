// Command storage_metadata is a course library using the metadata service:
// typed user metadata, SQL over objects (including json_extract), tags,
// versioning with delete markers, lifecycle expiry, garbage collection, a
// scrub, and object events. This is the part plain S3 or R2 cannot do.
//
// Expect: a GROUP BY over object metadata, updated tags, two versions of one
// object with the first still readable, a delete marker, lifecycle expiry,
// a clean scrub, six object events, and "OK" at the end.
//
// Run: go run ./examples/storage_metadata
package main

import (
	"context"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/oarkflow/cqlite/objectstore"
)

func must(err error) {
	if err != nil {
		panic(err)
	}
}

func check(cond bool, msg string, args ...any) {
	if !cond {
		panic(fmt.Sprintf(msg, args...))
	}
}

func main() {
	ctx := context.Background()
	dir, err := os.MkdirTemp("", "storage-metadata-example-*")
	must(err)
	defer os.RemoveAll(dir)
	store, err := objectstore.Open(dir, objectstore.Options{Compression: true})
	must(err)
	defer store.Close()

	// Subscribe to object events before writing anything.
	events, unsubscribe := store.Subscribe(64)
	defer unsubscribe()

	must(store.CreateBucket(ctx, "media"))
	must(store.SetBucketVersioning(ctx, "media", true))

	// Objects carry typed metadata + tags beside the bytes.
	courses := []struct {
		key, course, lang, body string
	}{
		{"courses/go-intro.txt", "go-101", "en", strings.Repeat("go intro ", 1000)},
		{"courses/go-advanced.txt", "go-201", "en", strings.Repeat("go advanced ", 2000)},
		{"courses/rust-intro.txt", "rust-101", "ne", strings.Repeat("rust intro ", 500)},
	}
	for _, c := range courses {
		_, err := store.PutObject(ctx, "media", c.key, strings.NewReader(c.body), int64(len(c.body)),
			objectstore.PutOptions{
				ContentType: "text/plain",
				Metadata:    map[string]string{"course": c.course, "lang": c.lang},
				Tags:        map[string]string{"kind": "course"},
			})
		must(err)
	}
	fmt.Println("put 3 course objects with metadata+tags")

	// SQL over metadata: filter and aggregate without touching the bytes.
	cols, rows, err := store.QueryMetadata(ctx, `
		SELECT key, size, json_extract(metadata, '$.course') AS course
		FROM objects
		WHERE bucket = ? AND json_extract(metadata, '$.lang') = ?
		ORDER BY key`, "media", "en")
	must(err)
	fmt.Printf("sql %v\n", cols)
	for _, r := range rows {
		fmt.Printf("  %v\n", r)
	}
	check(len(rows) == 2, "want 2 english courses, got %d", len(rows))

	_, rows, err = store.QueryMetadata(ctx, `
		SELECT json_extract(metadata, '$.lang') AS lang, COUNT(*), SUM(size)
		FROM objects WHERE bucket = ? GROUP BY lang ORDER BY lang`, "media")
	must(err)
	fmt.Printf("sql group-by lang: %v\n", rows)
	check(len(rows) == 2, "want 2 languages, got %v", rows)

	// Tags can be replaced after the fact.
	must(store.SetObjectTags(ctx, "media", "courses/go-intro.txt",
		map[string]string{"kind": "course", "level": "beginner"}))
	head, err := store.HeadObject(ctx, "media", "courses/go-intro.txt", "")
	must(err)
	check(head.Tags["level"] == "beginner", "tags not updated: %v", head.Tags)
	fmt.Println("tags updated:", head.Tags)

	// Versioning: overwrite keeps the old version readable by version ID.
	v1 := head.VersionID
	_, err = store.PutObject(ctx, "media", "courses/go-intro.txt",
		strings.NewReader("go intro v2"), 11, objectstore.PutOptions{ContentType: "text/plain"})
	must(err)
	_, rc, err := store.GetObject(ctx, "media", "courses/go-intro.txt", v1, 0, -1)
	must(err)
	old, _ := io.ReadAll(rc)
	rc.Close()
	check(strings.HasPrefix(string(old), "go intro "), "old version wrong: %q", old[:20])
	versions, err := store.ListVersions(ctx, "media", "courses/go-intro.txt")
	must(err)
	fmt.Printf("versioning: %d versions of go-intro.txt, v1 still readable (%d bytes)\n",
		len(versions), len(old))
	check(len(versions) == 2, "want 2 versions got %d", len(versions))

	// Delete in a versioned bucket writes a delete marker; the data remains.
	must(store.DeleteObject(ctx, "media", "courses/rust-intro.txt", ""))
	_, err = store.HeadObject(ctx, "media", "courses/rust-intro.txt", "")
	check(err != nil, "deleted object still visible")
	versions, err = store.ListVersions(ctx, "media", "courses/rust-intro.txt")
	must(err)
	marker := false
	for _, v := range versions {
		marker = marker || v.DeleteMarker
	}
	check(marker, "no delete marker in %v", versions)
	fmt.Println("delete marker written; versions retained:", len(versions))

	// Lifecycle: expire everything older than 0 (demo) in a scratch bucket,
	// and abort a stale multipart upload.
	must(store.CreateBucket(ctx, "scratch"))
	_, err = store.PutObject(ctx, "scratch", "tmp.bin", strings.NewReader("temp"), 4, objectstore.PutOptions{})
	must(err)
	uploadID, err := store.CreateMultipart(ctx, "scratch", "never-finished.bin", objectstore.PutOptions{})
	must(err)
	_, err = store.UploadPart(ctx, uploadID, 1, strings.NewReader("partial"), 7)
	must(err)
	time.Sleep(10 * time.Millisecond)
	expired, aborted, err := store.RunLifecycle(ctx, "scratch", time.Nanosecond, time.Nanosecond)
	must(err)
	fmt.Printf("lifecycle: expired=%d aborted-multipart=%d\n", expired, aborted)
	check(expired == 1 && aborted == 1, "lifecycle counts wrong: %d %d", expired, aborted)

	// GC + scrub + stats.
	reclaimed, reclaimedBytes, err := store.GC(ctx)
	must(err)
	checked, corrupt, err := store.Scrub(ctx)
	must(err)
	stats, err := store.Stats(ctx)
	must(err)
	fmt.Printf("gc reclaimed %d chunks/%d bytes; scrub checked=%d corrupt=%d; stats=%+v\n",
		reclaimed, reclaimedBytes, checked, corrupt, stats)
	check(corrupt == 0, "scrub found corruption")

	// Drain the events we generated.
	unsubscribe()
	count := 0
	for ev := range events {
		count++
		_ = ev
	}
	fmt.Println("object events received:", count)
	check(count > 0, "no events received")
	fmt.Println("OK")
}
