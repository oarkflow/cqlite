package objectstore

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func openTest(t *testing.T, opts Options) (*Store, string) {
	t.Helper()
	dir := t.TempDir()
	s, err := Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s, dir
}

func mustBucket(t *testing.T, s *Store, name string) {
	t.Helper()
	if err := s.CreateBucket(context.Background(), name); err != nil {
		t.Fatal(err)
	}
}

func put(t *testing.T, s *Store, bucket, key string, data []byte, o PutOptions) Object {
	t.Helper()
	obj, err := s.PutObject(context.Background(), bucket, key, bytes.NewReader(data), int64(len(data)), o)
	if err != nil {
		t.Fatal(err)
	}
	return obj
}

func get(t *testing.T, s *Store, bucket, key, version string) []byte {
	t.Helper()
	_, rc, err := s.GetObject(context.Background(), bucket, key, version, 0, -1)
	if err != nil {
		t.Fatal(err)
	}
	defer rc.Close()
	data, err := io.ReadAll(rc)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func randBytes(t *testing.T, n int) []byte {
	t.Helper()
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		t.Fatal(err)
	}
	return b
}

func TestBuckets(t *testing.T) {
	s, _ := openTest(t, Options{})
	ctx := context.Background()
	if err := s.CreateBucket(ctx, "Bad Name!"); !errors.Is(err, ErrInvalidBucketName) {
		t.Fatalf("invalid name: %v", err)
	}
	mustBucket(t, s, "media")
	if err := s.CreateBucket(ctx, "media"); !errors.Is(err, ErrBucketExists) {
		t.Fatalf("exists: %v", err)
	}
	b, err := s.HeadBucket(ctx, "media")
	if err != nil || b.Name != "media" || b.StorageClass != "STANDARD" {
		t.Fatalf("head: %+v %v", b, err)
	}
	if _, err := s.HeadBucket(ctx, "nope"); !errors.Is(err, ErrNoSuchBucket) {
		t.Fatalf("head missing: %v", err)
	}
	if err := s.SetBucketPublic(ctx, "media", true); err != nil {
		t.Fatal(err)
	}
	if err := s.SetBucketVersioning(ctx, "nope", true); !errors.Is(err, ErrNoSuchBucket) {
		t.Fatalf("versioning missing bucket: %v", err)
	}
	put(t, s, "media", "a.txt", []byte("hello"), PutOptions{})
	if err := s.DeleteBucket(ctx, "media"); !errors.Is(err, ErrBucketNotEmpty) {
		t.Fatalf("delete non-empty: %v", err)
	}
	if err := s.DeleteObject(ctx, "media", "a.txt", ""); err != nil {
		t.Fatal(err)
	}
	if err := s.DeleteBucket(ctx, "media"); err != nil {
		t.Fatal(err)
	}
	buckets, err := s.ListBuckets(ctx)
	if err != nil || len(buckets) != 0 {
		t.Fatalf("list buckets: %v %v", buckets, err)
	}
}

func TestPutGetHeadRange(t *testing.T) {
	s, _ := openTest(t, Options{ChunkMin: 1024, ChunkAvg: 4096, ChunkMax: 16384})
	mustBucket(t, s, "bkt")
	ctx := context.Background()
	data := randBytes(t, 100_000)
	obj := put(t, s, "bkt", "dir/file.bin", data, PutOptions{
		ContentType: "application/x-test",
		Metadata:    map[string]string{"course": "go-101"},
		Tags:        map[string]string{"env": "prod"},
	})
	sum := sha256.Sum256(data)
	if obj.ETag != hex.EncodeToString(sum[:]) {
		t.Fatalf("etag %s", obj.ETag)
	}
	if obj.Size != int64(len(data)) || obj.VersionID == "" || obj.Metadata["course"] != "go-101" {
		t.Fatalf("obj %+v", obj)
	}
	if got := get(t, s, "bkt", "dir/file.bin", ""); !bytes.Equal(got, data) {
		t.Fatal("round trip mismatch")
	}
	head, err := s.HeadObject(ctx, "bkt", "dir/file.bin", "")
	if err != nil || head.ETag != obj.ETag || head.Tags["env"] != "prod" {
		t.Fatalf("head %+v %v", head, err)
	}
	// Ranges: middle, clamped end, offset past end, zero length.
	for _, tc := range []struct{ off, len int64 }{{10, 100}, {99990, 1000}, {200000, -1}, {0, 0}, {50000, -1}} {
		_, rc, err := s.GetObject(ctx, "bkt", "dir/file.bin", "", tc.off, tc.len)
		if err != nil {
			t.Fatal(err)
		}
		got, err := io.ReadAll(rc)
		rc.Close()
		if err != nil {
			t.Fatal(err)
		}
		off := tc.off
		if off > int64(len(data)) {
			off = int64(len(data))
		}
		end := int64(len(data))
		if tc.len >= 0 && off+tc.len < end {
			end = off + tc.len
		}
		if !bytes.Equal(got, data[off:end]) {
			t.Fatalf("range %d/%d mismatch got %d want %d", tc.off, tc.len, len(got), end-off)
		}
	}
	// Empty object + unknown size.
	empty := put(t, s, "bkt", "empty", nil, PutOptions{})
	if empty.Size != 0 || len(get(t, s, "bkt", "empty", "")) != 0 {
		t.Fatal("empty object")
	}
	if _, err := s.PutObject(ctx, "bkt", "unknown-size", strings.NewReader("abc"), -1, PutOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.PutObject(ctx, "bkt", "bad-size", strings.NewReader("abc"), 99, PutOptions{}); err == nil {
		t.Fatal("size mismatch not detected")
	}
	if _, _, err := s.GetObject(ctx, "bkt", "missing", "", 0, -1); !errors.Is(err, ErrNoSuchKey) {
		t.Fatalf("missing key: %v", err)
	}
	if _, err := s.PutObject(ctx, "nope", "k", strings.NewReader("x"), 1, PutOptions{}); !errors.Is(err, ErrNoSuchBucket) {
		t.Fatalf("missing bucket put: %v", err)
	}
}

func TestListDelimiterPagination(t *testing.T) {
	s, _ := openTest(t, Options{})
	mustBucket(t, s, "bkt")
	ctx := context.Background()
	keys := []string{"a/1.txt", "a/2.txt", "a/sub/3.txt", "b/1.txt", "top.txt"}
	for _, k := range keys {
		put(t, s, "bkt", k, []byte(k), PutOptions{})
	}
	res, err := s.ListObjects(ctx, "bkt", ListOptions{Delimiter: "/"})
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Objects) != 1 || res.Objects[0].Key != "top.txt" {
		t.Fatalf("objects %+v", res.Objects)
	}
	if fmt.Sprint(res.CommonPrefixes) != "[a/ b/]" {
		t.Fatalf("prefixes %v", res.CommonPrefixes)
	}
	res, err = s.ListObjects(ctx, "bkt", ListOptions{Prefix: "a/", Delimiter: "/"})
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Objects) != 2 || fmt.Sprint(res.CommonPrefixes) != "[a/sub/]" {
		t.Fatalf("prefix list %+v %v", res.Objects, res.CommonPrefixes)
	}
	// Pagination with MaxKeys=2 across all 5 keys.
	var seen []string
	token := ""
	for i := 0; i < 10; i++ {
		res, err = s.ListObjects(ctx, "bkt", ListOptions{MaxKeys: 2, ContinuationToken: token})
		if err != nil {
			t.Fatal(err)
		}
		for _, o := range res.Objects {
			seen = append(seen, o.Key)
		}
		if !res.IsTruncated {
			break
		}
		token = res.NextContinuationToken
		if token == "" {
			t.Fatal("truncated without token")
		}
	}
	if fmt.Sprint(seen) != fmt.Sprint(keys) {
		t.Fatalf("paginated %v want %v", seen, keys)
	}
	res, err = s.ListObjects(ctx, "bkt", ListOptions{StartAfter: "a/2.txt"})
	if err != nil || len(res.Objects) != 3 {
		t.Fatalf("startAfter %+v %v", res.Objects, err)
	}
	if _, err := s.ListObjects(ctx, "nope", ListOptions{}); !errors.Is(err, ErrNoSuchBucket) {
		t.Fatalf("list missing bucket: %v", err)
	}
}

func TestVersioningAndDeleteMarkers(t *testing.T) {
	s, _ := openTest(t, Options{})
	mustBucket(t, s, "bkt")
	ctx := context.Background()
	if err := s.SetBucketVersioning(ctx, "bkt", true); err != nil {
		t.Fatal(err)
	}
	v1 := put(t, s, "bkt", "k", []byte("one"), PutOptions{})
	v2 := put(t, s, "bkt", "k", []byte("two"), PutOptions{})
	if v1.VersionID == v2.VersionID {
		t.Fatal("version ids collide")
	}
	if got := get(t, s, "bkt", "k", v1.VersionID); string(got) != "one" {
		t.Fatalf("v1 = %s", got)
	}
	if got := get(t, s, "bkt", "k", ""); string(got) != "two" {
		t.Fatalf("latest = %s", got)
	}
	versions, err := s.ListVersions(ctx, "bkt", "")
	if err != nil || len(versions) != 2 || versions[0].VersionID != v2.VersionID {
		t.Fatalf("versions %+v %v", versions, err)
	}
	// Delete creates a marker; latest gone, versions remain.
	if err := s.DeleteObject(ctx, "bkt", "k", ""); err != nil {
		t.Fatal(err)
	}
	if _, err := s.HeadObject(ctx, "bkt", "k", ""); !errors.Is(err, ErrNoSuchKey) {
		t.Fatalf("head after marker: %v", err)
	}
	res, _ := s.ListObjects(ctx, "bkt", ListOptions{})
	if len(res.Objects) != 0 {
		t.Fatalf("list after marker: %+v", res.Objects)
	}
	versions, _ = s.ListVersions(ctx, "bkt", "")
	if len(versions) != 3 || !versions[0].DeleteMarker {
		t.Fatalf("versions with marker %+v", versions)
	}
	if got := get(t, s, "bkt", "k", v2.VersionID); string(got) != "two" {
		t.Fatalf("v2 after marker = %s", got)
	}
	// Permanently delete the marker: v2 becomes latest again.
	if err := s.DeleteObject(ctx, "bkt", "k", versions[0].VersionID); err != nil {
		t.Fatal(err)
	}
	if got := get(t, s, "bkt", "k", ""); string(got) != "two" {
		t.Fatalf("after marker removal = %s", got)
	}
	// Permanently delete v2: v1 becomes latest.
	if err := s.DeleteObject(ctx, "bkt", "k", v2.VersionID); err != nil {
		t.Fatal(err)
	}
	if got := get(t, s, "bkt", "k", ""); string(got) != "one" {
		t.Fatalf("after v2 removal = %s", got)
	}
	if err := s.DeleteObject(ctx, "bkt", "k", "no-such-version"); !errors.Is(err, ErrNoSuchKey) {
		t.Fatalf("delete bad version: %v", err)
	}
}

func TestPreconditions(t *testing.T) {
	s, _ := openTest(t, Options{})
	mustBucket(t, s, "bkt")
	ctx := context.Background()
	obj := put(t, s, "bkt", "k", []byte("v1"), PutOptions{IfNoneMatch: true})
	if _, err := s.PutObject(ctx, "bkt", "k", strings.NewReader("v2"), 2, PutOptions{IfNoneMatch: true}); !errors.Is(err, ErrPreconditionFailed) {
		t.Fatalf("IfNoneMatch: %v", err)
	}
	if _, err := s.PutObject(ctx, "bkt", "k", strings.NewReader("v2"), 2, PutOptions{IfMatchETag: "deadbeef"}); !errors.Is(err, ErrPreconditionFailed) {
		t.Fatalf("IfMatch wrong: %v", err)
	}
	obj2, err := s.PutObject(ctx, "bkt", "k", strings.NewReader("v2"), 2, PutOptions{IfMatchETag: `"` + obj.ETag + `"`})
	if err != nil {
		t.Fatal(err)
	}
	if obj2.ETag == obj.ETag || string(get(t, s, "bkt", "k", "")) != "v2" {
		t.Fatal("CAS update failed")
	}
}

func TestMultipart(t *testing.T) {
	s, _ := openTest(t, Options{ChunkMin: 1024, ChunkAvg: 4096, ChunkMax: 16384})
	mustBucket(t, s, "bkt")
	ctx := context.Background()
	id, err := s.CreateMultipart(ctx, "bkt", "big.bin", PutOptions{ContentType: "video/mp4", Metadata: map[string]string{"a": "b"}})
	if err != nil {
		t.Fatal(err)
	}
	part1 := randBytes(t, 50_000)
	part2 := randBytes(t, 30_000)
	// Upload out of order.
	p2, err := s.UploadPart(ctx, id, 2, bytes.NewReader(part2), int64(len(part2)))
	if err != nil {
		t.Fatal(err)
	}
	p1, err := s.UploadPart(ctx, id, 1, bytes.NewReader(part1), int64(len(part1)))
	if err != nil {
		t.Fatal(err)
	}
	parts, err := s.ListParts(ctx, id)
	if err != nil || len(parts) != 2 || parts[0].Number != 1 {
		t.Fatalf("parts %+v %v", parts, err)
	}
	obj, err := s.CompleteMultipart(ctx, id, []Part{p1, p2})
	if err != nil {
		t.Fatal(err)
	}
	want := append(append([]byte{}, part1...), part2...)
	sum := sha256.Sum256(want)
	if obj.ETag != hex.EncodeToString(sum[:]) || obj.Size != int64(len(want)) || obj.ContentType != "video/mp4" {
		t.Fatalf("completed %+v", obj)
	}
	if got := get(t, s, "bkt", "big.bin", ""); !bytes.Equal(got, want) {
		t.Fatal("multipart content mismatch")
	}
	if _, err := s.ListParts(ctx, id); !errors.Is(err, ErrNoSuchUpload) {
		t.Fatalf("parts after complete: %v", err)
	}
	// Abort path + unknown upload.
	id2, _ := s.CreateMultipart(ctx, "bkt", "junk", PutOptions{})
	if _, err := s.UploadPart(ctx, id2, 1, strings.NewReader("junkdata"), 8); err != nil {
		t.Fatal(err)
	}
	if err := s.AbortMultipart(ctx, id2); err != nil {
		t.Fatal(err)
	}
	if err := s.AbortMultipart(ctx, id2); !errors.Is(err, ErrNoSuchUpload) {
		t.Fatalf("double abort: %v", err)
	}
	if _, err := s.UploadPart(ctx, "nope", 1, strings.NewReader("x"), 1); !errors.Is(err, ErrNoSuchUpload) {
		t.Fatalf("part unknown upload: %v", err)
	}
	// Complete with wrong etag fails.
	id3, _ := s.CreateMultipart(ctx, "bkt", "junk2", PutOptions{})
	p, _ := s.UploadPart(ctx, id3, 1, strings.NewReader("data"), 4)
	if _, err := s.CompleteMultipart(ctx, id3, []Part{{Number: 1, ETag: "wrong"}}); err == nil {
		t.Fatal("etag mismatch not detected")
	}
	_ = p
	_ = s.AbortMultipart(ctx, id3)
}

func TestDedupCopyAndStats(t *testing.T) {
	s, _ := openTest(t, Options{ChunkMin: 1024, ChunkAvg: 4096, ChunkMax: 16384})
	mustBucket(t, s, "bkt")
	mustBucket(t, s, "other")
	ctx := context.Background()
	data := randBytes(t, 200_000)
	put(t, s, "bkt", "a", data, PutOptions{})
	st1, err := s.Stats(ctx)
	if err != nil {
		t.Fatal(err)
	}
	// Identical content under another key: stored bytes must not grow.
	put(t, s, "bkt", "b", data, PutOptions{})
	st2, _ := s.Stats(ctx)
	if st2.StoredBytes != st1.StoredBytes || st2.Chunks != st1.Chunks {
		t.Fatalf("dedup failed: %+v -> %+v", st1, st2)
	}
	if st2.LogicalBytes != 2*int64(len(data)) || st2.StoredBytes >= st2.LogicalBytes {
		t.Fatalf("stats %+v", st2)
	}
	// Copy shares chunks too.
	copied, err := s.CopyObject(ctx, "bkt", "a", "other", "a-copy", PutOptions{})
	if err != nil {
		t.Fatal(err)
	}
	st3, _ := s.Stats(ctx)
	if st3.StoredBytes != st1.StoredBytes {
		t.Fatalf("copy stored bytes grew: %+v", st3)
	}
	if got := get(t, s, "other", "a-copy", ""); !bytes.Equal(got, data) {
		t.Fatal("copy content")
	}
	_ = copied
	// Delete originals; copy still readable; GC reclaims nothing yet.
	_ = s.DeleteObject(ctx, "bkt", "a", "")
	_ = s.DeleteObject(ctx, "bkt", "b", "")
	if got := get(t, s, "other", "a-copy", ""); !bytes.Equal(got, data) {
		t.Fatal("copy after source delete")
	}
	reclaimed, _, err := s.GC(ctx)
	if err != nil || reclaimed != 0 {
		t.Fatalf("GC reclaimed %d (%v), want 0", reclaimed, err)
	}
	_ = s.DeleteObject(ctx, "other", "a-copy", "")
	reclaimed, reclaimedBytes, err := s.GC(ctx)
	if err != nil || reclaimed == 0 || reclaimedBytes == 0 {
		t.Fatalf("GC after all deletes: %d %d %v", reclaimed, reclaimedBytes, err)
	}
	st4, _ := s.Stats(ctx)
	if st4.Chunks != 0 || st4.StoredBytes != 0 {
		t.Fatalf("stats after GC %+v", st4)
	}
}

func TestCompressionEncryption(t *testing.T) {
	key := randBytes(t, 32)
	s, _ := openTest(t, Options{Compression: true, EncryptionKey: key})
	mustBucket(t, s, "bkt")
	ctx := context.Background()
	data := bytes.Repeat([]byte("compressible text! "), 10000)
	put(t, s, "bkt", "doc", data, PutOptions{})
	st, _ := s.Stats(ctx)
	if st.StoredBytes >= st.LogicalBytes/2 {
		t.Fatalf("compression ineffective: %+v", st)
	}
	if got := get(t, s, "bkt", "doc", ""); !bytes.Equal(got, data) {
		t.Fatal("compressed+encrypted round trip")
	}
	checked, corrupt, err := s.Scrub(ctx)
	if err != nil || corrupt != 0 || checked == 0 {
		t.Fatalf("scrub %d %d %v", checked, corrupt, err)
	}
	if _, err := Open(t.TempDir(), Options{EncryptionKey: []byte("short")}); err == nil {
		t.Fatal("short key accepted")
	}
}

func TestScrubDetectsCorruption(t *testing.T) {
	// Inline disabled: this test corrupts a chunk file on disk.
	s, dir := openTest(t, Options{InlineBytes: -1})
	mustBucket(t, s, "bkt")
	ctx := context.Background()
	put(t, s, "bkt", "k", []byte("important data"), PutOptions{})
	checked, corrupt, err := s.Scrub(ctx)
	if err != nil || checked != 1 || corrupt != 0 {
		t.Fatalf("scrub clean: %d %d %v", checked, corrupt, err)
	}
	// Flip a payload byte in the only chunk file.
	var chunkFile string
	_ = filepath.Walk(filepath.Join(dir, "chunks"), func(p string, info os.FileInfo, err error) error {
		if err == nil && !info.IsDir() {
			chunkFile = p
		}
		return nil
	})
	raw, _ := os.ReadFile(chunkFile)
	raw[len(raw)-1] ^= 0xFF
	if err := os.WriteFile(chunkFile, raw, 0o644); err != nil {
		t.Fatal(err)
	}
	checked, corrupt, err = s.Scrub(ctx)
	if err != nil || checked != 1 || corrupt != 1 {
		t.Fatalf("scrub corrupt: %d %d %v", checked, corrupt, err)
	}
}

func TestLifecycle(t *testing.T) {
	s, _ := openTest(t, Options{})
	mustBucket(t, s, "bkt")
	ctx := context.Background()
	put(t, s, "bkt", "old", []byte("old"), PutOptions{})
	id, _ := s.CreateMultipart(ctx, "bkt", "pending", PutOptions{})
	if _, err := s.UploadPart(ctx, id, 1, strings.NewReader("part"), 4); err != nil {
		t.Fatal(err)
	}
	// Nothing is old enough yet.
	expired, aborted, err := s.RunLifecycle(ctx, "bkt", time.Hour, time.Hour)
	if err != nil || expired != 0 || aborted != 0 {
		t.Fatalf("lifecycle fresh: %d %d %v", expired, aborted, err)
	}
	// Backdate the object and upload in the index, then expire after 1h.
	past := time.Now().UTC().Add(-2 * time.Hour)
	s.mu.Lock()
	for _, ve := range s.buckets["bkt"].objects["old"] {
		ve.obj.ModifiedAt = past
	}
	s.uploads[id].created = past
	s.mu.Unlock()
	expired, aborted, err = s.RunLifecycle(ctx, "bkt", time.Hour, time.Hour)
	if err != nil || expired != 1 || aborted != 1 {
		t.Fatalf("lifecycle expire: %d %d %v", expired, aborted, err)
	}
	if _, err := s.HeadObject(ctx, "bkt", "old", ""); !errors.Is(err, ErrNoSuchKey) {
		t.Fatalf("expired object still present: %v", err)
	}
	if _, err := s.ListParts(ctx, id); !errors.Is(err, ErrNoSuchUpload) {
		t.Fatalf("upload not aborted: %v", err)
	}
	if _, _, err := s.RunLifecycle(ctx, "nope", time.Hour, time.Hour); !errors.Is(err, ErrNoSuchBucket) {
		t.Fatalf("lifecycle missing bucket: %v", err)
	}
}

func TestQueryMetadataAndTags(t *testing.T) {
	s, _ := openTest(t, Options{})
	mustBucket(t, s, "media")
	ctx := context.Background()
	put(t, s, "media", "v1.mp4", []byte("12345"), PutOptions{ContentType: "video/mp4", Metadata: map[string]string{"course": "go-101"}})
	put(t, s, "media", "v2.mp4", []byte("1234567"), PutOptions{ContentType: "video/mp4", Metadata: map[string]string{"course": "rust-201"}})
	put(t, s, "media", "notes.txt", []byte("hi"), PutOptions{ContentType: "text/plain"})
	cols, rows, err := s.QueryMetadata(ctx, `SELECT key, size FROM objects WHERE bucket=? AND content_type=? ORDER BY key`, "media", "video/mp4")
	if err != nil {
		t.Fatal(err)
	}
	if fmt.Sprint(cols) != "[key size]" || len(rows) != 2 || asString(rows[0][0]) != "v1.mp4" {
		t.Fatalf("query cols=%v rows=%v", cols, rows)
	}
	_, rows, err = s.QueryMetadata(ctx, `SELECT key FROM objects WHERE json_extract(metadata, '$.course') = ?`, "go-101")
	if err != nil || len(rows) != 1 {
		t.Fatalf("json query rows=%v err=%v", rows, err)
	}
	if err := s.SetObjectTags(ctx, "media", "v1.mp4", map[string]string{"tier": "gold"}); err != nil {
		t.Fatal(err)
	}
	head, _ := s.HeadObject(ctx, "media", "v1.mp4", "")
	if head.Tags["tier"] != "gold" {
		t.Fatalf("tags %+v", head.Tags)
	}
	if err := s.SetObjectTags(ctx, "media", "missing", nil); !errors.Is(err, ErrNoSuchKey) {
		t.Fatalf("tag missing: %v", err)
	}
}

func TestEvents(t *testing.T) {
	s, _ := openTest(t, Options{})
	mustBucket(t, s, "bkt")
	ctx := context.Background()
	ch, unsub := s.Subscribe(8)
	defer unsub()
	put(t, s, "bkt", "k", []byte("data"), PutOptions{})
	_ = s.DeleteObject(ctx, "bkt", "k", "")
	ev1 := <-ch
	ev2 := <-ch
	if ev1.Type != "object.created" || ev1.Key != "k" || ev1.Size != 4 {
		t.Fatalf("ev1 %+v", ev1)
	}
	if ev2.Type != "object.removed" {
		t.Fatalf("ev2 %+v", ev2)
	}
}

func TestReopenPersistence(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	s, err := Open(dir, Options{Sync: true})
	if err != nil {
		t.Fatal(err)
	}
	mustBucket(t, s, "bkt")
	_ = s.SetBucketVersioning(ctx, "bkt", true)
	data := randBytes(t, 50000)
	v1 := put(t, s, "bkt", "k", data, PutOptions{Metadata: map[string]string{"x": "y"}})
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s2, err := Open(dir, Options{Sync: true})
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()
	b, err := s2.HeadBucket(ctx, "bkt")
	if err != nil || !b.Versioning {
		t.Fatalf("bucket after reopen %+v %v", b, err)
	}
	if got := get(t, s2, "bkt", "k", v1.VersionID); !bytes.Equal(got, data) {
		t.Fatal("data after reopen")
	}
	head, _ := s2.HeadObject(ctx, "bkt", "k", "")
	if head.Metadata["x"] != "y" {
		t.Fatalf("metadata after reopen %+v", head)
	}
	// New version after reopen must not collide with old seq/version.
	v2 := put(t, s2, "bkt", "k", []byte("new"), PutOptions{})
	if v2.VersionID == v1.VersionID {
		t.Fatal("version collision after reopen")
	}
	versions, _ := s2.ListVersions(ctx, "bkt", "")
	if len(versions) != 2 {
		t.Fatalf("versions after reopen %d", len(versions))
	}
}

func TestOverwriteNonVersioningReclaims(t *testing.T) {
	s, _ := openTest(t, Options{ChunkMin: 1024, ChunkAvg: 4096, ChunkMax: 16384})
	mustBucket(t, s, "bkt")
	ctx := context.Background()
	put(t, s, "bkt", "k", randBytes(t, 50000), PutOptions{})
	put(t, s, "bkt", "k", []byte("small"), PutOptions{})
	versions, _ := s.ListVersions(ctx, "bkt", "")
	if len(versions) != 1 {
		t.Fatalf("versions %d, want 1", len(versions))
	}
	reclaimed, _, err := s.GC(ctx)
	if err != nil || reclaimed == 0 {
		t.Fatalf("GC should reclaim overwritten chunks: %d %v", reclaimed, err)
	}
	if got := get(t, s, "bkt", "k", ""); string(got) != "small" {
		t.Fatalf("content %s", got)
	}
}
