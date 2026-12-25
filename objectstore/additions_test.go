package objectstore

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

func countChunkFiles(t *testing.T, dir string) int {
	t.Helper()
	n := 0
	_ = filepath.Walk(filepath.Join(dir, "chunks"), func(p string, info os.FileInfo, err error) error {
		if err == nil && !info.IsDir() && !strings.HasPrefix(info.Name(), ".tmp-") {
			n++
		}
		return nil
	})
	return n
}

func TestInlineObjects(t *testing.T) {
	s, dir := openTest(t, Options{}) // InlineBytes default 4096
	mustBucket(t, s, "bkt")
	mustBucket(t, s, "other")
	ctx := context.Background()
	if err := s.SetBucketVersioning(ctx, "bkt", true); err != nil {
		t.Fatal(err)
	}

	small := []byte("hello inline world")
	obj := put(t, s, "bkt", "small.txt", small, PutOptions{Metadata: map[string]string{"k": "v"}})
	if got := get(t, s, "bkt", "small.txt", ""); !bytes.Equal(got, small) {
		t.Fatalf("inline get %q", got)
	}
	if n := countChunkFiles(t, dir); n != 0 {
		t.Fatalf("inline put created %d chunk files", n)
	}
	chunks, err := s.ObjectChunks(ctx, "bkt", "small.txt", "")
	if err != nil || chunks != nil {
		t.Fatalf("ObjectChunks inline = %v, %v; want nil", chunks, err)
	}
	// Range read over inline data.
	_, rc, err := s.GetObject(ctx, "bkt", "small.txt", "", 6, 6)
	if err != nil {
		t.Fatal(err)
	}
	part, _ := io.ReadAll(rc)
	rc.Close()
	if string(part) != "inline" {
		t.Fatalf("inline range %q", part)
	}
	// Head/List/Stats.
	head, err := s.HeadObject(ctx, "bkt", "small.txt", "")
	if err != nil || head.Size != int64(len(small)) || head.Metadata["k"] != "v" {
		t.Fatalf("head %+v %v", head, err)
	}
	st, _ := s.Stats(ctx)
	if st.StoredBytes != int64(len(small)) || st.Chunks != 0 || st.LogicalBytes != int64(len(small)) {
		t.Fatalf("inline stats %+v", st)
	}
	// Copy inline -> inline, still no chunk files.
	if _, err := s.CopyObject(ctx, "bkt", "small.txt", "other", "copy.txt", PutOptions{}); err != nil {
		t.Fatal(err)
	}
	if got := get(t, s, "other", "copy.txt", ""); !bytes.Equal(got, small) {
		t.Fatalf("inline copy %q", got)
	}
	if n := countChunkFiles(t, dir); n != 0 {
		t.Fatalf("inline copy created %d chunk files", n)
	}
	// Unknown-size small put inlines; unknown-size large put chunks.
	if _, err := s.PutObject(ctx, "bkt", "unknown-small", strings.NewReader("tiny"), -1, PutOptions{}); err != nil {
		t.Fatal(err)
	}
	big := randBytes(t, 100_000)
	if _, err := s.PutObject(ctx, "bkt", "unknown-big", bytes.NewReader(big), -1, PutOptions{}); err != nil {
		t.Fatal(err)
	}
	if got := get(t, s, "bkt", "unknown-big", ""); !bytes.Equal(got, big) {
		t.Fatal("unknown-size large round trip")
	}
	if chunks, _ := s.ObjectChunks(ctx, "bkt", "unknown-big", ""); len(chunks) == 0 {
		t.Fatal("large object should have chunks")
	}
	// Empty object.
	empty := put(t, s, "bkt", "empty", nil, PutOptions{})
	if empty.Size != 0 {
		t.Fatalf("empty size %d", empty.Size)
	}
	if got := get(t, s, "bkt", "empty", ""); len(got) != 0 {
		t.Fatalf("empty get %q", got)
	}
	// Versioning: overwrite small with small, old version readable,
	// delete marker hides latest, marker version itself not readable.
	v2 := put(t, s, "bkt", "small.txt", []byte("v2"), PutOptions{})
	if got := get(t, s, "bkt", "small.txt", obj.VersionID); !bytes.Equal(got, small) {
		t.Fatalf("old inline version %q", got)
	}
	if err := s.DeleteObject(ctx, "bkt", "small.txt", ""); err != nil {
		t.Fatal(err)
	}
	if _, err := s.HeadObject(ctx, "bkt", "small.txt", ""); !errors.Is(err, ErrNoSuchKey) {
		t.Fatalf("after marker head err %v", err)
	}
	if got := get(t, s, "bkt", "small.txt", v2.VersionID); string(got) != "v2" {
		t.Fatalf("v2 after marker %q", got)
	}
	// Scrub counts inline versions; GC leaves inline data alone.
	checked, corrupt, err := s.Scrub(ctx)
	if err != nil || corrupt != 0 || checked == 0 {
		t.Fatalf("scrub %d %d %v", checked, corrupt, err)
	}
	if _, _, err := s.GC(ctx); err != nil {
		t.Fatal(err)
	}
	if got := get(t, s, "other", "copy.txt", ""); !bytes.Equal(got, small) {
		t.Fatal("inline after GC")
	}
	// Reopen: inline survives.
	s.Close()
	s2, err := Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()
	if got := get(t, s2, "other", "copy.txt", ""); !bytes.Equal(got, small) {
		t.Fatal("inline after reopen")
	}
	if got := get(t, s2, "bkt", "small.txt", obj.VersionID); !bytes.Equal(got, small) {
		t.Fatal("inline version after reopen")
	}
}

func TestInlineEncryptedAndDisabled(t *testing.T) {
	key := randBytes(t, 32)
	s, dir := openTest(t, Options{EncryptionKey: key})
	mustBucket(t, s, "bkt")
	ctx := context.Background()
	secret := []byte("inline secret payload")
	put(t, s, "bkt", "s", secret, PutOptions{})
	if got := get(t, s, "bkt", "s", ""); !bytes.Equal(got, secret) {
		t.Fatal("encrypted inline round trip")
	}
	s.Close()
	// Reopen without key: open succeeds, read fails loudly.
	s2, err := Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := s2.GetObject(ctx, "bkt", "s", "", 0, -1); err == nil {
		t.Fatal("encrypted inline readable without key")
	}
	s2.Close()
	// Reopen with key works.
	s3, err := Open(dir, Options{EncryptionKey: key})
	if err != nil {
		t.Fatal(err)
	}
	defer s3.Close()
	if got := get(t, s3, "bkt", "s", ""); !bytes.Equal(got, secret) {
		t.Fatal("encrypted inline after reopen with key")
	}

	// InlineBytes -1 disables: small object uses a chunk file.
	s4, dir4 := openTest(t, Options{InlineBytes: -1})
	mustBucket(t, s4, "bkt")
	put(t, s4, "bkt", "x", []byte("chunked"), PutOptions{})
	if n := countChunkFiles(t, dir4); n != 1 {
		t.Fatalf("inline disabled: %d chunk files, want 1", n)
	}
	if chunks, _ := s4.ObjectChunks(ctx, "bkt", "x", ""); len(chunks) != 1 {
		t.Fatalf("ObjectChunks chunked = %v", chunks)
	}
}

func TestConfigKV(t *testing.T) {
	s, dir := openTest(t, Options{})
	ctx := context.Background()
	if _, err := s.GetConfig(ctx, "ns", "missing"); !errors.Is(err, ErrNoSuchKey) {
		t.Fatalf("missing config err %v", err)
	}
	val := []byte{0x00, 0x01, 0xff, 'x'} // binary-safe
	if err := s.SetConfig(ctx, "s3cors", "bucket1", val); err != nil {
		t.Fatal(err)
	}
	if err := s.SetConfig(ctx, "s3cors", "bucket2", []byte("<xml/>")); err != nil {
		t.Fatal(err)
	}
	if err := s.SetConfig(ctx, "s3policy", "bucket1", []byte("{}")); err != nil {
		t.Fatal(err)
	}
	got, err := s.GetConfig(ctx, "s3cors", "bucket1")
	if err != nil || !bytes.Equal(got, val) {
		t.Fatalf("get config %v %v", got, err)
	}
	got[0] = 0x99 // mutating the copy must not corrupt the store
	again, _ := s.GetConfig(ctx, "s3cors", "bucket1")
	if again[0] != 0x00 {
		t.Fatal("config value aliased")
	}
	// Overwrite.
	if err := s.SetConfig(ctx, "s3cors", "bucket1", []byte("new")); err != nil {
		t.Fatal(err)
	}
	all, err := s.ListConfig(ctx, "s3cors")
	if err != nil || len(all) != 2 || string(all["bucket1"]) != "new" {
		t.Fatalf("list config %v %v", all, err)
	}
	if err := s.DeleteConfig(ctx, "s3cors", "bucket2"); err != nil {
		t.Fatal(err)
	}
	if err := s.DeleteConfig(ctx, "s3cors", "bucket2"); err != nil {
		t.Fatalf("delete absent config: %v", err)
	}
	// Persist across reopen.
	s.Close()
	s2, err := Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()
	got, err = s2.GetConfig(ctx, "s3cors", "bucket1")
	if err != nil || string(got) != "new" {
		t.Fatalf("config after reopen %q %v", got, err)
	}
	if all, _ := s2.ListConfig(ctx, "s3cors"); len(all) != 1 {
		t.Fatalf("config list after reopen %v", all)
	}
}

func TestBucketQuota(t *testing.T) {
	s, dir := openTest(t, Options{})
	mustBucket(t, s, "bkt")
	ctx := context.Background()
	if _, _, err := s.BucketQuota(ctx, "nope"); !errors.Is(err, ErrNoSuchBucket) {
		t.Fatalf("quota missing bucket %v", err)
	}
	if err := s.SetBucketQuota(ctx, "bkt", 100, 2); err != nil {
		t.Fatal(err)
	}
	if mb, mo, err := s.BucketQuota(ctx, "bkt"); err != nil || mb != 100 || mo != 2 {
		t.Fatalf("quota %d %d %v", mb, mo, err)
	}
	put(t, s, "bkt", "a", make([]byte, 60), PutOptions{})
	// Byte quota: 60+50 > 100.
	if _, err := s.PutObject(ctx, "bkt", "b", bytes.NewReader(make([]byte, 50)), 50, PutOptions{}); !errors.Is(err, ErrQuotaExceeded) {
		t.Fatalf("byte quota err %v", err)
	}
	put(t, s, "bkt", "b", make([]byte, 40), PutOptions{}) // exactly 100
	// Object quota: third distinct key.
	if _, err := s.PutObject(ctx, "bkt", "c", strings.NewReader("x"), 1, PutOptions{}); !errors.Is(err, ErrQuotaExceeded) {
		t.Fatalf("object quota err %v", err)
	}
	// Overwrite same key within byte budget is allowed (replaces usage).
	put(t, s, "bkt", "a", make([]byte, 60), PutOptions{})
	if _, err := s.PutObject(ctx, "bkt", "a", bytes.NewReader(make([]byte, 61)), 61, PutOptions{}); !errors.Is(err, ErrQuotaExceeded) {
		t.Fatalf("overwrite byte quota err %v", err)
	}
	// Copy is also quota-checked.
	mustBucket(t, s, "src")
	put(t, s, "src", "big", make([]byte, 10), PutOptions{})
	if _, err := s.CopyObject(ctx, "src", "big", "bkt", "c", PutOptions{}); !errors.Is(err, ErrQuotaExceeded) {
		t.Fatalf("copy quota err %v", err)
	}
	// Multipart completion is quota-checked; upload survives for abort.
	id, err := s.CreateMultipart(ctx, "bkt", "c", PutOptions{})
	if err != nil {
		t.Fatal(err)
	}
	p, err := s.UploadPart(ctx, id, 1, strings.NewReader("hello"), 5)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.CompleteMultipart(ctx, id, []Part{p}); !errors.Is(err, ErrQuotaExceeded) {
		t.Fatalf("multipart quota err %v", err)
	}
	if err := s.AbortMultipart(ctx, id); err != nil {
		t.Fatal(err)
	}
	// Deleting frees quota.
	if err := s.DeleteObject(ctx, "bkt", "b", ""); err != nil {
		t.Fatal(err)
	}
	put(t, s, "bkt", "c", make([]byte, 40), PutOptions{})
	// Quota persists across reopen.
	s.Close()
	s2, err := Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()
	if mb, mo, _ := s2.BucketQuota(ctx, "bkt"); mb != 100 || mo != 2 {
		t.Fatalf("quota after reopen %d %d", mb, mo)
	}
	if _, err := s2.PutObject(ctx, "bkt", "d", strings.NewReader("x"), 1, PutOptions{}); !errors.Is(err, ErrQuotaExceeded) {
		t.Fatalf("quota enforced after reopen: %v", err)
	}
	// Clearing quota (0,0) lifts enforcement.
	if err := s2.SetBucketQuota(ctx, "bkt", 0, 0); err != nil {
		t.Fatal(err)
	}
	put(t, s2, "bkt", "d", []byte("x"), PutOptions{})
}

func logRowCount(t *testing.T, s *Store) int64 {
	t.Helper()
	rows, err := s.db.Query(context.Background(), `SELECT COUNT(*) FROM _objects`)
	if err != nil {
		t.Fatal(err)
	}
	row, ok := rows.Next()
	if !ok {
		t.Fatal("count query empty")
	}
	return asInt(row[0])
}

func TestCompactMetadata(t *testing.T) {
	s, dir := openTest(t, Options{})
	mustBucket(t, s, "bkt")
	ctx := context.Background()
	if err := s.SetBucketVersioning(ctx, "bkt", true); err != nil {
		t.Fatal(err)
	}
	// Mix: inline versions, a chunked object, tags, delete marker, churn.
	v1 := put(t, s, "bkt", "doc", []byte("version one"), PutOptions{Metadata: map[string]string{"course": "go-101"}})
	put(t, s, "bkt", "doc", []byte("version two"), PutOptions{Metadata: map[string]string{"course": "go-101"}})
	big := randBytes(t, 80_000)
	put(t, s, "bkt", "big.bin", big, PutOptions{})
	for i := 0; i < 20; i++ {
		put(t, s, "bkt", "churn", []byte(fmt.Sprintf("churn-%d", i)), PutOptions{})
		if err := s.SetObjectTags(ctx, "bkt", "churn", map[string]string{"i": fmt.Sprint(i)}); err != nil {
			t.Fatal(err)
		}
	}
	put(t, s, "bkt", "gone", []byte("bye"), PutOptions{})
	if err := s.DeleteObject(ctx, "bkt", "gone", ""); err != nil {
		t.Fatal(err)
	}
	if err := s.SetConfig(ctx, "ns", "k", []byte("keepme")); err != nil {
		t.Fatal(err)
	}
	if err := s.SetBucketQuota(ctx, "bkt", 1<<30, 1000); err != nil {
		t.Fatal(err)
	}

	before := logRowCount(t, s)
	stBefore, _ := s.Stats(ctx)
	versionsBefore, _ := s.ListVersions(ctx, "bkt", "")
	// Quiescent compaction shrinks the log to exactly the live versions.
	if err := s.CompactMetadata(ctx); err != nil {
		t.Fatal(err)
	}
	if shrunk := logRowCount(t, s); shrunk != int64(len(versionsBefore)) || shrunk >= before {
		t.Fatalf("quiescent compaction rows %d -> %d, live versions %d", before, shrunk, len(versionsBefore))
	}

	// Compact concurrently with writers; every write must survive.
	var wg sync.WaitGroup
	errs := make(chan error, 64)
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < 25; i++ {
				key := fmt.Sprintf("conc/%d-%d", w, i)
				if _, err := s.PutObject(ctx, "bkt", key, strings.NewReader("data"), 4, PutOptions{}); err != nil {
					errs <- err
				}
			}
		}(w)
	}
	if err := s.CompactMetadata(ctx); err != nil {
		t.Fatal(err)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	// Final compaction after writers settle: log must be minimal.
	if err := s.CompactMetadata(ctx); err != nil {
		t.Fatal(err)
	}
	after := logRowCount(t, s)
	versionsAfter, _ := s.ListVersions(ctx, "bkt", "")
	if after != int64(len(versionsAfter)) {
		t.Fatalf("log rows after compact %d, live versions %d (before %d rows)", after, len(versionsAfter), before)
	}
	stAfter, _ := s.Stats(ctx)
	if stAfter.Versions != int64(len(versionsAfter)) || stAfter.LogicalBytes <= stBefore.LogicalBytes {
		t.Fatalf("stats before %+v after %+v", stBefore, stAfter)
	}
	_ = versionsBefore

	// Everything still readable; SQL metadata exact.
	if got := get(t, s, "bkt", "doc", v1.VersionID); string(got) != "version one" {
		t.Fatalf("v1 after compact %q", got)
	}
	if got := get(t, s, "bkt", "big.bin", ""); !bytes.Equal(got, big) {
		t.Fatal("big after compact")
	}
	if _, err := s.HeadObject(ctx, "bkt", "gone", ""); !errors.Is(err, ErrNoSuchKey) {
		t.Fatalf("delete marker after compact: %v", err)
	}
	cols, rows, err := s.QueryMetadata(ctx, `SELECT "key", json_extract(metadata,'$.course') FROM objects WHERE bucket=? AND "key"='doc'`, "bkt")
	if err != nil || len(rows) != 1 || fmt.Sprint(rows[0][1]) != "go-101" {
		t.Fatalf("QueryMetadata after compact cols=%v rows=%v err=%v", cols, rows, err)
	}
	for w := 0; w < 4; w++ {
		for i := 0; i < 25; i++ {
			if got := get(t, s, "bkt", fmt.Sprintf("conc/%d-%d", w, i), ""); string(got) != "data" {
				t.Fatalf("concurrent write lost conc/%d-%d", w, i)
			}
		}
	}

	// Reopen equivalence.
	s.Close()
	s2, err := Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()
	versionsReopen, _ := s2.ListVersions(ctx, "bkt", "")
	if len(versionsReopen) != len(versionsAfter) {
		t.Fatalf("versions reopen %d vs %d", len(versionsReopen), len(versionsAfter))
	}
	if got := get(t, s2, "bkt", "doc", v1.VersionID); string(got) != "version one" {
		t.Fatal("v1 after compact+reopen")
	}
	if got := get(t, s2, "bkt", "big.bin", ""); !bytes.Equal(got, big) {
		t.Fatal("big after compact+reopen")
	}
	if _, err := s2.HeadObject(ctx, "bkt", "gone", ""); !errors.Is(err, ErrNoSuchKey) {
		t.Fatalf("marker after compact+reopen: %v", err)
	}
	if val, err := s2.GetConfig(ctx, "ns", "k"); err != nil || string(val) != "keepme" {
		t.Fatalf("config after compact %q %v", val, err)
	}
	if mb, mo, _ := s2.BucketQuota(ctx, "bkt"); mb != 1<<30 || mo != 1000 {
		t.Fatalf("quota after compact %d %d", mb, mo)
	}
	if checked, corrupt, err := s2.Scrub(ctx); err != nil || corrupt != 0 || checked == 0 {
		t.Fatalf("scrub after compact %d %d %v", checked, corrupt, err)
	}
}

func TestSyncBucketTo(t *testing.T) {
	src, _ := openTest(t, Options{})
	dst, _ := openTest(t, Options{})
	mustBucket(t, src, "media")
	ctx := context.Background()
	if err := src.SetBucketVersioning(ctx, "media", true); err != nil {
		t.Fatal(err)
	}
	put(t, src, "media", "a.txt", []byte("alpha v1"), PutOptions{Metadata: map[string]string{"lang": "en"}, Tags: map[string]string{"kind": "doc"}})
	put(t, src, "media", "a.txt", []byte("alpha v2"), PutOptions{})
	big := randBytes(t, 90_000)
	put(t, src, "media", "big.bin", big, PutOptions{})
	put(t, src, "media", "gone.txt", []byte("bye"), PutOptions{})
	if err := src.DeleteObject(ctx, "media", "gone.txt", ""); err != nil {
		t.Fatal(err)
	}

	copied, skipped, err := src.SyncBucketTo(ctx, dst, "media")
	if err != nil {
		t.Fatal(err)
	}
	// 2 versions of a.txt + big + gone + its delete marker = 5.
	if copied != 5 || skipped != 0 {
		t.Fatalf("first sync copied=%d skipped=%d, want 5/0", copied, skipped)
	}
	if got := get(t, dst, "media", "a.txt", ""); string(got) != "alpha v2" {
		t.Fatalf("dst a.txt %q", got)
	}
	if got := get(t, dst, "media", "big.bin", ""); !bytes.Equal(got, big) {
		t.Fatal("dst big.bin")
	}
	if _, err := dst.HeadObject(ctx, "media", "gone.txt", ""); !errors.Is(err, ErrNoSuchKey) {
		t.Fatalf("delete marker not propagated: %v", err)
	}
	dstVersions, _ := dst.ListVersions(ctx, "media", "a.txt")
	if len(dstVersions) != 2 {
		t.Fatalf("dst a.txt versions %d, want 2", len(dstVersions))
	}
	if b, _ := dst.HeadBucket(ctx, "media"); !b.Versioning {
		t.Fatal("dst versioning not enabled")
	}

	// Idempotent second run.
	copied, skipped, err = src.SyncBucketTo(ctx, dst, "media")
	if err != nil || copied != 0 || skipped != 5 {
		t.Fatalf("second sync copied=%d skipped=%d err=%v, want 0/5", copied, skipped, err)
	}

	// New source version syncs incrementally.
	put(t, src, "media", "a.txt", []byte("alpha v3"), PutOptions{})
	copied, skipped, err = src.SyncBucketTo(ctx, dst, "media")
	if err != nil || copied != 1 || skipped != 5 {
		t.Fatalf("incremental sync copied=%d skipped=%d err=%v, want 1/5", copied, skipped, err)
	}
	if got := get(t, dst, "media", "a.txt", ""); string(got) != "alpha v3" {
		t.Fatalf("dst a.txt after incremental %q", got)
	}

	// Version deleted on dst is re-copied (state alone is not trusted).
	dstVersions, _ = dst.ListVersions(ctx, "media", "big.bin")
	if err := dst.DeleteObject(ctx, "media", "big.bin", dstVersions[0].VersionID); err != nil {
		t.Fatal(err)
	}
	copied, _, err = src.SyncBucketTo(ctx, dst, "media")
	if err != nil || copied != 1 {
		t.Fatalf("re-copy sync copied=%d err=%v, want 1", copied, err)
	}
	if got := get(t, dst, "media", "big.bin", ""); !bytes.Equal(got, big) {
		t.Fatal("dst big.bin after re-copy")
	}

	if _, _, err := src.SyncBucketTo(ctx, src, "media"); err == nil {
		t.Fatal("self-sync accepted")
	}
	if _, _, err := src.SyncBucketTo(ctx, dst, "nope"); !errors.Is(err, ErrNoSuchBucket) {
		t.Fatalf("sync missing bucket %v", err)
	}
}
