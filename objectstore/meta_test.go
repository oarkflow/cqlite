package objectstore

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// syncMeta exports leader changes since follower's seq, round-trips them
// through JSON (transport proof), and applies them to the follower.
func syncMeta(t *testing.T, leader, follower *Store) int {
	t.Helper()
	ctx := context.Background()
	changes, err := leader.ExportMetaChanges(ctx, follower.MetaSeq(), 0)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(changes)
	if err != nil {
		t.Fatal(err)
	}
	var decoded []MetaChange
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatal(err)
	}
	applied, err := follower.ApplyMetaChanges(ctx, decoded)
	if err != nil {
		t.Fatal(err)
	}
	if applied != len(decoded) {
		t.Fatalf("applied %d of %d changes", applied, len(decoded))
	}
	if leader.MetaSeq() != follower.MetaSeq() {
		t.Fatalf("meta seq leader %d follower %d", leader.MetaSeq(), follower.MetaSeq())
	}
	return applied
}

func TestMetaHAFollower(t *testing.T) {
	ctx := context.Background()
	fleet := startFleet(t, 6, "tok")
	leader, err := Open(t.TempDir(), clusterOpts(fleet))
	if err != nil {
		t.Fatal(err)
	}
	defer leader.Close()
	followerDir := t.TempDir()
	fopts := clusterOpts(fleet)
	fopts.ReadOnly = true
	follower, err := Open(followerDir, fopts)
	if err != nil {
		t.Fatal(err)
	}
	defer follower.Close()

	if err := leader.CreateBucket(ctx, "media"); err != nil {
		t.Fatal(err)
	}
	if err := leader.SetBucketVersioning(ctx, "media", true); err != nil {
		t.Fatal(err)
	}
	big := make([]byte, 3<<19) // 1.5MiB, chunked on shared cluster
	rand.Read(big)
	if _, err := leader.PutObject(ctx, "media", "big.bin", bytes.NewReader(big), int64(len(big)),
		PutOptions{Metadata: map[string]string{"course": "go-101"}}); err != nil {
		t.Fatal(err)
	}
	if _, err := leader.PutObject(ctx, "media", "small.txt", strings.NewReader("v1"), 2, PutOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := leader.PutObject(ctx, "media", "small.txt", strings.NewReader("v2-longer"), 9, PutOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := leader.SetObjectTags(ctx, "media", "small.txt", map[string]string{"kind": "doc"}); err != nil {
		t.Fatal(err)
	}
	if _, err := leader.CopyObject(ctx, "media", "small.txt", "media", "copy.txt", PutOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := leader.PutObject(ctx, "media", "gone.txt", strings.NewReader("bye"), 3, PutOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := leader.DeleteObject(ctx, "media", "gone.txt", ""); err != nil { // delete marker
		t.Fatal(err)
	}
	if err := leader.SetConfig(ctx, "app", "theme", []byte("dark")); err != nil {
		t.Fatal(err)
	}
	if err := leader.SetBucketQuota(ctx, "media", 100<<20, 1000); err != nil {
		t.Fatal(err)
	}
	uploadID, err := leader.CreateMultipart(ctx, "media", "pending.bin", PutOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := leader.UploadPart(ctx, uploadID, 1, strings.NewReader(strings.Repeat("p", 10000)), 10000); err != nil {
		t.Fatal(err)
	}

	if n := syncMeta(t, leader, follower); n == 0 {
		t.Fatal("no changes synced")
	}

	// Follower reads identical state.
	if got := getAll(t, follower, "media", "big.bin"); !bytes.Equal(got, big) {
		t.Fatal("follower big.bin mismatch")
	}
	if got := getAll(t, follower, "media", "small.txt"); string(got) != "v2-longer" {
		t.Fatalf("follower small.txt = %q", got)
	}
	lres, err := leader.ListObjects(ctx, "media", ListOptions{})
	if err != nil {
		t.Fatal(err)
	}
	fres, err := follower.ListObjects(ctx, "media", ListOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if len(lres.Objects) != len(fres.Objects) {
		t.Fatalf("list leader %d follower %d", len(lres.Objects), len(fres.Objects))
	}
	for i := range lres.Objects {
		if lres.Objects[i].Key != fres.Objects[i].Key || lres.Objects[i].ETag != fres.Objects[i].ETag ||
			lres.Objects[i].VersionID != fres.Objects[i].VersionID {
			t.Fatalf("list[%d] leader %+v follower %+v", i, lres.Objects[i], fres.Objects[i])
		}
	}
	lv, _ := leader.ListVersions(ctx, "media", "")
	fv, _ := follower.ListVersions(ctx, "media", "")
	if len(lv) != len(fv) {
		t.Fatalf("versions leader %d follower %d", len(lv), len(fv))
	}
	_, lrows, err := leader.QueryMetadata(ctx, `SELECT "key", size FROM objects WHERE bucket='media' ORDER BY "key"`)
	if err != nil {
		t.Fatal(err)
	}
	_, frows, err := follower.QueryMetadata(ctx, `SELECT "key", size FROM objects WHERE bucket='media' ORDER BY "key"`)
	if err != nil {
		t.Fatal(err)
	}
	if fmt.Sprint(lrows) != fmt.Sprint(frows) {
		t.Fatalf("SQL leader %v follower %v", lrows, frows)
	}
	if v, err := follower.GetConfig(ctx, "app", "theme"); err != nil || string(v) != "dark" {
		t.Fatalf("follower config %q %v", v, err)
	}
	if mb, mo, err := follower.BucketQuota(ctx, "media"); err != nil || mb != 100<<20 || mo != 1000 {
		t.Fatalf("follower quota %d %d %v", mb, mo, err)
	}
	head, err := follower.HeadObject(ctx, "media", "small.txt", "")
	if err != nil || head.Tags["kind"] != "doc" {
		t.Fatalf("follower tags %+v %v", head.Tags, err)
	}
	parts, err := follower.ListParts(ctx, uploadID)
	if err != nil || len(parts) != 1 {
		t.Fatalf("follower parts %v %v", parts, err)
	}
	if _, err := follower.HeadObject(ctx, "media", "gone.txt", ""); !errors.Is(err, ErrNoSuchKey) {
		t.Fatalf("follower gone.txt err = %v, want ErrNoSuchKey (delete marker)", err)
	}

	// Follower writes are refused.
	if _, err := follower.PutObject(ctx, "media", "x", strings.NewReader("x"), 1, PutOptions{}); !errors.Is(err, ErrReadOnly) {
		t.Fatalf("follower put err = %v", err)
	}
	if err := follower.CreateBucket(ctx, "nope"); !errors.Is(err, ErrReadOnly) {
		t.Fatalf("follower create bucket err = %v", err)
	}
	if err := follower.SetConfig(ctx, "app", "x", []byte("y")); !errors.Is(err, ErrReadOnly) {
		t.Fatalf("follower set config err = %v", err)
	}
	if err := follower.DeleteObject(ctx, "media", "small.txt", ""); !errors.Is(err, ErrReadOnly) {
		t.Fatalf("follower delete err = %v", err)
	}
	if _, _, err := follower.GC(ctx); !errors.Is(err, ErrReadOnly) {
		t.Fatalf("follower gc err = %v", err)
	}
	if err := follower.CompactMetadata(ctx); !errors.Is(err, ErrReadOnly) {
		t.Fatalf("follower compact err = %v", err)
	}

	// Re-apply is idempotent; a gap is a loud error applying nothing.
	all, err := leader.ExportMetaChanges(ctx, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	if applied, err := follower.ApplyMetaChanges(ctx, all); err != nil || applied != 0 {
		t.Fatalf("re-apply applied=%d err=%v", applied, err)
	}
	gap := []MetaChange{{Seq: follower.MetaSeq() + 2, Kind: "config",
		Payload: marshalPayload(configPayload{NS: "app", Key: "gap", Val: []byte("x")})}}
	if applied, err := follower.ApplyMetaChanges(ctx, gap); !errors.Is(err, ErrMetaGap) || applied != 0 {
		t.Fatalf("gap applied=%d err=%v", applied, err)
	}

	// Incremental sync, then follower reopen persists applied state.
	if _, err := leader.PutObject(ctx, "media", "later.txt", strings.NewReader("later"), 5, PutOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := leader.AbortMultipart(ctx, uploadID); err != nil {
		t.Fatal(err)
	}
	syncMeta(t, leader, follower)
	if got := getAll(t, follower, "media", "later.txt"); string(got) != "later" {
		t.Fatalf("follower later.txt = %q", got)
	}
	follower.Close()
	follower2, err := Open(followerDir, fopts)
	if err != nil {
		t.Fatal(err)
	}
	defer follower2.Close()
	if follower2.MetaSeq() != leader.MetaSeq() {
		t.Fatalf("reopened follower seq %d leader %d", follower2.MetaSeq(), leader.MetaSeq())
	}
	if got := getAll(t, follower2, "media", "big.bin"); !bytes.Equal(got, big) {
		t.Fatal("reopened follower big.bin mismatch")
	}
}

func TestIndexSnapshot(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	s, err := Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.CreateBucket(ctx, "b"); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 200; i++ {
		body := strings.Repeat("x", 100)
		if _, err := s.PutObject(ctx, "b", fmt.Sprintf("obj-%03d", i), strings.NewReader(body), 100, PutOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	big := make([]byte, 100<<10)
	rand.Read(big)
	if _, err := s.PutObject(ctx, "b", "big.bin", bytes.NewReader(big), int64(len(big)), PutOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := s.SetConfig(ctx, "app", "k", []byte("v")); err != nil {
		t.Fatal(err)
	}
	if err := s.SetBucketQuota(ctx, "b", 1<<30, 10000); err != nil {
		t.Fatal(err)
	}
	if err := s.SaveIndexSnapshot(ctx); err != nil {
		t.Fatal(err)
	}
	seqAtSnap := s.MetaSeq()
	for i := 0; i < 3; i++ {
		if _, err := s.PutObject(ctx, "b", fmt.Sprintf("tail-%d", i), strings.NewReader("tail"), 4, PutOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	seqFinal := s.MetaSeq()
	s.Close()

	s2, err := Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	if got, want := int64(s2.ReplayedOnOpen()), seqFinal-seqAtSnap; got != want {
		t.Fatalf("replayed %d changes, want tail-only %d", got, want)
	}
	res, err := s2.ListObjects(ctx, "b", ListOptions{MaxKeys: 1000})
	if err != nil || len(res.Objects) != 204 {
		t.Fatalf("list %d objects err %v", len(res.Objects), err)
	}
	if got := getAll(t, s2, "b", "big.bin"); !bytes.Equal(got, big) {
		t.Fatal("big.bin mismatch after snapshot open")
	}
	if v, err := s2.GetConfig(ctx, "app", "k"); err != nil || string(v) != "v" {
		t.Fatalf("config after snapshot %q %v", v, err)
	}
	if mb, _, err := s2.BucketQuota(ctx, "b"); err != nil || mb != 1<<30 {
		t.Fatalf("quota after snapshot %d %v", mb, err)
	}
	s2.Close()

	// Corrupt snapshot: fall back to full replay, data intact.
	if err := os.WriteFile(filepath.Join(dir, "index.snapshot"), []byte("garbage"), 0o644); err != nil {
		t.Fatal(err)
	}
	s3, err := Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer s3.Close()
	if s3.ReplayedOnOpen() != 0 {
		t.Fatalf("corrupt snapshot replayed %d, want full replay", s3.ReplayedOnOpen())
	}
	if got := getAll(t, s3, "b", "big.bin"); !bytes.Equal(got, big) {
		t.Fatal("big.bin mismatch after corrupt-snapshot fallback")
	}
	res, err = s3.ListObjects(ctx, "b", ListOptions{MaxKeys: 1000})
	if err != nil || len(res.Objects) != 204 {
		t.Fatalf("list after fallback %d err %v", len(res.Objects), err)
	}
}

func TestLifecyclePrefix(t *testing.T) {
	ctx := context.Background()
	s, err := Open(t.TempDir(), Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err := s.CreateBucket(ctx, "b"); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"a/old.txt", "a/also.txt", "b/keep.txt"} {
		if _, err := s.PutObject(ctx, "b", key, strings.NewReader("data"), 4, PutOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	upA, err := s.CreateMultipart(ctx, "b", "a/pending.bin", PutOptions{})
	if err != nil {
		t.Fatal(err)
	}
	upB, err := s.CreateMultipart(ctx, "b", "b/pending.bin", PutOptions{})
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(2 * time.Millisecond)
	expired, aborted, err := s.RunLifecyclePrefix(ctx, "b", "a/", time.Nanosecond, time.Nanosecond)
	if err != nil {
		t.Fatal(err)
	}
	if expired != 2 || aborted != 1 {
		t.Fatalf("expired=%d aborted=%d, want 2/1", expired, aborted)
	}
	if _, err := s.HeadObject(ctx, "b", "b/keep.txt", ""); err != nil {
		t.Fatalf("b/keep.txt should survive: %v", err)
	}
	if _, err := s.HeadObject(ctx, "b", "a/old.txt", ""); !errors.Is(err, ErrNoSuchKey) {
		t.Fatalf("a/old.txt err = %v", err)
	}
	if _, err := s.ListParts(ctx, upA); !errors.Is(err, ErrNoSuchUpload) {
		t.Fatalf("a upload err = %v", err)
	}
	if _, err := s.ListParts(ctx, upB); err != nil {
		t.Fatalf("b upload should survive: %v", err)
	}
	// Whole-bucket RunLifecycle still delegates (prefix "").
	expired, aborted, err = s.RunLifecycle(ctx, "b", time.Nanosecond, time.Nanosecond)
	if err != nil || expired != 1 || aborted != 1 {
		t.Fatalf("runlifecycle expired=%d aborted=%d err=%v", expired, aborted, err)
	}
}

func countFiles(t *testing.T, dirs []string) int {
	t.Helper()
	n := 0
	for _, d := range dirs {
		entries, err := os.ReadDir(d)
		if err != nil {
			t.Fatal(err)
		}
		n += len(entries)
	}
	return n
}

func TestRebalanceChunks(t *testing.T) {
	ctx := context.Background()
	fleetA := startFleet(t, 6, "tok")
	fleetB := startFleet(t, 6, "tok")
	dir := t.TempDir()
	s, err := Open(dir, clusterOpts(fleetA))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err := s.CreateBucket(ctx, "media"); err != nil {
		t.Fatal(err)
	}
	data1 := make([]byte, 2<<20)
	rand.Read(data1)
	data2 := make([]byte, 1<<20)
	rand.Read(data2)
	for key, data := range map[string][]byte{"one.bin": data1, "two.bin": data2} {
		if _, err := s.PutObject(ctx, "media", key, bytes.NewReader(data), int64(len(data)), PutOptions{}); err != nil {
			t.Fatal(err)
		}
	}

	// Concurrent readers throughout the rebalance.
	stop := make(chan struct{})
	readErr := make(chan error, 1)
	go func() {
		for {
			select {
			case <-stop:
				readErr <- nil
				return
			default:
			}
			_, rc, err := s.GetObject(ctx, "media", "one.bin", "", 0, -1)
			if err != nil {
				readErr <- err
				return
			}
			got, err := readAllClose(rc)
			if err != nil || !bytes.Equal(got, data1) {
				readErr <- fmt.Errorf("concurrent get mismatch err=%v", err)
				return
			}
		}
	}()
	moved, err := s.RebalanceChunks(ctx, fleetB.urls, "tok")
	close(stop)
	if rerr := <-readErr; rerr != nil {
		t.Fatalf("reader during rebalance: %v", rerr)
	}
	if err != nil {
		t.Fatal(err)
	}
	if moved == 0 {
		t.Fatal("moved 0 chunks")
	}
	if got := getAll(t, s, "media", "one.bin"); !bytes.Equal(got, data1) {
		t.Fatal("one.bin mismatch after rebalance")
	}
	// Old nodes' shards deleted.
	var dirsA []string
	for _, n := range fleetA.nodes {
		dirsA = append(dirsA, n.dir)
	}
	if n := countFiles(t, dirsA); n != 0 {
		t.Fatalf("%d files remain on old nodes", n)
	}
	// Kill 2 new nodes: still readable.
	fleetB.kill(fleetB.nodes[0])
	fleetB.kill(fleetB.nodes[3])
	if got := getAll(t, s, "media", "two.bin"); !bytes.Equal(got, data2) {
		t.Fatal("two.bin mismatch with 2 new nodes down")
	}
	// Rebalance to local disk (reconstructs from surviving shards).
	if _, err := s.RebalanceChunks(ctx, nil, ""); err != nil {
		t.Fatal(err)
	}
	if got := getAll(t, s, "media", "one.bin"); !bytes.Equal(got, data1) {
		t.Fatal("one.bin mismatch after rebalance to local")
	}
	// And back to fleet A.
	if _, err := s.RebalanceChunks(ctx, fleetA.urls, "tok"); err != nil {
		t.Fatal(err)
	}
	if got := getAll(t, s, "media", "two.bin"); !bytes.Equal(got, data2) {
		t.Fatal("two.bin mismatch after rebalance back to cluster")
	}
	// Failure leaves the old set active.
	bogus := make([]string, 6)
	for i := range bogus {
		bogus[i] = "http://127.0.0.1:1"
	}
	if _, err := s.RebalanceChunks(ctx, bogus, "tok"); err == nil {
		t.Fatal("rebalance to unreachable nodes should fail")
	}
	if got := getAll(t, s, "media", "one.bin"); !bytes.Equal(got, data1) {
		t.Fatal("one.bin mismatch after failed rebalance (old set must stay active)")
	}
	// Reopen with the original Options (fleet A is current backend).
	s.Close()
	s2, err := Open(dir, clusterOpts(fleetA))
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()
	if got := getAll(t, s2, "media", "one.bin"); !bytes.Equal(got, data1) {
		t.Fatal("one.bin mismatch after reopen")
	}
}

func readAllClose(rc interface {
	Read([]byte) (int, error)
	Close() error
}) ([]byte, error) {
	defer rc.Close()
	var buf bytes.Buffer
	_, err := buf.ReadFrom(rc)
	return buf.Bytes(), err
}

// Benchmark open: 10k inline objects, snapshot vs full replay.
func benchOpenStore(b *testing.B) (string, *Store) {
	b.Helper()
	dir := b.TempDir()
	s, err := Open(dir, Options{})
	if err != nil {
		b.Fatal(err)
	}
	ctx := context.Background()
	if err := s.CreateBucket(ctx, "bench"); err != nil {
		b.Fatal(err)
	}
	body := strings.Repeat("x", 100)
	for i := 0; i < 10000; i++ {
		if _, err := s.PutObject(ctx, "bench", fmt.Sprintf("obj-%05d", i),
			strings.NewReader(body), 100, PutOptions{}); err != nil {
			b.Fatal(err)
		}
	}
	return dir, s
}

func BenchmarkOpenSnapshot10k(b *testing.B) {
	dir, s := benchOpenStore(b)
	if err := s.SaveIndexSnapshot(context.Background()); err != nil {
		b.Fatal(err)
	}
	s.Close()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		st, err := Open(dir, Options{})
		if err != nil {
			b.Fatal(err)
		}
		if st.ReplayedOnOpen() != 0 {
			b.Fatalf("replayed %d, want 0 (snapshot at head)", st.ReplayedOnOpen())
		}
		st.Close()
	}
}

func BenchmarkOpenReplay10k(b *testing.B) {
	dir, s := benchOpenStore(b)
	s.Close()
	os.Remove(filepath.Join(dir, "index.snapshot"))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		st, err := Open(dir, Options{})
		if err != nil {
			b.Fatal(err)
		}
		st.Close()
	}
}
