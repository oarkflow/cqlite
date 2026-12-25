package objectstore

import (
	"bytes"
	"context"
	"crypto/rand"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/oarkflow/cqlite/chunkcluster"
)

type testNode struct {
	dir string
	url string
	srv *http.Server
	ln  net.Listener
}

type nodeFleet struct {
	nodes []*testNode
	urls  []string
	puts  atomic.Int64
	token string
}

func startFleet(t *testing.T, n int, token string) *nodeFleet {
	t.Helper()
	f := &nodeFleet{token: token}
	for i := 0; i < n; i++ {
		node := &testNode{dir: t.TempDir()}
		f.nodes = append(f.nodes, node)
		f.start(t, node)
		f.urls = append(f.urls, node.url)
	}
	t.Cleanup(func() {
		for _, node := range f.nodes {
			f.kill(node)
		}
	})
	return f
}

func (f *nodeFleet) start(t *testing.T, node *testNode) {
	t.Helper()
	inner := chunkcluster.NodeHandler(node.dir, f.token)
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPut {
			f.puts.Add(1)
		}
		inner.ServeHTTP(w, r)
	})
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	node.ln = ln
	node.url = "http://" + ln.Addr().String()
	node.srv = &http.Server{Handler: handler}
	go node.srv.Serve(ln)
}

func (f *nodeFleet) kill(node *testNode) {
	if node.srv != nil {
		node.srv.Close()
		node.srv = nil
	}
}

func clusterOpts(f *nodeFleet) Options {
	return Options{
		ClusterNodes: f.urls, ClusterToken: f.token,
		ClusterK: 4, ClusterM: 2, CacheBytes: -1, // no cache: reads must hit cluster
	}
}

func getAll(t *testing.T, s *Store, bucket, key string) []byte {
	t.Helper()
	_, rc, err := s.GetObject(context.Background(), bucket, key, "", 0, -1)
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

func TestClusterBackend(t *testing.T) {
	ctx := context.Background()
	fleet := startFleet(t, 6, "tok")
	dir := t.TempDir()
	s, err := Open(dir, clusterOpts(fleet))
	if err != nil {
		t.Fatal(err)
	}
	if err := s.CreateBucket(ctx, "media"); err != nil {
		t.Fatal(err)
	}

	data := make([]byte, 3<<20)
	if _, err := rand.Read(data); err != nil {
		t.Fatal(err)
	}
	obj, err := s.PutObject(ctx, "media", "big.bin", bytes.NewReader(data), int64(len(data)), PutOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if fleet.puts.Load() == 0 {
		t.Fatal("no shard PUTs reached the nodes")
	}
	// No local chunk files.
	localChunks := 0
	_ = filepath.Walk(filepath.Join(dir, "chunks"), func(_ string, info os.FileInfo, err error) error {
		if err == nil && !info.IsDir() {
			localChunks++
		}
		return nil
	})
	if localChunks != 0 {
		t.Fatalf("%d local chunk files written in cluster mode", localChunks)
	}
	if got := getAll(t, s, "media", "big.bin"); !bytes.Equal(got, data) {
		t.Fatal("get mismatch")
	}
	// Range read through cluster.
	_, rc, err := s.GetObject(ctx, "media", "big.bin", "", 1000, 5000)
	if err != nil {
		t.Fatal(err)
	}
	ranged, _ := io.ReadAll(rc)
	rc.Close()
	if !bytes.Equal(ranged, data[1000:6000]) {
		t.Fatal("range mismatch")
	}
	// Stats: stored = shard bytes > logical (k+m)/k = 1.5x approx.
	st, err := s.Stats(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if st.StoredBytes <= st.LogicalBytes || st.Chunks == 0 {
		t.Fatalf("stats logical=%d stored=%d chunks=%d", st.LogicalBytes, st.StoredBytes, st.Chunks)
	}
	t.Logf("stats logical=%d stored=%d ratio=%.2f chunks=%d etag=%s",
		st.LogicalBytes, st.StoredBytes, float64(st.StoredBytes)/float64(st.LogicalBytes), st.Chunks, obj.ETag[:8])

	// Dedup: second put of identical content uploads nothing.
	before := fleet.puts.Load()
	if _, err := s.PutObject(ctx, "media", "big-copy.bin", bytes.NewReader(data), int64(len(data)), PutOptions{}); err != nil {
		t.Fatal(err)
	}
	if fleet.puts.Load() != before {
		t.Fatalf("dedup put uploaded %d shards", fleet.puts.Load()-before)
	}
	// Inline objects never touch the cluster.
	if _, err := s.PutObject(ctx, "media", "small.txt", strings.NewReader("tiny"), 4, PutOptions{}); err != nil {
		t.Fatal(err)
	}
	if fleet.puts.Load() != before {
		t.Fatal("inline put touched cluster")
	}
	if got := getAll(t, s, "media", "small.txt"); string(got) != "tiny" {
		t.Fatalf("inline get %q", got)
	}

	// Scrub clean, then corrupt one shard file on disk: get still correct
	// (reconstruction), RepairChunks rewrites the bad shard.
	if checked, corrupt, err := s.Scrub(ctx); err != nil || corrupt != 0 || checked == 0 {
		t.Fatalf("scrub checked=%d corrupt=%d err=%v", checked, corrupt, err)
	}
	hashes, err := s.ObjectChunks(ctx, "media", "big.bin", "")
	if err != nil || len(hashes) == 0 {
		t.Fatalf("ObjectChunks %v %v", hashes, err)
	}
	corrupted := corruptOneShard(t, fleet, hashes[0])
	if got := getAll(t, s, "media", "big.bin"); !bytes.Equal(got, data) {
		t.Fatal("get after shard corruption mismatch")
	}
	repaired, err := s.RepairChunks(ctx)
	if err != nil || repaired < 1 {
		t.Fatalf("RepairChunks repaired=%d err=%v (corrupted %s)", repaired, err, corrupted)
	}
	if checked, corrupt, err := s.Scrub(ctx); err != nil || corrupt != 0 {
		t.Fatalf("scrub after repair checked=%d corrupt=%d err=%v", checked, corrupt, err)
	}

	// Kill 2 nodes: get still identical (m=2 tolerance).
	fleet.kill(fleet.nodes[0])
	fleet.kill(fleet.nodes[1])
	if got := getAll(t, s, "media", "big.bin"); !bytes.Equal(got, data) {
		t.Fatal("get with 2 nodes down mismatch")
	}
	// Restart them on the same dirs (new ports -> new URLs would break
	// placement identity, so restart the whole fleet view by reopening
	// with fresh listeners is not equivalent; instead verify delete+GC
	// after bringing nodes back on their original addresses is skipped:
	// GC with nodes down must error and keep chunks known for retry.)
	if err := s.DeleteObject(ctx, "media", "big.bin", ""); err != nil {
		t.Fatal(err)
	}
	if err := s.DeleteObject(ctx, "media", "big-copy.bin", ""); err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.GC(ctx); err == nil {
		t.Fatal("GC with 2 nodes down should error (shard deletion incomplete)")
	}
	// Bring nodes back on original addresses.
	for _, node := range fleet.nodes[:2] {
		restartNode(t, fleet, node)
	}
	reclaimed, _, err := s.GC(ctx)
	if err != nil || reclaimed == 0 {
		t.Fatalf("GC retry reclaimed=%d err=%v", reclaimed, err)
	}
	cc, err := chunkcluster.New(fleet.urls, fleet.token, 4, 2)
	if err != nil {
		t.Fatal(err)
	}
	for _, h := range hashes {
		exists, err := cc.Exists(ctx, h)
		if err != nil || exists {
			t.Fatalf("chunk %s exists=%v err=%v after GC", h, exists, err)
		}
	}

	// Reopen store against same nodes: surviving inline object readable,
	// and a fresh cluster object round-trips.
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s2, err := Open(dir, clusterOpts(fleet))
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()
	if got := getAll(t, s2, "media", "small.txt"); string(got) != "tiny" {
		t.Fatalf("reopen inline get %q", got)
	}
	data2 := make([]byte, 1<<20)
	_, _ = rand.Read(data2)
	if _, err := s2.PutObject(ctx, "media", "again.bin", bytes.NewReader(data2), int64(len(data2)), PutOptions{}); err != nil {
		t.Fatal(err)
	}
	if got := getAll(t, s2, "media", "again.bin"); !bytes.Equal(got, data2) {
		t.Fatal("reopen cluster round-trip mismatch")
	}
}

func restartNode(t *testing.T, f *nodeFleet, node *testNode) {
	t.Helper()
	addr := strings.TrimPrefix(node.url, "http://")
	inner := chunkcluster.NodeHandler(node.dir, f.token)
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPut {
			f.puts.Add(1)
		}
		inner.ServeHTTP(w, r)
	})
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	node.ln = ln
	node.srv = &http.Server{Handler: handler}
	go node.srv.Serve(ln)
}

func corruptOneShard(t *testing.T, f *nodeFleet, hash string) string {
	t.Helper()
	for _, node := range f.nodes {
		entries, _ := os.ReadDir(node.dir)
		for _, e := range entries {
			if strings.HasPrefix(e.Name(), hash+".") && !strings.HasSuffix(e.Name(), ".sha256") {
				path := filepath.Join(node.dir, e.Name())
				data, err := os.ReadFile(path)
				if err != nil {
					t.Fatal(err)
				}
				for i := range data {
					data[i] ^= 0xFF
				}
				if err := os.WriteFile(path, data, 0o644); err != nil {
					t.Fatal(err)
				}
				return path
			}
		}
	}
	t.Fatalf("no shard file for %s", hash)
	return ""
}

func TestClusterOpenValidation(t *testing.T) {
	if _, err := Open(t.TempDir(), Options{ClusterNodes: []string{"http://a", "http://b"}, ClusterK: 4, ClusterM: 2}); err == nil {
		t.Fatal("nodes < k should fail")
	}
	if _, err := Open(t.TempDir(), Options{ClusterNodes: []string{"http://a", "http://b", "http://c", "http://d"}, ClusterK: -1}); err == nil {
		t.Fatal("negative k should fail")
	}
	// Local mode RepairChunks is a no-op.
	s, err := Open(t.TempDir(), Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if n, err := s.RepairChunks(context.Background()); n != 0 || err != nil {
		t.Fatalf("local RepairChunks n=%d err=%v", n, err)
	}
}

// Benchmarks: cluster (6 loopback nodes, k=4 m=2, cache disabled for Get
// so reads really fetch+reconstruct) vs local disk.
func benchClusterStore(b *testing.B) *Store {
	b.Helper()
	fleet := &nodeFleet{token: "tok"}
	for i := 0; i < 6; i++ {
		node := &testNode{dir: b.TempDir()}
		fleet.nodes = append(fleet.nodes, node)
		inner := chunkcluster.NodeHandler(node.dir, fleet.token)
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			b.Fatal(err)
		}
		node.ln = ln
		node.url = "http://" + ln.Addr().String()
		node.srv = &http.Server{Handler: inner}
		go node.srv.Serve(ln)
		fleet.urls = append(fleet.urls, node.url)
	}
	b.Cleanup(func() {
		for _, node := range fleet.nodes {
			node.srv.Close()
		}
	})
	s, err := Open(b.TempDir(), clusterOpts(fleet))
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { s.Close() })
	if err := s.CreateBucket(context.Background(), "bench"); err != nil {
		b.Fatal(err)
	}
	return s
}

func benchmarkPutStore(b *testing.B, s *Store, size int) {
	ctx := context.Background()
	data := benchData(b, size)
	b.SetBytes(int64(size))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		data[0] = byte(i)
		if size > 1 {
			data[size/2] = byte(i >> 8)
		}
		if _, err := s.PutObject(ctx, "bench", "obj", bytes.NewReader(data), int64(size), PutOptions{}); err != nil {
			b.Fatal(err)
		}
	}
}

func benchmarkGetStore(b *testing.B, s *Store, size int) {
	ctx := context.Background()
	data := benchData(b, size)
	if _, err := s.PutObject(ctx, "bench", "obj", bytes.NewReader(data), int64(size), PutOptions{}); err != nil {
		b.Fatal(err)
	}
	b.SetBytes(int64(size))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, rc, err := s.GetObject(ctx, "bench", "obj", "", 0, -1)
		if err != nil {
			b.Fatal(err)
		}
		if _, err := io.Copy(io.Discard, rc); err != nil {
			b.Fatal(err)
		}
		rc.Close()
	}
}

func BenchmarkPut1MBCluster(b *testing.B)  { benchmarkPutStore(b, benchClusterStore(b), 1<<20) }
func BenchmarkPut16MBCluster(b *testing.B) { benchmarkPutStore(b, benchClusterStore(b), 16<<20) }
func BenchmarkGet1MBCluster(b *testing.B)  { benchmarkGetStore(b, benchClusterStore(b), 1<<20) }
func BenchmarkGet16MBCluster(b *testing.B) { benchmarkGetStore(b, benchClusterStore(b), 16<<20) }
func BenchmarkGet1MBLocalNoCache(b *testing.B) {
	benchmarkGetStore(b, benchStoreOpts(b, Options{CacheBytes: -1}), 1<<20)
}
func BenchmarkGet16MBLocalNoCache(b *testing.B) {
	benchmarkGetStore(b, benchStoreOpts(b, Options{CacheBytes: -1}), 16<<20)
}
