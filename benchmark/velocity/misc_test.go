package velocitybench

import (
	"bytes"
	"fmt"
	"math"
	"math/rand"
	"sort"
	"strings"
	"sync"
	"testing"

	cqlite "github.com/oarkflow/cqlite"
	cqerasure "github.com/oarkflow/cqlite/erasure"
	"github.com/oarkflow/cqlite/graph"
	"github.com/oarkflow/cqlite/objectstore"
	"github.com/oarkflow/cqlite/platform"
	"github.com/oarkflow/velocity/v2/api"
	velerasure "github.com/oarkflow/velocity/v2/plugins/erasure"
)

// ---- secrets ----

func BenchmarkSecret(b *testing.B) {
	val := value(1, 128)
	type engine struct {
		name, class string
		open        func(b *testing.B) (set func(string) error, get func(string) ([]byte, error), stop func())
	}
	v2 := func(class string) engine {
		return engine{"vel-v2", class, func(b *testing.B) (func(string) error, func(string) ([]byte, error), func()) {
			k := bootV2(b, b.TempDir(), class, "crypto-fips", "secret")
			s := lookup[api.SecretService](b, k, "secret")
			return func(n string) error { _, err := s.Set(ctx, n, val); return err },
				func(n string) ([]byte, error) { return s.Get(ctx, n, 0) },
				func() { k.Shutdown(ctx) }
		}}
	}
	engines := []engine{
		{"cqlite", fsync, func(b *testing.B) (func(string) error, func(string) ([]byte, error), func()) {
			s, err := objectstore.Open(b.TempDir(), objectstore.Options{})
			must(b, err)
			p, err := platform.Open(b.TempDir(), s)
			must(b, err)
			return func(n string) error { _, err := p.SecretSet(ctx, n, val); return err },
				func(n string) ([]byte, error) { return p.SecretGet(ctx, n, 0) },
				func() { p.Close(); s.Close() }
		}},
		v2(fsync), v2(powerloss),
	}
	for _, e := range engines {
		b.Run("op=set/class="+e.class+"/engine="+e.name, func(b *testing.B) {
			set, _, stop := e.open(b)
			defer stop()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if err := set(fmt.Sprintf("s%08d", i)); err != nil {
					b.Fatal(err)
				}
			}
			b.StopTimer()
		})
		b.Run("op=get/class="+e.class+"/engine="+e.name, func(b *testing.B) {
			set, get, stop := e.open(b)
			defer stop()
			for i := 0; i < 1000; i++ {
				must(b, set(fmt.Sprintf("s%08d", i)))
			}
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				got, err := get(fmt.Sprintf("s%08d", i%1000))
				if err != nil || !bytes.Equal(got, val) {
					b.Fatal("bad secret", err)
				}
			}
			b.StopTimer()
		})
	}
}

// ---- full-text search ----

var vocab = func() []string {
	v := make([]string, 500)
	for i := range v {
		v[i] = fmt.Sprintf("word%03d", i)
	}
	return v
}()

func doc(i int) string {
	r := rand.New(rand.NewSource(int64(i)))
	z := rand.NewZipf(r, 1.2, 1, uint64(len(vocab)-1))
	w := make([]string, 60)
	for j := range w {
		w[j] = vocab[z.Uint64()]
	}
	return strings.Join(w, " ")
}

type fts interface {
	Index(id int, body string) error
	Query(q string, limit int) ([]string, error)
	Close()
}

type cqFTS struct{ d *cqlite.DB }

func (e cqFTS) Index(id int, body string) error {
	_, err := e.d.Exec(ctx, "INSERT INTO docs (id, body) VALUES (?, ?)", int64(id), body)
	return err
}
func (e cqFTS) Query(q string, limit int) ([]string, error) {
	// The term is a literal: a bound "MATCH ?" returns every row (see
	// TestKnownDifferences).
	rows, err := e.d.Query(ctx, "SELECT id FROM docs WHERE docs MATCH '"+strings.ReplaceAll(q, "'", "''")+"' ORDER BY rank LIMIT ?", int64(limit))
	if err != nil {
		return nil, err
	}
	var out []string
	for {
		row, ok := rows.Next()
		if !ok {
			return out, nil
		}
		out = append(out, fmt.Sprint(row[0]))
	}
}
func (e cqFTS) Close() { e.d.Close() }

type velFTS struct {
	s    api.SearchIndex
	stop func() error
}

func (e velFTS) Index(id int, body string) error {
	return e.s.Index(ctx, fmt.Sprint(id), map[string]any{"body": body})
}
func (e velFTS) Query(q string, limit int) ([]string, error) {
	hits, err := e.s.Query(ctx, q, limit)
	out := make([]string, len(hits))
	for i, h := range hits {
		out[i] = h.Key
	}
	return out, err
}
func (e velFTS) Close() { e.stop() }

var ftsSpecs = []struct {
	name, class string
	open        func(tb testing.TB) fts
}{
	{"cqlite-fts5", fsync, openCQFTS(cqlite.SyncFull)},
	{"vel-v2", fsync, openVelFTS(fsync)},
	{"cqlite-fts5", nosync, openCQFTS(cqlite.SyncOff)},
	{"vel-v2", nosync, openVelFTS(nosync)},
}

func openCQFTS(p cqlite.SyncPolicy) func(testing.TB) fts {
	return func(tb testing.TB) fts {
		d, err := cqlite.Open(tb.TempDir()+"/f.cq", cqlite.Options{SyncPolicy: p})
		must(tb, err)
		_, err = d.Exec(ctx, "CREATE VIRTUAL TABLE docs USING fts5(id UNINDEXED, body)")
		must(tb, err)
		return cqFTS{d}
	}
}

func openVelFTS(class string) func(testing.TB) fts {
	return func(tb testing.TB) fts {
		k := bootV2(tb, tb.TempDir(), class, "search")
		return velFTS{lookup[api.SearchIndex](tb, k, "search.fulltext"), func() error { return k.Shutdown(ctx) }}
	}
}

const nDocs = 2000

var ftsQueries = []struct{ name, q string }{
	{"term_common", "word001"},
	{"term_rare", "word200"},
	{"two_terms", "word003 word010"},
	{"phrase", `"word000 word001"`},
}

func TestFTSSameResults(t *testing.T) {
	counts := map[string]map[string]int{}
	for _, s := range ftsSpecs[2:] {
		e := s.open(t)
		for i := 1; i <= nDocs; i++ {
			must(t, e.Index(i, doc(i)))
		}
		counts[s.name] = map[string]int{}
		for _, q := range ftsQueries {
			got, err := e.Query(q.q, 1_000_000)
			must(t, err)
			counts[s.name][q.name] = len(got)
		}
		e.Close()
	}
	for _, q := range ftsQueries {
		a, b := counts["cqlite-fts5"][q.name], counts["vel-v2"][q.name]
		t.Logf("%s: cqlite matched %d docs, velocity %d", q.name, a, b)
		if a != b {
			t.Errorf("%s: match counts differ", q.name)
		}
	}
}

func BenchmarkFTSIndex(b *testing.B) {
	for _, s := range ftsSpecs {
		b.Run("class="+s.class+"/engine="+s.name, func(b *testing.B) {
			e := s.open(b)
			defer e.Close()
			body := doc(1)
			b.ResetTimer()
			for i := 1; i <= b.N; i++ {
				if err := e.Index(i, body); err != nil {
					b.Fatal(err)
				}
			}
			b.StopTimer()
		})
	}
}

func BenchmarkFTSQuery(b *testing.B) {
	for _, s := range ftsSpecs[2:] {
		e := s.open(b)
		for i := 1; i <= nDocs; i++ {
			must(b, e.Index(i, doc(i)))
		}
		for _, q := range ftsQueries {
			b.Run("op="+q.name+"/engine="+s.name, func(b *testing.B) {
				b.ReportAllocs()
				for i := 0; i < b.N; i++ {
					got, err := e.Query(q.q, 10)
					if err != nil || len(got) == 0 {
						b.Fatal(len(got), err)
					}
				}
			})
		}
		e.Close()
	}
}

// ---- vector search (HNSW) ----

const (
	vecDim = 128
	nVec   = 10_000
)

func vec(seed int) []float32 {
	// 50 clusters, so nearest neighbours are meaningful.
	c := rand.New(rand.NewSource(int64(seed % 50)))
	r := rand.New(rand.NewSource(int64(seed) + 1000))
	v := make([]float32, vecDim)
	for i := range v {
		v[i] = float32(c.NormFloat64() + 0.35*r.NormFloat64())
	}
	return v
}

var corpus = sync.OnceValue(func() [][]float32 {
	out := make([][]float32, nVec)
	for i := range out {
		out[i] = vec(i)
	}
	return out
})

func exactTop(q []float32, k int) map[string]bool {
	type d struct {
		id   int
		dist float64
	}
	all := make([]d, nVec)
	for i := range all {
		v := corpus()[i]
		var dot, a, b float64
		for j := range v {
			dot += float64(v[j]) * float64(q[j])
			a += float64(v[j]) * float64(v[j])
			b += float64(q[j]) * float64(q[j])
		}
		all[i] = d{i, 1 - dot/math.Sqrt(a*b)}
	}
	sort.Slice(all, func(i, j int) bool { return all[i].dist < all[j].dist })
	out := map[string]bool{}
	for _, x := range all[:k] {
		out[fmt.Sprint(x.id)] = true
	}
	return out
}

func openVectors(tb testing.TB, name string) (search func([]float32) ([]string, error), stop func()) {
	if name == "vel-v2" {
		k := bootV2(tb, tb.TempDir(), nosync, "search")
		ix := lookup[api.VectorIndex](tb, k, "search.vector")
		for i := 0; i < nVec; i++ {
			must(tb, ix.Upsert(ctx, fmt.Sprint(i), vec(i), nil))
		}
		return func(q []float32) ([]string, error) {
			hits, err := ix.Search(ctx, q, 10)
			out := make([]string, len(hits))
			for i, h := range hits {
				out[i] = h.Key
			}
			return out, err
		}, func() { k.Shutdown(ctx) }
	}
	d, err := cqlite.Open(tb.TempDir()+"/v.cq", cqlite.Options{SyncPolicy: cqlite.SyncOff})
	must(tb, err)
	_, err = d.Exec(ctx, "CREATE TABLE v (id INTEGER PRIMARY KEY, emb TEXT)")
	must(tb, err)
	tx, err := d.Begin(ctx, cqlite.TxOptions{})
	must(tb, err)
	for i := 0; i < nVec; i++ {
		s := strings.ReplaceAll(fmt.Sprint(vec(i)), " ", ",")
		_, err = tx.Exec(ctx, "INSERT INTO v VALUES (?, ?)", int64(i), s)
		must(tb, err)
	}
	must(tb, tx.Commit())
	must(tb, d.BuildVectorIndex(ctx, "ix", "v", "emb", "cosine"))
	return func(q []float32) ([]string, error) {
		hits, err := d.SearchVector("ix", q, 10)
		out := make([]string, len(hits))
		for i, h := range hits {
			out[i] = fmt.Sprint(h.RowID)
		}
		return out, err
	}, func() { d.Close() }
}

func BenchmarkVectorSearch(b *testing.B) {
	qs := make([][]float32, 100)
	truth := make([]map[string]bool, len(qs))
	for i := range qs {
		qs[i] = vec(nVec + i)
		truth[i] = exactTop(qs[i], 10)
	}
	for _, name := range []string{"cqlite", "vel-v2"} {
		search, stop := openVectors(keepTB{b, "vec" + name}, name)
		found := 0
		for i, q := range qs {
			got, err := search(q)
			must(b, err)
			for _, id := range got {
				if truth[i][id] {
					found++
				}
			}
		}
		recall := float64(found) / float64(10*len(qs))
		b.Run("engine="+name, func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				if _, err := search(qs[i%len(qs)]); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(recall, "recall@10")
		})
		stop()
	}
}

// ---- graph traversal ----

const nNodes = 5000

func edges(i int) []int {
	r := rand.New(rand.NewSource(int64(i)))
	return []int{r.Intn(nNodes), r.Intn(nNodes), r.Intn(nNodes)}
}

func openGraph(tb testing.TB, name string) (walk func(start, depth int) ([]string, error), stop func()) {
	if name == "vel-v2" {
		k := bootV2(tb, tb.TempDir(), nosync, "search")
		g := lookup[api.GraphStore](tb, k, "search.graph")
		for i := 0; i < nNodes; i++ {
			must(tb, g.AddEntity(ctx, fmt.Sprintf("n%d", i), nil))
		}
		for i := 0; i < nNodes; i++ {
			for _, to := range edges(i) {
				must(tb, g.AddRelation(ctx, fmt.Sprintf("n%d", i), fmt.Sprintf("n%d", to), "E", nil))
			}
		}
		return func(s, depth int) ([]string, error) { return g.Traverse(ctx, fmt.Sprintf("n%d", s), depth) },
			func() { k.Shutdown(ctx) }
	}
	d, err := cqlite.Open(tb.TempDir()+"/g.cq", cqlite.Options{SyncPolicy: cqlite.SyncOff})
	must(tb, err)
	g, err := graph.Open(ctx, d, "g")
	must(tb, err)
	for i := 0; i < nNodes; i++ {
		must(tb, g.PutNode(ctx, int64(i+1), "N", map[string]any{"name": fmt.Sprintf("n%d", i)}))
	}
	for i := 0; i < nNodes; i++ {
		for _, to := range edges(i) {
			_, err := g.AddEdge(ctx, int64(i+1), int64(to+1), "E", nil)
			must(tb, err)
		}
	}
	return func(s, depth int) ([]string, error) {
		rows, err := g.Match(ctx, fmt.Sprintf("MATCH (a:N)-[:E*1..%d]->(b) WHERE id(a) = $s RETURN DISTINCT b.name", depth),
			map[string]any{"s": int64(s + 1)}) // start by id, as Velocity does
		if err != nil {
			return nil, err
		}
		// Velocity includes the start node; do the same.
		out := []string{fmt.Sprintf("n%d", s)}
		for {
			row, ok := rows.Next()
			if !ok {
				return out, nil
			}
			if n := fmt.Sprint(row[0]); n != out[0] {
				out = append(out, n)
			}
		}
	}, func() { d.Close() }
}

func TestGraphSameResults(t *testing.T) {
	a, stopA := openGraph(t, "cqlite")
	defer stopA()
	b, stopB := openGraph(t, "vel-v2")
	defer stopB()
	for _, depth := range []int{1, 3} {
		for s := 0; s < 20; s++ {
			x, err := a(s, depth)
			must(t, err)
			y, err := b(s, depth)
			must(t, err)
			sort.Strings(x)
			sort.Strings(y)
			if strings.Join(x, ",") != strings.Join(y, ",") {
				t.Fatalf("depth %d start %d: cqlite %d nodes, velocity %d", depth, s, len(x), len(y))
			}
		}
	}
}

func BenchmarkGraph(b *testing.B) {
	for _, name := range []string{"cqlite", "vel-v2"} {
		walk, stop := openGraph(keepTB{b, "graph" + name}, name)
		for _, depth := range []int{1, 3, 5} {
			b.Run(fmt.Sprintf("depth=%d/engine=%s", depth, name), func(b *testing.B) {
				b.ReportAllocs()
				for i := 0; i < b.N; i++ {
					if got, err := walk(i%500, depth); err != nil || len(got) == 0 {
						b.Fatal(err)
					}
				}
			})
		}
		stop()
	}
}

// ---- erasure coding, 8 data + 4 parity ----

func BenchmarkErasure(b *testing.B) {
	data := value(1, 1<<20)
	codec, err := velerasure.NewCodec(velerasure.Config{DataShards: 8, ParityShards: 4})
	must(b, err)
	drop := func(s [][]byte) [][]byte {
		s = append([][]byte(nil), s...)
		s[0], s[2], s[5], s[7] = nil, nil, nil, nil
		return s
	}
	impls := []struct {
		name string
		enc  func() ([][]byte, error)
		dec  func([][]byte) ([]byte, error)
	}{
		{"cqlite", func() ([][]byte, error) { return cqerasure.Encode(data, 8, 4) },
			func(s [][]byte) ([]byte, error) { return cqerasure.Reconstruct(s, 8, 4) }},
		{"vel-v2", func() ([][]byte, error) { return codec.Encode(data) },
			func(s [][]byte) ([]byte, error) { return codec.Decode(s, len(data)) }},
	}
	for _, im := range impls {
		b.Run("op=encode/engine="+im.name, func(b *testing.B) {
			b.SetBytes(1 << 20)
			for i := 0; i < b.N; i++ {
				_, err := im.enc()
				must(b, err)
			}
		})
		shards, err := im.enc()
		must(b, err)
		b.Run("op=reconstruct4/engine="+im.name, func(b *testing.B) {
			b.SetBytes(1 << 20)
			for i := 0; i < b.N; i++ {
				got, err := im.dec(drop(shards))
				if err != nil || !bytes.Equal(got[:len(data)], data) {
					b.Fatal("bad reconstruction", err)
				}
			}
		})
	}
}

// ---- tamper-evident audit log ----

func BenchmarkAudit(b *testing.B) {
	cqLog := func(b *testing.B) (func(int), func() error, func()) {
		path := b.TempDir() + "/audit.log"
		l, err := cqlite.NewFileAuditLogger(path)
		must(b, err)
		return func(i int) {
				l.LogAudit(cqlite.AuditEvent{Action: "read", SQL: fmt.Sprintf("doc/%d", i)})
			}, func() error {
				if err := l.Err(); err != nil {
					return err
				}
				_, err := cqlite.VerifyAuditLog(path)
				return err
			}, func() { l.Close() }
	}
	velLog := func(b *testing.B) (func(int), func() error, func()) {
		k := bootV2(b, b.TempDir(), powerloss, "compliance")
		c := lookup[api.ComplianceService](b, k, "compliance")
		return func(i int) {
			must(b, c.Record(ctx, api.AuditEvent{Actor: "u", Action: "read", Resource: fmt.Sprintf("doc/%d", i)}))
		}, func() error { return c.VerifyChain(ctx) }, func() { k.Shutdown(ctx) }
	}
	for _, e := range []struct {
		name string
		open func(*testing.B) (func(int), func() error, func())
	}{{"cqlite", cqLog}, {"vel-v2", velLog}} {
		b.Run("op=append/class=powerloss/engine="+e.name, func(b *testing.B) {
			add, verify, stop := e.open(b)
			defer stop()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				add(i)
			}
			b.StopTimer()
			must(b, verify())
		})
		b.Run("op=verify1000/engine="+e.name, func(b *testing.B) {
			add, verify, stop := e.open(b)
			defer stop()
			for i := 0; i < 1000; i++ {
				add(i)
			}
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				must(b, verify())
			}
			b.StopTimer()
		})
	}
}

// BenchmarkFTSQueryAfterWrite times a query that follows a write, so neither
// side can answer from results it kept. Run with a fixed -benchtime, e.g. 30x:
// the untimed write dominates otherwise.
func BenchmarkFTSQueryAfterWrite(b *testing.B) {
	for _, s := range ftsSpecs[2:] {
		e := s.open(b)
		next := 1
		for ; next <= nDocs; next++ {
			must(b, e.Index(next, doc(next)))
		}
		for _, q := range ftsQueries {
			b.Run("op="+q.name+"/engine="+s.name, func(b *testing.B) {
				for i := 0; i < b.N; i++ {
					b.StopTimer()
					must(b, e.Index(next, doc(next)))
					next++
					b.StartTimer()
					got, err := e.Query(q.q, 10)
					if err != nil || len(got) == 0 {
						b.Fatal(len(got), err)
					}
				}
			})
		}
		e.Close()
	}
}
