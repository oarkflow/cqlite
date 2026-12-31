package velocitybench

import (
	"database/sql"
	"fmt"
	"math/rand"
	"sort"
	"strings"
	"testing"

	_ "github.com/oarkflow/cqlite/driver"
	_ "github.com/oarkflow/velocity/pkg/sqldriver"
	"github.com/oarkflow/velocity/v2/api"
	vsql "github.com/oarkflow/velocity/v2/plugins/sql"
)

// All engines are driven through database/sql with the same statements.
type sqlSpec struct {
	name, class string
	open        func(tb testing.TB, dir string) (*sql.DB, func())
}

func openCQSQL(sync string) func(testing.TB, string) (*sql.DB, func()) {
	return func(tb testing.TB, dir string) (*sql.DB, func()) {
		d, err := sql.Open("cqlite", "file:"+dir+"/app.cq?mode=rwc&_synchronous="+sync)
		must(tb, err)
		return d, func() { d.Close() }
	}
}

func openV2SQL(class string) func(testing.TB, string) (*sql.DB, func()) {
	return func(tb testing.TB, dir string) (*sql.DB, func()) {
		k := bootV2(tb, dir, class, "sql")
		d, err := vsql.Open(lookup[api.SQLEngine](tb, k, "sql").(*vsql.Engine))
		must(tb, err)
		return d, func() { d.Close(); k.Shutdown(ctx) }
	}
}

func openV1SQL(tb testing.TB, dir string) (*sql.DB, func()) {
	// v1 caches query results by default; cQlite and v2 are run without one.
	d, err := sql.Open("velocity", dir+"?query_cache=false")
	must(tb, err)
	return d, func() { d.Close() }
}

var sqlSpecs = []sqlSpec{
	{"cqlite", fsync, openCQSQL("FULL")},
	{"vel-v2", fsync, openV2SQL(fsync)},
	{"cqlite", nosync, openCQSQL("OFF")},
	{"vel-v2", nosync, openV2SQL(nosync)},
	{"vel-v1", nosync, openV1SQL},
}

const nUsers, nOrders = 10_000, 20_000

func exec(tb testing.TB, d *sql.DB, q string, args ...any) {
	tb.Helper()
	if _, err := d.Exec(q, args...); err != nil {
		tb.Fatalf("%s: %v", q, err)
	}
}

// Velocity v2 indexes every column automatically; the others get the matching
// indexes declared so write and read costs cover the same work.
func schema(tb testing.TB, name string, d *sql.DB) {
	exec(tb, d, "CREATE TABLE users (id INTEGER PRIMARY KEY, email TEXT, age INTEGER, city TEXT)")
	exec(tb, d, "CREATE TABLE orders (id INTEGER PRIMARY KEY, user_id INTEGER, amount INTEGER)")
	if name == "cqlite" {
		for _, q := range []string{
			"CREATE INDEX ix_email ON users (email)",
			"CREATE INDEX ix_age ON users (age)",
			"CREATE INDEX ix_city ON users (city)",
			"CREATE INDEX ix_uid ON orders (user_id)",
			"CREATE INDEX ix_amount ON orders (amount)",
		} {
			exec(tb, d, q)
		}
	}
}

const insUser = "INSERT INTO users (id, email, age, city) VALUES (?, ?, ?, ?)"

func userArgs(i int) []any {
	return []any{int64(i), fmt.Sprintf("u%d@example.com", i), int64(18 + i%60), fmt.Sprintf("city%02d", i%20)}
}

func seed(tb testing.TB, d *sql.DB) {
	load := func(n int, q string, args func(int) []any) {
		for start := 0; start < n; start += 1000 {
			tx, err := d.Begin()
			must(tb, err)
			for i := start; i < min(start+1000, n); i++ {
				if _, err := tx.Exec(q, args(i)...); err != nil {
					tb.Fatal(err)
				}
			}
			must(tb, tx.Commit())
		}
	}
	load(nUsers, insUser, userArgs)
	load(nOrders, "INSERT INTO orders (id, user_id, amount) VALUES (?, ?, ?)", func(i int) []any {
		return []any{int64(i), int64(i % nUsers), int64(i % 997)}
	})
}

type query struct {
	name, sql string
	args      func(r *rand.Rand) []any
}

var queries = []query{
	{"pk", "SELECT email, age FROM users WHERE id = ?", func(r *rand.Rand) []any { return []any{int64(r.Intn(nUsers))} }},
	{"index_eq", "SELECT id FROM users WHERE email = ?", func(r *rand.Rand) []any { return []any{fmt.Sprintf("u%d@example.com", r.Intn(nUsers))} }},
	{"range", "SELECT id, age FROM users WHERE age > ? AND age < ?", func(*rand.Rand) []any { return []any{int64(30), int64(33)} }},
	{"scan_count", "SELECT COUNT(*) FROM users WHERE city <> ?", func(*rand.Rand) []any { return []any{"city03"} }},
	{"group_by", "SELECT city, COUNT(*), SUM(age) FROM users GROUP BY city", func(*rand.Rand) []any { return nil }},
	{"join_agg", "SELECT users.city, SUM(orders.amount) FROM users INNER JOIN orders ON orders.user_id = users.id GROUP BY users.city", func(*rand.Rand) []any { return nil }},
	{"join_point", "SELECT users.email, orders.amount FROM users INNER JOIN orders ON orders.user_id = users.id WHERE users.id = ?", func(r *rand.Rand) []any { return []any{int64(r.Intn(nUsers))} }},
	{"order_limit", "SELECT id, amount FROM orders ORDER BY amount DESC, id LIMIT 10", func(*rand.Rand) []any { return nil }},
}

// run drains the result, returning one string per row.
func run(d *sql.DB, q string, args []any, keep bool) (int, []string, error) {
	rows, err := d.Query(q, args...)
	if err != nil {
		return 0, nil, err
	}
	defer rows.Close()
	cols, err := rows.Columns()
	if err != nil {
		return 0, nil, err
	}
	vals, ptrs := make([]any, len(cols)), make([]any, len(cols))
	for i := range vals {
		ptrs[i] = &vals[i]
	}
	n, out := 0, []string(nil)
	for rows.Next() {
		if err := rows.Scan(ptrs...); err != nil {
			return 0, nil, err
		}
		n++
		if keep {
			parts := make([]string, len(vals))
			for i, v := range vals {
				if b, ok := v.([]byte); ok {
					v = string(b)
				}
				parts[i] = fmt.Sprint(v)
			}
			sort.Strings(parts)
			out = append(out, strings.Join(parts, "|"))
		}
	}
	return n, out, rows.Err()
}

func TestSQLSameResults(t *testing.T) {
	want := map[string]string{}
	for _, s := range sqlSpecs {
		if s.class != nosync {
			continue
		}
		d, stop := s.open(t, t.TempDir())
		schema(t, s.name, d)
		seed(t, d)
		for _, q := range queries {
			_, got, err := run(d, q.sql, q.args(rand.New(rand.NewSource(3))), true)
			sort.Strings(got)
			res := strings.Join(got, "\n")
			if err != nil {
				res = "error: " + err.Error()
			}
			if s.name == "cqlite" {
				if err != nil || len(got) == 0 {
					t.Fatalf("cqlite %s: %d rows, %v", q.name, len(got), err)
				}
				want[q.name] = res
				continue
			}
			if res != want[q.name] {
				t.Errorf("%s disagrees with cqlite on %s: %d rows %.200q want %.200q", s.name, q.name, len(got), res, want[q.name])
			}
		}
		stop()
	}
}

func BenchmarkSQLRead(b *testing.B) {
	for _, s := range sqlSpecs {
		if s.class != nosync {
			continue
		}
		d, stop := s.open(b, keepTB{b, "sql" + s.name}.TempDir())
		schema(b, s.name, d)
		seed(b, d)
		for _, q := range queries {
			// Skip statements this engine answers wrongly or not at all.
			_, got, err := run(d, q.sql, q.args(rand.New(rand.NewSource(3))), true)
			b.Run("op="+q.name+"/engine="+s.name, func(b *testing.B) {
				if err != nil || len(got) == 0 {
					b.Skipf("unsupported: %v", err)
				}
				r := rand.New(rand.NewSource(11))
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					if _, _, err := run(d, q.sql, q.args(r), false); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
		stop()
	}
}

func BenchmarkSQLWrite(b *testing.B) {
	for _, s := range sqlSpecs {
		suffix := "/class=" + s.class + "/engine=" + s.name
		fresh := func(b *testing.B) (*sql.DB, func()) {
			d, stop := s.open(b, b.TempDir())
			schema(b, s.name, d)
			return d, stop
		}
		b.Run("op=insert"+suffix, func(b *testing.B) {
			d, stop := fresh(b)
			defer stop()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				exec(b, d, insUser, userArgs(i)...)
			}
			b.StopTimer()
		})
		b.Run("op=txn100"+suffix, func(b *testing.B) {
			d, stop := fresh(b)
			defer stop()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				tx, err := d.Begin()
				must(b, err)
				for j := 0; j < 100; j++ {
					if _, err := tx.Exec(insUser, userArgs(i*100+j)...); err != nil {
						b.Fatal(err)
					}
				}
				must(b, tx.Commit())
			}
			b.StopTimer()
		})
		b.Run("op=update_pk"+suffix, func(b *testing.B) {
			d, stop := fresh(b)
			defer stop()
			for i := 0; i < 1000; i++ {
				exec(b, d, insUser, userArgs(i)...)
			}
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				exec(b, d, "UPDATE users SET age = ? WHERE id = ?", int64(i%90), int64(i%1000))
			}
			b.StopTimer()
		})
	}
}
