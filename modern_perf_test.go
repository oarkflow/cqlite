package cqlite

// Equivalence tests for the allocation fast paths in the modern layer:
// search functions, inline RLS enforcement, inline QueryAsOf, the fast
// change-log JSON decoder, the flat query cache and time_bucket parsing.
// Each fast path must produce exactly what the general path produced.

import (
	"fmt"
	"math"
	"reflect"
	"strings"
	"testing"
	"time"
	"unicode"
)

// Reference implementations (the original algorithms).

func refWords(s string) []string {
	return strings.FieldsFunc(strings.ToLower(s), func(r rune) bool { return !unicode.IsLetter(r) && !unicode.IsDigit(r) })
}

func refTextScore(text, query string) float64 {
	tf := map[string]int{}
	for _, w := range refWords(text) {
		tf[w]++
	}
	q := refWords(query)
	if len(q) == 0 {
		return 0
	}
	sum := 0.0
	for _, w := range q {
		n := float64(tf[w])
		sum += n / (n + 1)
	}
	return sum / float64(len(q))
}

func refLevenshtein(a, b string) int {
	ra, rb := []rune(strings.ToLower(a)), []rune(strings.ToLower(b))
	prev := make([]int, len(rb)+1)
	for j := range prev {
		prev[j] = j
	}
	for i := 1; i <= len(ra); i++ {
		cur := make([]int, len(rb)+1)
		cur[0] = i
		for j := 1; j <= len(rb); j++ {
			cost := 1
			if ra[i-1] == rb[j-1] {
				cost = 0
			}
			cur[j] = int(math.Min(float64(prev[j]+1), math.Min(float64(cur[j-1]+1), float64(prev[j-1]+cost))))
		}
		prev = cur
	}
	return prev[len(rb)]
}

func TestSearchFastPathEquivalence(t *testing.T) {
	texts := []string{
		"Wireless NOISE cancelling headphones, model 42!",
		"a b a b a",
		"",
		"---",
		"Café Über naïve résumé", // non-ASCII: general path
		"İSTANBUL ısparta",
		strings.Repeat("headphones ", 30),
		"x1 y2 x1 X1",
	}
	queries := []string{"noise headphones", "a a b", "", "café", "x1", "one two three four five six seven eight nine ten eleven twelve thirteen fourteen fifteen sixteen seventeen"}
	for _, text := range texts {
		for _, q := range queries {
			got, err := fnTextScore([]any{text, q})
			if err != nil {
				t.Fatal(err)
			}
			if want := refTextScore(text, q); got != want {
				t.Errorf("text_score(%q, %q) = %v, want %v", text, q, got, want)
			}
		}
	}
	// []byte arguments take the same fast path.
	if got, _ := fnTextScore([]any{[]byte("Noise noise"), []byte("noise")}); got != float64(2)/3 {
		t.Errorf("text_score []byte = %v", got)
	}
	if got, _ := fnTextScore([]any{nil, "x"}); got != nil {
		t.Errorf("text_score NULL = %v", got)
	}

	pairs := [][2]string{
		{"kitten", "sitting"}, {"", ""}, {"abc", ""}, {"ABC", "abc"},
		{"héllo", "hello"}, {"İstanbul", "istanbul"}, {strings.Repeat("a", 200), strings.Repeat("a", 199) + "b"},
		{"flaw", "lawn"}, {"gumbo", "gambol"},
	}
	for _, pr := range pairs {
		got, err := fnLevenshtein([]any{pr[0], pr[1]})
		if err != nil {
			t.Fatal(err)
		}
		if want := int64(refLevenshtein(pr[0], pr[1])); got != want {
			t.Errorf("levenshtein(%q, %q) = %v, want %v", pr[0], pr[1], got, want)
		}
	}

	fuzzy := []struct {
		text, word string
		k          int64
	}{
		{"wireless headphones", "hedphones", 2},
		{"wireless headphones", "hedphones", 0},
		{"wireless headphones", "HEADPHONES", 0},
		{"café au lait", "cafe", 1},
		{"a b c", "x", 1},
		{"hello world", "hello world", 0}, // target with a space never matches a word
		{"hello", "hello", -1},
		{"", "x", 3},
	}
	for _, f := range fuzzy {
		got, err := fnFuzzyMatch([]any{f.text, f.word, f.k})
		if err != nil {
			t.Fatal(err)
		}
		want := int64(0)
		target := strings.ToLower(f.word)
		for _, w := range refWords(f.text) {
			if abs(len(w)-len(target)) <= int(f.k) && refLevenshtein(w, target) <= int(f.k) {
				want = 1
			}
		}
		if got != want {
			t.Errorf("fuzzy_match(%q, %q, %d) = %v, want %v", f.text, f.word, f.k, got, want)
		}
	}

	// similarity: values and error shapes match vector.Parse/CosineDistance.
	for _, pr := range [][2]string{
		{"[1,0,0]", "[1,0,0]"}, {"[0.9, 0.1, 0]", "[1,0,0]"}, {"[-1,2]", "[3,-4]"},
		{" [ 1e2 , -2.5 ] ", "[1,1]"},
	} {
		got, err := fnSimilarity([]any{pr[0], pr[1]})
		if err != nil {
			t.Fatal(err)
		}
		v, err := callScalarFunc("vector_distance_cosine", []any{pr[0], pr[1]})
		if err != nil {
			t.Fatal(err)
		}
		if want := 1 - toFloat(v); got != want {
			t.Errorf("similarity(%q, %q) = %v, want %v", pr[0], pr[1], got, want)
		}
	}
	for _, pr := range [][2]string{
		{"[]", "[1]"}, {"[1]", "[]"}, {"[1,2]", "[1]"}, {"[0,0]", "[1,1]"},
		{"nope", "[1]"}, {"[1,]", "[1,2]"}, {"[NaN]", "[1]"}, {"[1e999]", "[1]"},
		{"[1,,2]", "[1,2,3]"},
	} {
		_, gotErr := fnSimilarity([]any{pr[0], pr[1]})
		_, wantErr := callScalarFunc("vector_distance_cosine", []any{pr[0], pr[1]})
		if (gotErr == nil) != (wantErr == nil) || (gotErr != nil && gotErr.Error() != wantErr.Error()) {
			t.Errorf("similarity(%q, %q) err = %v, want %v", pr[0], pr[1], gotErr, wantErr)
		}
	}
	// Wider than the stack buffer.
	big := "[" + strings.Repeat("0.5,", 99) + "0.5]"
	if got, err := fnSimilarity([]any{big, big}); err != nil || got != float64(1) {
		t.Errorf("similarity 100d = %v, %v", got, err)
	}
}

func TestInlineRLSEquivalence(t *testing.T) {
	d, ctx := secDB(t)
	s7 := d.Session(SessionConfig{Values: map[string]any{"tenant_id": 7}})
	q := func(sql string, a ...any) string {
		r, err := s7.Query(ctx, sql, a...)
		return ids(t, r, err)
	}
	cases := map[string]string{
		// Inline shapes: point query, star, alias, aggregate, order/limit.
		`SELECT email FROM orders WHERE id = 1`:                      "",   // masked, checked below
		`SELECT email FROM orders WHERE id = 2`:                      "[]", // other tenant: no leak
		`SELECT id, email FROM orders ORDER BY id`:                   "",
		`SELECT * FROM orders ORDER BY id`:                           "",
		`SELECT o.* FROM orders o ORDER BY o.id`:                     "",
		`SELECT count(*), sum(total) FROM orders`:                    "[[2 40]]",
		`SELECT tenant_id, count(*) FROM orders GROUP BY tenant_id`:  "[[7 2]]",
		`SELECT id FROM orders WHERE total > 15 ORDER BY id LIMIT 1`: "[[3]]",
		`SELECT upper(email) AS e FROM orders WHERE id = 1`:          "",
		`SELECT DISTINCT tenant_id FROM orders`:                      "[[7]]",
		// Fallback shapes must stay correct too.
		`SELECT id FROM orders WHERE email LIKE '%ada%'`:              "[]", // masked value has no ada
		`SELECT id FROM orders WHERE email = 'ada@example.com'`:       "[]", // probing raw value fails
		`SELECT o.id FROM orders o JOIN notes n ON n.order_id = o.id`: "[[1]]",
		`SELECT id FROM orders UNION SELECT id FROM orders`:           "[[1] [3]]",
		`SELECT (SELECT count(*) FROM orders)`:                        "[[2]]",
		`SELECT email || '!' FROM orders WHERE id = 1`:                "", // unaliased expr: fallback
	}
	for sql, want := range cases {
		got := q(sql)
		if want != "" && got != want {
			t.Errorf("%s\n got %s want %s", sql, got, want)
		}
		if strings.Contains(got, "ada@example.com") || strings.Contains(got, "bob@example.com") {
			t.Errorf("%s leaked a raw email: %s", sql, got)
		}
		if strings.Contains(got, "[[2]") || got == "[[2]]" && strings.Contains(sql, "id") {
			// tenant 8's row id must never appear (count 2 is fine)
			if !strings.Contains(sql, "count") {
				t.Errorf("%s leaked tenant 8 row: %s", sql, got)
			}
		}
	}
	// Column names survive the inline rewrite.
	rows, err := s7.Query(ctx, `SELECT email, id FROM orders WHERE id = 1`)
	if err != nil {
		t.Fatal(err)
	}
	if fmt.Sprint(rows.Columns) != "[email id]" {
		t.Errorf("columns = %v", rows.Columns)
	}
	rows, err = s7.Query(ctx, `SELECT * FROM orders WHERE id = 1`)
	if err != nil {
		t.Fatal(err)
	}
	if fmt.Sprint(rows.Columns) != "[id tenant_id email total]" {
		t.Errorf("star columns = %v", rows.Columns)
	}
	// Writes: verified, and violations roll back.
	if _, err := s7.Exec(ctx, `UPDATE orders SET total = 11 WHERE id = 1`); err != nil {
		t.Errorf("own update: %v", err)
	}
	if _, err := s7.Exec(ctx, `UPDATE orders SET tenant_id = 8 WHERE id = 1`); err == nil {
		t.Error("update moving a row to another tenant was allowed")
	}
	if _, err := s7.Exec(ctx, `UPDATE orders SET total = 99 WHERE id = 2`); err != nil {
		t.Errorf("other tenant update should be a no-op: %v", err)
	}
	if _, err := s7.Exec(ctx, `INSERT INTO orders VALUES (9, 8, 'x@y.z', 1)`); err == nil {
		t.Error("insert for another tenant was allowed")
	}
	if _, err := s7.Exec(ctx, `INSERT INTO orders VALUES (9, 7, 'x@y.z', 1)`); err != nil {
		t.Errorf("own insert: %v", err)
	}
	if _, err := s7.Exec(ctx, `DELETE FROM orders WHERE id = 2`); err != nil {
		t.Errorf("other tenant delete should be a no-op: %v", err)
	}
	if got := q(`SELECT id FROM orders ORDER BY id`); got != "[[1] [3] [9]]" {
		t.Errorf("final rows: %s", got)
	}
	// The raw table is untouched by the rolled-back / no-op writes.
	raw := mustRows(t, d, ctx, `SELECT id, tenant_id, total FROM orders ORDER BY id`)
	if fmt.Sprint(raw) != "[[1 7 11] [2 8 20] [3 7 30] [9 7 1]]" {
		t.Errorf("raw orders: %v", raw)
	}
}

func TestInlineAsOfEquivalence(t *testing.T) {
	d, ctx := memDB(t)
	d.Exec(ctx, `CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER, name TEXT)`)
	d.Exec(ctx, `INSERT INTO t VALUES (1, 10, 'a'), (2, 20, 'b')`)
	if err := d.EnableHistory(ctx, "t"); err != nil {
		t.Fatal(err)
	}
	mid := time.Now()
	time.Sleep(2 * time.Millisecond)
	d.Exec(ctx, `UPDATE t SET v = 11 WHERE id = 1`)
	d.Exec(ctx, `DELETE FROM t WHERE id = 2`)
	now := time.Now()
	q := func(ts time.Time, sql string, a ...any) string {
		rows, err := d.QueryAsOf(ctx, ts, sql, a...)
		if err != nil {
			return "ERR: " + err.Error()
		}
		return fmt.Sprint(expandRows(rows))
	}
	cases := []struct {
		ts   time.Time
		sql  string
		want string
	}{
		{mid, `SELECT v FROM t WHERE id = 1`, "[[10]]"},                               // inline point
		{now, `SELECT v FROM t WHERE id = 1`, "[[11]]"},                               // inline point
		{now, `SELECT v FROM t WHERE id = 2`, "[]"},                                   // deleted
		{mid, `SELECT count(*), sum(v) FROM t`, "[[2 30]]"},                           // inline aggregate
		{mid, `SELECT * FROM t ORDER BY id`, "[[1 10 a] [2 20 b]]"},                   // star: CTE
		{mid, `SELECT x.v FROM t x JOIN t y ON y.id = x.id WHERE x.id = 1`, "[[10]]"}, // join: CTE
		{mid, `SELECT v FROM t WHERE v > 5 ORDER BY v DESC LIMIT 1`, "[[20]]"},
	}
	for _, c := range cases {
		if got := q(c.ts, c.sql); got != c.want {
			t.Errorf("asof %s\n got %s want %s", c.sql, got, c.want)
		}
	}
	// Bookkeeping columns stay invisible: the inline path refuses the
	// shape and the CTE path resolves the name as it always did (NULL).
	if got := q(mid, `SELECT _valid_from FROM t ORDER BY id`); got != "[[<nil>] [<nil>]]" {
		t.Errorf("bookkeeping column visible: %s", got)
	}
	vs, err := d.History(ctx, "t", int64(1))
	if err != nil || len(vs) != 2 || vs[0].Row["v"] != int64(10) || vs[1].Row["v"] != int64(11) {
		t.Errorf("history: %v %v", vs, err)
	}
}

func TestDecodeLogMapEquivalence(t *testing.T) {
	cases := []string{
		`{"id":1,"v":2}`, `{"a":"x\ny","b":[1,2.5,true,null],"c":{"d":"é"}}`,
		`{"big":9223372036854775807,"over":9223372036854775808,"f":1e3,"g":1.0,"h":-0}`,
		`{"esc":"Aé\ud83d\ude00","lone":"\ud800x"}`,
		`{}`, `{"dup":1,"dup":2}`, `  {"spaced" : [ ] }  `,
		`{"bad":}`, `not json`, `[1,2]`, `"str"`, `{"n":01}`, `{"n":+1}`,
		`{"s":"unterminated}`, `{"deep":` + strings.Repeat(`{"a":`, 150) + `1` + strings.Repeat(`}`, 150) + `}`,
	}
	for _, c := range cases {
		got := decodeLogMap(c)
		want := decodeJSONMap(c)
		if !reflect.DeepEqual(got, want) {
			t.Errorf("decodeLogMap(%s)\n got %#v\nwant %#v", c, got, want)
		}
	}
	if decodeLogMap(nil) != nil || decodeLogMap("") != nil || decodeLogMap(int64(3)) != nil {
		t.Error("decodeLogMap non-object inputs")
	}
}

func TestTimeBucketEquivalence(t *testing.T) {
	cases := []struct {
		interval string
		ts       any
		want     any
		wantErr  string
	}{
		{"1 hour", int64(3700), int64(3600), ""},
		{"5 minutes", int64(3700), int64(3600), ""},
		{"hour", int64(3700), int64(3600), ""},
		{"2 DAYS", int64(200000), int64(172800), ""},
		{"1 week", int64(700000), int64(604800), ""},
		{"15 seconds", int64(-7), int64(-15), ""},
		{"5minutes", int64(3700), nil, "unknown interval unit"},
		{"5", int64(3700), nil, "unknown interval unit"},
		{"0 hours", int64(1), nil, "invalid interval"},
		{"-1 hours", int64(1), nil, "invalid interval"},
		{"1 fortnight", int64(1), nil, "unknown interval unit"},
		{"1 hour extra", int64(1), nil, "invalid interval"},
		{"", int64(1), nil, "invalid interval"},
	}
	for _, c := range cases {
		got, err := fnTimeBucket([]any{c.interval, c.ts})
		if c.wantErr != "" {
			if err == nil || !strings.Contains(err.Error(), c.wantErr) {
				t.Errorf("time_bucket(%q) err = %v, want %q", c.interval, err, c.wantErr)
			}
			continue
		}
		if err != nil || got != c.want {
			t.Errorf("time_bucket(%q, %v) = %v, %v; want %v", c.interval, c.ts, got, err, c.want)
		}
	}
}

func TestEntryKeyDistinct(t *testing.T) {
	seen := map[string]bool{}
	rows := []map[string]any{
		{"id": int64(1)}, {"id": "1"}, {"id": 1.0}, // 1 and 1.0 intentionally same (JSON did)
		{"id": nil}, {"id": "n"}, {"id": true}, {"id": "t"},
		{"id": "s1:x"}, {"id": []byte("1")},
	}
	for i, r := range rows {
		k := entryKey([]string{"id"}, r)
		if seen[k] && i != 2 {
			t.Errorf("entryKey collision at %d (%q)", i, k)
		}
		seen[k] = true
	}
	a := entryKey([]string{"a", "b"}, map[string]any{"a": "x\x00s1:y", "b": "z"})
	b := entryKey([]string{"a", "b"}, map[string]any{"a": "x", "b": "y\x00s1:z"})
	if a == b {
		t.Error("composite entryKey collision")
	}
}
