package cqlite

// Equivalence tests for the heavy-item allocation work: typed search
// loops, the zero-copy CSV scanner, positional live state with typed
// keys/snapshot, and direct branch snapshots with typed keys. Each
// fast path is checked against the public/SQL behaviour it replaces,
// including NULL/empty/unicode/tie cases, conflicts, deletes, schema
// changes and retained-string safety.

import (
	"bytes"
	"encoding/csv"
	"errors"
	"fmt"
	"io"
	"math"
	"reflect"
	"sort"
	"strings"
	"testing"
)

var heavySink any
var heavySinkF float64

func TestHeavySearchTypedEquivalence(t *testing.T) {
	d, ctx := memDB(t)
	d.Exec(ctx, `CREATE TABLE p (id INTEGER PRIMARY KEY, description TEXT, embedding TEXT)`)
	rows := []struct {
		id   int64
		desc any
		emb  any
	}{
		{1, "wireless noise cancelling headphones", "[1,0,0]"},
		{2, "wired headphones headphones", "[0.9,0.1,0]"},
		{3, "", "[0,1,0]"},
		{4, nil, nil},
		{5, "Ünïcödé Kopfhörer noise", "[0.5,0.5,0.5]"},
		{6, "noise noise noise", "[2,0,0]"},
		{7, "cancelling", "[-1,0,0]"},
		{8, "headphones", "[1,0,0]"}, // tie with id 1 on similarity
	}
	for _, r := range rows {
		if _, err := d.Exec(ctx, `INSERT INTO p VALUES (?, ?, ?)`, r.id, r.desc, r.emb); err != nil {
			t.Fatal(err)
		}
	}
	queries := []string{"noise cancelling headphones", "", "  ", "noise noise", "kopfhörer", "a b c d e f g h i j k l m n o p q r"}
	for _, q := range queries {
		got := mustRows(t, d, ctx, fmt.Sprintf(`SELECT id, text_score(description, %s) FROM p ORDER BY id`, quoteLit(q)))
		var texts []string
		for _, r := range rows {
			if r.desc == nil {
				texts = append(texts, "")
			} else {
				texts = append(texts, r.desc.(string))
			}
		}
		batch := TextScores(nil, texts, q)
		for i, r := range rows {
			if r.desc == nil {
				if got[i][1] != nil {
					t.Fatalf("q=%q id=%d: NULL text_score = %v, want NULL", q, r.id, got[i][1])
				}
				continue
			}
			if want := TextScore(r.desc.(string), q); got[i][1] != want || batch[i] != want {
				t.Fatalf("q=%q id=%d: sql=%v typed=%v batch=%v", q, r.id, got[i][1], want, batch[i])
			}
		}
	}
	// NULL query, top-k ordering with ties broken by id.
	if v := mustRows(t, d, ctx, `SELECT text_score('noise', NULL), similarity('[1,0]', NULL), fuzzy_match('noise', NULL, 1)`); v[0][0] != nil || v[0][1] != nil || v[0][2] != nil {
		t.Fatalf("NULL args: %v", v)
	}
	top := mustRows(t, d, ctx, `SELECT id, similarity(embedding, '[1,0,0]') AS s FROM p WHERE embedding IS NOT NULL ORDER BY s DESC, id ASC LIMIT 4`)
	var vecs []string
	var ids []int64
	for _, r := range rows {
		if r.emb != nil {
			vecs = append(vecs, r.emb.(string))
			ids = append(ids, r.id)
		}
	}
	sims, err := Similarities(nil, vecs, "[1,0,0]")
	if err != nil {
		t.Fatal(err)
	}
	order := make([]int, len(ids))
	for i := range order {
		order[i] = i
	}
	sort.Slice(order, func(a, b int) bool {
		if sims[order[a]] != sims[order[b]] {
			return sims[order[a]] > sims[order[b]]
		}
		return ids[order[a]] < ids[order[b]]
	})
	for i := 0; i < 4; i++ {
		if top[i][0] != ids[order[i]] || top[i][1] != sims[order[i]] {
			t.Fatalf("top-k[%d]: sql=%v typed id=%d sim=%v", i, top[i], ids[order[i]], sims[order[i]])
		}
	}
	// Similarity errors match the SQL function.
	for _, pair := range [][2]string{{"[1,0]", "[1,0,0]"}, {"[0,0]", "[1,0]"}, {"nope", "[1]"}, {"[1,]", "[1,2]"}, {"[]", "[1]"}, {"[NaN]", "[1]"}, {"[1e999]", "[1]"}} {
		_, sqlErr := d.Query(ctx, fmt.Sprintf(`SELECT similarity(%s, %s)`, quoteLit(pair[0]), quoteLit(pair[1])))
		_, typedErr := Similarity(pair[0], pair[1])
		if (sqlErr == nil) != (typedErr == nil) {
			t.Fatalf("similarity %q %q: sql err=%v typed err=%v", pair[0], pair[1], sqlErr, typedErr)
		}
		if sqlErr != nil && typedErr != nil && sqlErr.Error() != typedErr.Error() {
			// SQL may wrap; the typed error text must be contained.
			if !strings.Contains(sqlErr.Error(), typedErr.Error()) {
				t.Fatalf("similarity %q %q: sql err=%q typed err=%q", pair[0], pair[1], sqlErr, typedErr)
			}
		}
	}
	// Fuzzy / levenshtein, unicode included.
	for _, c := range []struct {
		text, word string
		k          int
	}{
		{"wireless headphones", "hedphones", 2},
		{"wireless headphones", "hedphones", 0},
		{"Ünïcödé", "ünïcödé", 0},
		{"", "x", 1},
		{"a b c", "", 0},
		{"kitten", "sitting", 3},
	} {
		v := mustRows(t, d, ctx, fmt.Sprintf(`SELECT fuzzy_match(%s, %s, %d), levenshtein(%s, %s)`,
			quoteLit(c.text), quoteLit(c.word), c.k, quoteLit(c.text), quoteLit(c.word)))
		wantFuzzy := int64(0)
		if FuzzyMatch(c.text, c.word, c.k) {
			wantFuzzy = 1
		}
		if v[0][0] != wantFuzzy || v[0][1] != int64(Levenshtein(c.text, c.word)) {
			t.Fatalf("fuzzy/lev %q %q: sql=%v typed fuzzy=%v lev=%d", c.text, c.word, v[0], wantFuzzy, Levenshtein(c.text, c.word))
		}
	}
	// Typed batch loops allocate nothing per row with reused dst.
	texts := make([]string, 100)
	vecs = make([]string, 100)
	for i := range texts {
		texts[i] = "wireless headphones model with noise cancelling"
		vecs[i] = "[" + strings.Repeat("0.05555555555555555,", 31) + "0.5]"
	}
	dst := make([]float64, 0, 100)
	if n := testing.AllocsPerRun(50, func() { dst = TextScores(dst, texts, "noise cancelling headphones") }); n != 0 {
		t.Fatalf("TextScores allocs/run = %v, want 0", n)
	}
	if n := testing.AllocsPerRun(50, func() { dst, _ = Similarities(dst, vecs, vecs[0]) }); n != 0 {
		t.Fatalf("Similarities allocs/run = %v, want 0", n)
	}
	if n := testing.AllocsPerRun(50, func() { heavySinkF = TextScore(texts[0], "noise headphones") }); n != 0 {
		t.Fatalf("TextScore allocs/run = %v, want 0", n)
	}
}

func quoteLit(s string) string {
	return "'" + strings.ReplaceAll(s, "'", "''") + "'"
}

// csvCorpus is parsed by both encoding/csv and csvScanner; records and
// error kinds must agree.
var csvCorpus = []string{
	"a,b\r\n1,2\r\n", "a,b\r1,2\n", "a,b\n1,2\r", "a,b\n1,2\r\n\r\n3,4\n",
	"\"x\r\ny\",2\n", "\"x\ry\",2\n", "\"x\"\"y\",2\n", "x\"y,2\n", "\"x\"y,2\n",
	"\"x,2\n", "a,b\n1\n", "a,b\n1,2,3\n", "\n\na,b\n1,2\n", "a,b\n\n1,2\n",
	"a,b\n\xff\xfe,2\n", "\"\xff\",2\n", "a,b\n1,2", "a,b\n, \n", " a , b \n1,2\n",
	"\"\",2\n", "a,b\n\"1\r\nx\",2\n", "a\rb,c\n", "\"a\"\r\n\"b\"\r\n", "\"a\"\r\"b\"\n",
	"a,b\n1,2\n\n", "", "\n", "a", "a\n", "\"a\"", "\"a\"\r", "a,b\r\n1,2\r3,4\n",
	"\xef\xbb\xbfa,b\n1,2\n", "a,b\n1,\"2\"\n", "a,b\n1, \"2\"\n",
	"a,b,c\n\"1,one\",\"two\nlines\",\"\"\"quoted\"\"\"\n,,\n",
	"\r\n\r\na,b\n1,2\n", "\r", "\ra,b\n", "a,b\n\r1,2\n",
	"h1,h2\n" + strings.Repeat("x", 70000) + ",y\n",          // field past the chunk size
	"h1,h2\n\"" + strings.Repeat("y,", 40000) + "\",z\n",     // quoted field past the chunk size
	"h1,h2\n\"" + strings.Repeat("a\r\nb", 20000) + "\",z\n", // CRLF normalisation across chunks
	"a,b\n\"unterminated", "a,b\n\"x\"\"\"\n", "a,b\n\"x\" ,2\n",
}

func TestHeavyCSVScannerEquivalence(t *testing.T) {
	for _, input := range csvCorpus {
		want, wantErr := readAllCSV(input)
		got, gotErr := readAllScanner(input)
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("input %q:\n got %q\nwant %q", input, got, want)
		}
		if csvErrKind(gotErr) != csvErrKind(wantErr) {
			t.Fatalf("input %q: err got %v want %v", input, gotErr, wantErr)
		}
	}
}

func readAllCSV(input string) ([][]string, error) {
	r := csv.NewReader(strings.NewReader(input))
	r.ReuseRecord = true
	var out [][]string
	for {
		rec, err := r.Read()
		if err == io.EOF {
			return out, nil
		}
		if err != nil {
			// encoding/csv returns the record with ErrFieldCount;
			// ImportCSV discards it, and so does the scanner.
			return out, err
		}
		out = append(out, append([]string(nil), rec...))
	}
}

func readAllScanner(input string) ([][]string, error) {
	sc := newCSVScanner(strings.NewReader(input))
	var out [][]string
	for {
		rec, err := sc.next()
		if err == io.EOF {
			return out, nil
		}
		if err != nil {
			return out, err
		}
		row := make([]string, len(rec))
		for i, f := range rec {
			row[i] = string(f)
		}
		out = append(out, row)
	}
}

func csvErrKind(err error) string {
	if err == nil {
		return ""
	}
	var pe *csv.ParseError
	if errors.As(err, &pe) {
		return pe.Err.Error()
	}
	return err.Error()
}

func TestHeavyCSVImportEquivalence(t *testing.T) {
	d, ctx := memDB(t)
	d.Exec(ctx, `CREATE TABLE t (id INTEGER PRIMARY KEY, grp INTEGER, v REAL, name TEXT, note TEXT)`)
	src := []byte("id,grp,v,name,note\n" +
		"1,10,1.5,alpha,\"hello, world\"\n" +
		"2,20,,beta,\"line one\nline two\"\n" +
		"3,,2.5,,\"\"\"quoted\"\"\"\n" +
		"4,40,1e3,delta,\r\n" +
		"5,50,-0,epsilon,trailing")
	n, err := d.ImportCSV(ctx, bytes.NewReader(src), "t")
	if err != nil || n != 5 {
		t.Fatalf("import: n=%d err=%v", n, err)
	}
	// Retained strings must survive mutation of the source buffer and
	// a second import reusing scanner buffers with different content.
	for i := range src {
		src[i] = 'z'
	}
	if _, err := d.ImportCSV(ctx, strings.NewReader("id,grp,v,name,note\n6,60,6.5,zeta,other\n7,70,7.5,eta,more\n"), "t"); err != nil {
		t.Fatal(err)
	}
	got := mustRows(t, d, ctx, `SELECT id, grp, v, name, note FROM t ORDER BY id`)
	want := "[[1 10 1.5 alpha hello, world] [2 20 <nil> beta line one\nline two] [3 <nil> 2.5 <nil> \"quoted\"] [4 40 1000 delta <nil>] [5 50 0 epsilon trailing] [6 60 6.5 zeta other] [7 70 7.5 eta more]]"
	if fmt.Sprint(got) != want {
		t.Fatalf("rows:\n got %v\nwant %s", got, want)
	}
	// Errors roll back: bad quote, wrong field count, unknown column.
	for _, bad := range []string{
		"id,grp,v,name,note\n8,1,1,x,\"unterminated\n",
		"id,grp,v,name,note\n8,1,1\n",
		"id,nope\n8,1\n",
		"id,grp,v,name,note\n1,1,1,dup,x\n", // duplicate primary key
	} {
		if _, err := d.ImportCSV(ctx, strings.NewReader(bad), "t"); err == nil {
			t.Fatalf("import %q: want error", bad)
		}
	}
	if v := mustRows(t, d, ctx, `SELECT count(*) FROM t`); v[0][0] != int64(7) {
		t.Fatalf("count after failed imports: %v", v)
	}
	// Empty input errors like encoding/csv; header-only imports zero.
	if _, err := d.ImportCSV(ctx, strings.NewReader(""), "t"); err == nil {
		t.Fatal("empty import: want error")
	}
	if n, err := d.ImportCSV(ctx, strings.NewReader("id,grp,v,name,note\n"), "t"); err != nil || n != 0 {
		t.Fatalf("header-only: n=%d err=%v", n, err)
	}
}

func TestHeavyParseScalarBytesEquivalence(t *testing.T) {
	corpus := []string{
		"0", "-0", "+1", "12345", "-9223372036854775808", "9223372036854775807",
		"9223372036854775808", "-9223372036854775809", "99999999999999999999999999",
		"1.5", "-0.0", ".5", "5.", "1e3", "1E-3", "1e+3", "1e", "e3", ".",
		"inf", "-Inf", "INFINITY", "nan", "NaN", "0x1.8p1", "0x10", "0x1p-2",
		"1_000", "1_0.5", "_1", "1_", "name123", " 1", "1 ", "01", "0b101",
		"true", "2024-01-02", "1.5e999", "-1.5e999", "+", "-", "1..5", "1,5",
	}
	for _, s := range corpus {
		want := parseScalar(s)
		got := parseScalarBytes([]byte(s), false)
		if fmt.Sprintf("%T:%v", got, got) != fmt.Sprintf("%T:%v", want, want) {
			if f, ok := want.(float64); ok && math.IsNaN(f) {
				if g, ok := got.(float64); ok && math.IsNaN(g) {
					continue
				}
			}
			t.Fatalf("parseScalar %q: got %T %v want %T %v", s, got, got, want, want)
		}
	}
}

func TestHeavyLiveTypedSnapshotEquivalence(t *testing.T) {
	d, ctx := memDB(t)
	d.Exec(ctx, `CREATE TABLE orders (id INTEGER PRIMARY KEY, total INTEGER, status TEXT)`)
	d.Exec(ctx, `INSERT INTO orders VALUES (1, 1500, 'pending'), (2, 10, 'done'), (3, 700, 'pending')`)

	mapQ, err := d.Live(ctx, `SELECT id, total, status FROM orders WHERE status = 'pending' ORDER BY id`, LiveOptions{Buffer: 16})
	if err != nil {
		t.Fatal(err)
	}
	defer mapQ.Close()
	typedQ, err := d.Live(ctx, `SELECT id, total, status FROM orders WHERE status = 'pending' ORDER BY id`, LiveOptions{Buffer: 16, TypedSnapshot: true})
	if err != nil {
		t.Fatal(err)
	}
	defer typedQ.Close()

	mapSnap := liveNext(t, mapQ)
	typedSnap := liveNext(t, typedQ)
	if typedSnap.Rows != nil || len(typedSnap.Values) != len(mapSnap.Rows) {
		t.Fatalf("typed snapshot shape: %+v", typedSnap)
	}
	for i, row := range mapSnap.Rows {
		for j, col := range typedSnap.Columns {
			if typedSnap.Values[i][j] != row[col] {
				t.Fatalf("snapshot[%d][%s]: typed=%v map=%v", i, col, typedSnap.Values[i][j], row[col])
			}
		}
	}
	// Mutating typed values must not disturb the live state.
	typedSnap.Values[0][1] = int64(-999)

	ops := []string{
		`INSERT INTO orders VALUES (4, 900, 'pending')`,
		`UPDATE orders SET total = 1600 WHERE id = 1`,
		`UPDATE orders SET status = 'done' WHERE id = 3`,
		`DELETE FROM orders WHERE id = 4`,
		`UPDATE orders SET total = 1700 WHERE id = 1`,
	}
	for _, op := range ops {
		if _, err := d.Exec(ctx, op); err != nil {
			t.Fatal(err)
		}
		a, b := liveNext(t, mapQ), liveNext(t, typedQ)
		if a.Type != b.Type || a.Key != b.Key || a.Reason != b.Reason ||
			!reflect.DeepEqual(a.Row, b.Row) || !reflect.DeepEqual(a.Changes, b.Changes) {
			t.Fatalf("op %s:\n map=%+v\ntyped=%+v", op, a, b)
		}
	}
}

func TestHeavyLiveKeyForms(t *testing.T) {
	d, ctx := memDB(t)
	// Composite key.
	d.Exec(ctx, `CREATE TABLE ck (a INTEGER, b TEXT, v INTEGER)`)
	d.Exec(ctx, `INSERT INTO ck VALUES (1, 'x', 10), (1, 'y', 20), (2, 'x', 30)`)
	lq, err := d.Live(ctx, `SELECT a, b, v FROM ck`, LiveOptions{Key: []string{"a", "b"}, Buffer: 16})
	if err != nil {
		t.Fatal(err)
	}
	defer lq.Close()
	if snap := liveNext(t, lq); len(snap.Rows) != 3 {
		t.Fatalf("composite snapshot: %+v", snap)
	}
	d.Exec(ctx, `UPDATE ck SET v = 11 WHERE a = 1 AND b = 'x'`)
	if ev := liveNext(t, lq); ev.Type != LiveUpdated || ev.Key != "1\x1fx" || ev.Row["v"] != int64(11) {
		t.Fatalf("composite update: %+v", ev)
	}

	// Duplicate id values fall back to whole-row matching.
	d.Exec(ctx, `CREATE TABLE dup (id INTEGER, v INTEGER)`)
	d.Exec(ctx, `INSERT INTO dup VALUES (1, 10), (1, 20)`)
	lq2, err := d.Live(ctx, `SELECT id, v FROM dup`, LiveOptions{Buffer: 16})
	if err != nil {
		t.Fatal(err)
	}
	defer lq2.Close()
	if snap := liveNext(t, lq2); len(snap.Rows) != 2 {
		t.Fatalf("dup snapshot: %+v", snap)
	}
	d.Exec(ctx, `UPDATE dup SET v = 21 WHERE v = 20`)
	ev1, ev2 := liveNext(t, lq2), liveNext(t, lq2)
	if ev1.Type != LiveRemoved || ev2.Type != LiveAdded || ev2.Row["v"] != int64(21) {
		t.Fatalf("dup update events: %+v %+v", ev1, ev2)
	}

	// Empty-string key row leaving the filter is reported removed
	// (incremental path; the old string key treated "" as not found).
	d.Exec(ctx, `CREATE TABLE sk (id TEXT PRIMARY KEY, v INTEGER)`)
	d.Exec(ctx, `INSERT INTO sk VALUES ('', 1), ('a', 2)`)
	lq3, err := d.Live(ctx, `SELECT id, v FROM sk WHERE v >= 0`, LiveOptions{Buffer: 16})
	if err != nil {
		t.Fatal(err)
	}
	defer lq3.Close()
	liveNext(t, lq3)
	d.Exec(ctx, `UPDATE sk SET v = -1 WHERE id = ''`)
	if ev := liveNext(t, lq3); ev.Type != LiveRemoved || ev.Key != "" {
		t.Fatalf("empty-key removal: %+v", ev)
	}

	// Aggregate single row.
	lq4, err := d.Live(ctx, `SELECT count(*) AS n FROM sk`, LiveOptions{Buffer: 16})
	if err != nil {
		t.Fatal(err)
	}
	defer lq4.Close()
	if snap := liveNext(t, lq4); len(snap.Rows) != 1 || snap.Rows[0]["n"] != int64(2) {
		t.Fatalf("aggregate snapshot: %+v", snap)
	}
	d.Exec(ctx, `INSERT INTO sk VALUES ('b', 3)`)
	if ev := liveNext(t, lq4); ev.Type != LiveUpdated || ev.Row["n"] != int64(3) {
		t.Fatalf("aggregate update: %+v", ev)
	}
}

func TestHeavyBranchDiffMergeEquivalence(t *testing.T) {
	d, ctx := memDB(t)
	d.Exec(ctx, `CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT, v INTEGER)`)
	d.Exec(ctx, `CREATE TABLE ck (a INTEGER, b TEXT, v INTEGER, PRIMARY KEY (a, b))`)
	d.Exec(ctx, `CREATE TABLE nopk (x INTEGER, y TEXT)`)
	d.Exec(ctx, `CREATE TABLE gen (id INTEGER PRIMARY KEY, a INTEGER, b INTEGER GENERATED ALWAYS AS (a * 2))`)
	for i := 1; i <= 50; i++ {
		d.Exec(ctx, `INSERT INTO t VALUES (?, ?, ?)`, int64(i), fmt.Sprint("n", i), int64(i))
	}
	d.Exec(ctx, `INSERT INTO ck VALUES (1,'x',10),(1,'y',20),(2,'x',30)`)
	d.Exec(ctx, `INSERT INTO nopk VALUES (1,'a'),(1,'a'),(2,'b')`)
	d.Exec(ctx, `INSERT INTO gen(id, a) VALUES (1, 10), (2, 20)`)

	br, err := d.CreateBranch(ctx, "dev")
	if err != nil {
		t.Fatal(err)
	}
	defer d.DropBranch(ctx, br)
	// Branch: update, delete, insert, composite update, keyless
	// delete-one-copy + insert, generated-column source update.
	br.DB.Exec(ctx, `UPDATE t SET v = -1 WHERE id IN (1, 2, 3)`)
	br.DB.Exec(ctx, `DELETE FROM t WHERE id = 4`)
	br.DB.Exec(ctx, `INSERT INTO t VALUES (99, 'new', 99)`)
	br.DB.Exec(ctx, `UPDATE ck SET v = 11 WHERE a = 1 AND b = 'x'`)
	br.DB.Exec(ctx, `DELETE FROM nopk WHERE x = 1 AND y = 'a'`)
	br.DB.Exec(ctx, `INSERT INTO nopk VALUES (3, 'c')`)
	br.DB.Exec(ctx, `UPDATE gen SET a = 15 WHERE id = 1`)
	// Main: conflicting update on id 2 (same column), compatible
	// update on id 3 (different column).
	d.Exec(ctx, `UPDATE t SET v = -2 WHERE id = 2`)
	d.Exec(ctx, `UPDATE t SET name = 'main3' WHERE id = 3`)

	diff, err := br.Diff(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	// Diff again through the cached base handle: identical result.
	diff2, err := br.Diff(ctx, nil)
	if err != nil || !reflect.DeepEqual(diff, diff2) {
		t.Fatalf("second diff differs: %v\n%+v\n%+v", err, diff, diff2)
	}
	byKey := map[string]RowChange{}
	for _, c := range diff.Changes {
		byKey[c.Table+" "+c.Key] = c
	}
	if c := byKey["t [1]"]; c.Op != "update" || c.Before["v"] != int64(1) || c.After["v"] != int64(-1) {
		t.Fatalf("diff t[1]: %+v", c)
	}
	if c := byKey["t [4]"]; c.Op != "delete" || c.After != nil {
		t.Fatalf("diff t[4]: %+v", c)
	}
	if c := byKey["t [99]"]; c.Op != "insert" || c.Before != nil {
		t.Fatalf("diff t[99]: %+v", c)
	}
	if c := byKey[`ck [1,"x"]`]; c.Op != "update" || c.After["v"] != int64(11) {
		t.Fatalf("diff ck: %+v (keys %v)", c, byKey)
	}
	if c := byKey["gen [1]"]; c.Op != "update" || c.After["b"] != int64(30) {
		t.Fatalf("diff gen: %+v", c)
	}
	if i, u, del := diff.Counts(); i != 2 || u != 5 || del != 3 {
		t.Fatalf("diff counts ins=%d upd=%d del=%d: %+v", i, u, del, diff.Changes)
	}

	// Manual merge: one conflict (id 2), nothing applied.
	res, err := br.Merge(ctx, d, ConflictManual)
	if err != nil || len(res.Conflicts) != 1 || res.Applied != 0 {
		t.Fatalf("manual merge: %v %+v", err, res)
	}
	if c := res.Conflicts[0]; c.Key != "[2]" || c.Base["v"] != int64(2) || c.Ours["v"] != int64(-2) || c.Theirs["v"] != int64(-1) {
		t.Fatalf("conflict: %+v", c)
	}
	// Theirs: everything lands; id 3 keeps both column changes.
	res, err = br.Merge(ctx, d, ConflictTheirs)
	if err != nil || res.Applied == 0 {
		t.Fatalf("theirs merge: %v %+v", err, res)
	}
	if got := mustRows(t, d, ctx, `SELECT id, name, v FROM t WHERE id IN (1,2,3,4,99) ORDER BY id`); fmt.Sprint(got) != "[[1 n1 -1] [2 n2 -1] [3 main3 -1] [99 new 99]]" {
		t.Fatalf("merged t: %v", got)
	}
	if got := mustRows(t, d, ctx, `SELECT x, y FROM nopk ORDER BY x, y`); fmt.Sprint(got) != "[[2 b] [3 c]]" {
		t.Fatalf("merged nopk: %v", got)
	}
	if got := mustRows(t, d, ctx, `SELECT a, b FROM gen WHERE id = 1`); fmt.Sprint(got) != "[[15 30]]" {
		t.Fatalf("merged gen: %v", got)
	}
	// Base advanced: a fresh diff/merge through the reopened base is empty.
	if diff, err = br.Diff(ctx, nil); err != nil || len(diff.Changes) != 0 {
		t.Fatalf("diff after merge: %v %+v", err, diff)
	}
	if res, err = br.Merge(ctx, d, ConflictManual); err != nil || res.Applied != 0 || len(res.Conflicts) != 0 {
		t.Fatalf("merge after merge: %v %+v", err, res)
	}
}

func TestHeavyBranchKeyEquivalence(t *testing.T) {
	// Typed key canonicalisation matches the old JSON string key.
	if snapKey(int64(1)) != snapKey(1.0) || snapKey([]byte("hello")) != snapKey("aGVsbG8=") ||
		snapKey("1") == snapKey(int64(1)) || snapKey(nil) != snapKey([]byte(nil)) ||
		snapKey(math.NaN()) != snapKey(math.Inf(1)) || snapKey(math.Copysign(0, -1)) == snapKey(0.0) ||
		snapKey(true) == snapKey(int64(1)) || snapKey(2.5) != snapKey(2.5) {
		t.Fatal("snapKey equivalence")
	}
	// Live keys match the old formatted-string key.
	if liveKey(int64(1)) != liveKey("1") || liveKey(int64(1)) != liveKey(1.0) ||
		liveKey(nil) != liveKey("<nil>") || liveKey(true) != liveKey("true") ||
		liveKey("01") == liveKey(int64(1)) || liveKey(1.5) != liveKey("1.5") {
		t.Fatal("liveKey equivalence")
	}
	// Cross-database Diff: INTEGER 1 = REAL 1.0 and a blob keys as
	// its base64 text, so both report as updates, not insert+delete.
	// (The engine's own PK uniqueness also treats 1 and '1' as one
	// key, so those cannot coexist in one table to test directly.)
	for _, c := range []struct {
		aIns, bIns string
		wantKey    string
	}{
		{`INSERT INTO t VALUES (1, 10)`, `INSERT INTO t VALUES (1.0, 11)`, "[1]"},
		{`INSERT INTO t VALUES (x'68656c6c6f', 30)`, `INSERT INTO t VALUES ('aGVsbG8=', 31)`, `["aGVsbG8="]`},
	} {
		a, ctx := memDB(t)
		b, _ := memDB(t)
		a.Exec(ctx, `CREATE TABLE t (id ANY PRIMARY KEY, v INTEGER)`)
		b.Exec(ctx, `CREATE TABLE t (id ANY PRIMARY KEY, v INTEGER)`)
		if _, err := a.Exec(ctx, c.aIns); err != nil {
			t.Fatalf("%s: %v", c.aIns, err)
		}
		if _, err := b.Exec(ctx, c.bIns); err != nil {
			t.Fatalf("%s: %v", c.bIns, err)
		}
		diff, err := Diff(ctx, a, b)
		if err != nil {
			t.Fatal(err)
		}
		if len(diff.Changes) != 1 || diff.Changes[0].Op != "update" || diff.Changes[0].Key != c.wantKey {
			t.Fatalf("%s vs %s: %+v", c.aIns, c.bIns, diff.Changes)
		}
	}
	// Keyless multiset: two identical copies vs one is one delete.
	a, ctx := memDB(t)
	b, _ := memDB(t)
	a.Exec(ctx, `CREATE TABLE nopk (x INTEGER, y TEXT)`)
	b.Exec(ctx, `CREATE TABLE nopk (x INTEGER, y TEXT)`)
	a.Exec(ctx, `INSERT INTO nopk VALUES (1,'a'),(1,'a'),(2,'b')`)
	b.Exec(ctx, `INSERT INTO nopk VALUES (1,'a'),(2,'b')`)
	diff, err := Diff(ctx, a, b)
	if err != nil || len(diff.Changes) != 1 || diff.Changes[0].Op != "delete" {
		t.Fatalf("keyless multiset diff: %v %+v", err, diff.Changes)
	}

	// Schema change on the branch is reported, rows still diffed.
	d, _ := memDB(t)
	d.Exec(ctx, `CREATE TABLE s (id INTEGER PRIMARY KEY, v INTEGER)`)
	d.Exec(ctx, `INSERT INTO s VALUES (1, 10), (2, 20)`)
	br, err := d.CreateBranch(ctx, "schema")
	if err != nil {
		t.Fatal(err)
	}
	defer d.DropBranch(ctx, br)
	br.DB.Exec(ctx, `ALTER TABLE s ADD COLUMN w TEXT DEFAULT 'dflt'`)
	br.DB.Exec(ctx, `UPDATE s SET v = 11 WHERE id = 1`)
	diff, err = br.Diff(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(diff.SchemaChanges) != 1 || !strings.Contains(diff.SchemaChanges[0], "table changed: s") {
		t.Fatalf("schema changes: %v", diff.SchemaChanges)
	}
	found := false
	for _, c := range diff.Changes {
		if c.Key == "[1]" && c.Op == "update" && c.After["v"] == int64(11) {
			found = true
		}
	}
	if !found {
		t.Fatalf("schema diff changes: %+v", diff.Changes)
	}
}

// Typed-path benchmarks: the floors the SQL/map forms cannot reach.

func BenchmarkHeavyTextScores5k(b *testing.B) {
	texts := make([]string, 5000)
	for i := range texts {
		texts[i] = fmt.Sprint("wireless headphones model ", i, " with noise cancelling")
	}
	dst := make([]float64, 0, 5000)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		dst = TextScores(dst, texts, "noise cancelling headphones")
	}
	heavySinkF = dst[0]
}

func BenchmarkHeavySimilarities5k(b *testing.B) {
	vecs := make([]string, 5000)
	for i := range vecs {
		vecs[i] = "[" + strings.Repeat("0.05555555555555555,", 31) + "0.5]"
	}
	dst := make([]float64, 0, 5000)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		var err error
		if dst, err = Similarities(dst, vecs, vecs[0]); err != nil {
			b.Fatal(err)
		}
	}
	heavySinkF = dst[0]
}

func BenchmarkHeavyLiveTypedSnapshot10k(b *testing.B) {
	d, ctx := benchDB(b)
	seedT(b, d, ctx, 10000)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		lq, err := d.Live(ctx, `SELECT id, v FROM t WHERE v >= 0`, LiveOptions{Buffer: 4, TypedSnapshot: true})
		if err != nil {
			b.Fatal(err)
		}
		<-lq.Events()
		lq.Close()
	}
}
