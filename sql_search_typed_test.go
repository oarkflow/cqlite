package cqlite

import (
	"context"
	"errors"
	"runtime"
	"strconv"
	"strings"
	"testing"
)

// Equivalence of typed search-float evaluation (projection, ORDER BY
// term, comparison) against the general evaluator
// (searchTypedDisabled), including user overrides winning.

func searchTestDB(t *testing.T) (*DB, context.Context) {
	t.Helper()
	d, err := Open(":memory:", Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { d.Close() })
	ctx := context.Background()
	if _, err := d.Exec(ctx, `CREATE TABLE p (id INTEGER PRIMARY KEY, description TEXT, embedding TEXT, price REAL, tag TEXT)`); err != nil {
		t.Fatal(err)
	}
	rows := []struct {
		desc, emb any
		price     float64
		tag       string
	}{
		{"wireless headphones with noise cancelling", "[1,0,0]", 10, "0.5"},
		{"wired earbuds", "[0,1,0]", 20, "x"},
		{nil, "[1,1,0]", 30, "0"},
		{"Noise NOISE noise cancelling cancelling", nil, 40, "2"},
		{"héadphones ünïcode noise", "[0.5,0.5,0]", 50, "0.25"},
		{"", "[]", 60, ""},
		{"headphones", "[2,0,0]", 70, "10"},
	}
	tx, err := d.Begin(ctx, TxOptions{})
	if err != nil {
		t.Fatal(err)
	}
	for i, r := range rows {
		if _, err := tx.Exec(ctx, `INSERT INTO p VALUES (?, ?, ?, ?, ?)`, int64(i+1), r.desc, r.emb, r.price, r.tag); err != nil {
			t.Fatal(err)
		}
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	return d, ctx
}

func TestSearchTypedEquivalence(t *testing.T) {
	d, ctx := searchTestDB(t)
	cases := []struct {
		q    string
		args []any
	}{
		{`SELECT id, text_score(description, 'noise cancelling headphones') FROM p WHERE id != 6`, nil},
		{`SELECT id, similarity(embedding, '[1,0,0]') FROM p WHERE id NOT IN (4, 6)`, nil},
		{`SELECT id, hybrid_score(text_score(description, 'noise headphones'), similarity(embedding, '[1,0,0]'), 0.4, 0.6) AS s FROM p WHERE id NOT IN (4, 6) ORDER BY s DESC LIMIT 3`, nil},
		{`SELECT id, hybrid_score(text_score(description, 'noise'), similarity(embedding, '[1,0,0]')) FROM p WHERE id NOT IN (4, 6)`, nil},
		{`SELECT id FROM p WHERE text_score(description, 'noise') > 0.2`, nil},
		{`SELECT id FROM p WHERE text_score(description, 'noise') = 0`, nil},
		{`SELECT id FROM p WHERE 0.2 < text_score(description, 'noise cancelling')`, nil},
		{`SELECT id FROM p WHERE similarity(embedding, '[1,0,0]') >= 0.5 AND id != 6`, nil},
		{`SELECT id FROM p WHERE text_score(description, 'noise') > '0.2'`, nil},
		{`SELECT id FROM p WHERE text_score(description, 'noise') > 'abc'`, nil},
		{`SELECT id FROM p WHERE text_score(description, 'noise') > tag`, nil},   // TEXT affinity: declines
		{`SELECT id FROM p WHERE text_score(description, 'noise') < price`, nil}, // NUMERIC affinity
		{`SELECT id, text_score(description, ?) FROM p WHERE id < 3`, []any{"noise"}},
		{`SELECT id, text_score(?, description) FROM p WHERE id < 3`, []any{"noise cancelling"}},
		{`SELECT id, text_score(NULL, 'x'), similarity(NULL, '[1]'), hybrid_score(NULL, NULL) FROM p WHERE id = 1`, nil},
		{`SELECT id, hybrid_score(NULL, 0.5, 1, 1), hybrid_score(0.5, NULL) FROM p WHERE id = 1`, nil},
		{`SELECT id, text_score(123, '123'), similarity(123, '[1]') FROM p WHERE id = 1`, nil},
		{`SELECT id FROM p ORDER BY text_score(description, 'noise') DESC, id LIMIT 3`, nil},
		{`SELECT DISTINCT text_score(description, 'noise') FROM p`, nil},
		{`SELECT id, text_score(description, 'noise') AS s FROM p ORDER BY s DESC LIMIT ? OFFSET ?`, []any{int64(2), int64(1)}},
		{`SELECT id FROM p WHERE id > ? LIMIT ?`, []any{int64(2), int64(2)}}, // flat LIMIT param position
		{`SELECT id, text_score(description) FROM p`, nil},                   // arity error
		{`SELECT id, hybrid_score(0.1, 0.2, -1, 1) FROM p WHERE id = 1`, nil},
		{`SELECT id, similarity(embedding, '[1,0]') FROM p WHERE id = 1`, nil}, // dimension error
		{`SELECT id, text_score(description, 'noise') FROM p JOIN p AS q ON q.id = p.id WHERE p.id < 3`, nil},
	}
	for _, c := range cases {
		searchTypedDisabled = false
		gotTyped, errTyped := queryAllString(t, d, ctx, c.q, c.args...)
		searchTypedDisabled = true
		gotGeneral, errGeneral := queryAllString(t, d, ctx, c.q, c.args...)
		searchTypedDisabled = false
		if (errTyped == nil) != (errGeneral == nil) {
			t.Errorf("%s: typed err=%v general err=%v", c.q, errTyped, errGeneral)
			continue
		}
		if errTyped != nil && errTyped.Error() != errGeneral.Error() {
			t.Errorf("%s: typed err %q general err %q", c.q, errTyped, errGeneral)
		}
		if errTyped == nil && gotTyped != gotGeneral {
			t.Errorf("%s:\ntyped:\n%s\ngeneral:\n%s", c.q, gotTyped, gotGeneral)
		}
	}
}

func TestSearchTypedUserOverrideWins(t *testing.T) {
	d, ctx := searchTestDB(t)
	RegisterFunction("text_score", func(args []any) (any, error) {
		return 0.12345, nil
	})
	defer RegisterFunction("text_score", fnTextScore)
	got, err := queryAllString(t, d, ctx, `SELECT text_score(description, 'noise') FROM p WHERE id = 1`)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(got, "0.12345") {
		t.Errorf("override not honoured in projection: %q", got)
	}
	got, err = queryAllString(t, d, ctx, `SELECT id FROM p WHERE text_score(description, 'noise') > 0.1 AND id = 2`)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(got, "2") {
		t.Errorf("override not honoured in comparison: %q", got)
	}
	UnregisterFunction("text_score")
	defer RegisterFunction("text_score", fnTextScore)
	if _, err := d.Query(ctx, `SELECT text_score(description, 'noise') FROM p WHERE id = 1`); err == nil {
		t.Error("unregistered text_score should error")
	}
}

// Arena-boxed scores must survive GC and keep their values while the
// result rows referencing them are alive.
func TestFloatArenaGC(t *testing.T) {
	var arena floatArena
	kept := make([]any, 0, 10000)
	for i := 0; i < 10000; i++ {
		v := arena.box(float64(i) + 0.25)
		if i%997 == 0 {
			kept = append(kept, v)
		}
	}
	runtime.GC()
	for j, v := range kept {
		want := float64(j*997) + 0.25
		if got, ok := v.(float64); !ok || got != want {
			t.Errorf("kept[%d] = %v (%T), want %v", j, v, v, want)
		}
	}
}

func TestSearchTypedResultSurvivesGC(t *testing.T) {
	d, ctx := searchTestDB(t)
	rows, err := d.Query(ctx, `SELECT id, text_score(description, 'noise cancelling headphones') FROM p WHERE id IN (1, 4, 7)`)
	if err != nil {
		t.Fatal(err)
	}
	runtime.GC()
	var scores []float64
	for row, ok := rows.Next(); ok; row, ok = rows.Next() {
		s, ok := row[1].(float64)
		if !ok {
			t.Fatalf("score type %T", row[1])
		}
		scores = append(scores, s)
	}
	if len(scores) != 3 || scores[0] <= 0 || scores[2] <= 0 {
		t.Errorf("scores after GC: %v", scores)
	}
}

var errStopTest = errors.New("stop")

func TestTypedScanEquivalence(t *testing.T) {
	d, ctx := searchTestDB(t)
	if _, err := d.Exec(ctx, `CREATE TABLE misc (id INTEGER PRIMARY KEY, i INTEGER, f REAL, s TEXT, b BLOB, n TEXT)`); err != nil {
		t.Fatal(err)
	}
	if _, err := d.Exec(ctx, `INSERT INTO misc VALUES (1, -5, 1.5, 'x', x'00ff', NULL), (2, 0, -0.0, '', x'', 'y')`); err != nil {
		t.Fatal(err)
	}
	var got []string
	err := d.ScanTableColumns(ctx, "misc", []string{"id", "i", "f", "s", "b", "n", "rowid"}, "", nil, func(vals []ColumnValue) error {
		parts := make([]string, len(vals))
		for i, v := range vals {
			switch v.Kind {
			case ColumnNull:
				parts[i] = "null"
			case ColumnInt:
				parts[i] = "int:" + strconv.FormatInt(v.Int, 10)
			case ColumnFloat:
				parts[i] = "float:" + strconv.FormatFloat(v.Float, 'g', -1, 64)
			case ColumnText:
				parts[i] = "text:" + v.Text
			case ColumnBlob:
				parts[i] = "blob:" + string(v.Blob)
			}
		}
		got = append(got, strings.Join(parts, "|"))
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	want := []string{
		"int:1|int:-5|float:1.5|text:x|blob:\x00\xff|null|int:1",
		"int:2|int:0|float:-0|text:|blob:|text:y|int:2",
	}
	if strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Errorf("scan:\n%q\nwant:\n%q", got, want)
	}
	// Equality filter with affinity: i = '−5' text form, s = 1 numeric.
	count := 0
	if err := d.ScanTableColumns(ctx, "misc", []string{"id"}, "i", "-5", func(vals []ColumnValue) error {
		count++
		return nil
	}); err != nil || count != 1 {
		t.Errorf("eq affinity count=%d err=%v", count, err)
	}
	count = 0
	if err := d.ScanTableColumns(ctx, "misc", []string{"id"}, "n", nil, func(vals []ColumnValue) error {
		count++
		return nil
	}); err != nil || count != 0 {
		t.Errorf("eq NULL count=%d err=%v", count, err)
	}
	// Callback error stops the scan and propagates.
	if err := d.ScanTableColumns(ctx, "misc", []string{"id"}, "", nil, func(vals []ColumnValue) error {
		return errStopTest
	}); !errors.Is(err, errStopTest) {
		t.Errorf("callback err=%v", err)
	}
	// Errors: missing table/column, view.
	if _, err := d.Exec(ctx, `CREATE VIEW vmisc AS SELECT id FROM misc`); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		table string
		cols  []string
		eq    string
	}{
		{"nope", []string{"id"}, ""},
		{"misc", []string{"nope"}, ""},
		{"misc", []string{"id"}, "nope"},
		{"vmisc", []string{"id"}, ""},
		{"misc", nil, ""},
	} {
		if err := d.ScanTableColumns(ctx, tc.table, tc.cols, tc.eq, 1, func(vals []ColumnValue) error { return nil }); err == nil {
			t.Errorf("scan %s %v eq=%q should error", tc.table, tc.cols, tc.eq)
		}
	}
	// Tx visibility + DB delegation inside explicit tx.
	tx, err := d.Begin(ctx, TxOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, `INSERT INTO misc VALUES (3, 1, 1, 'z', x'', NULL)`); err != nil {
		t.Fatal(err)
	}
	count = 0
	if err := tx.ScanTableColumns(ctx, "misc", []string{"id"}, "", nil, func(vals []ColumnValue) error {
		count++
		return nil
	}); err != nil || count != 3 {
		t.Errorf("in-tx scan count=%d err=%v, want 3", count, err)
	}
	// The DB handle still sees committed state while a Begin() tx is open.
	count = 0
	if err := d.ScanTableColumns(ctx, "misc", []string{"id"}, "", nil, func(vals []ColumnValue) error {
		count++
		return nil
	}); err != nil || count != 2 {
		t.Errorf("db scan during tx count=%d err=%v, want 2", count, err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	count = 0
	if err := d.ScanTableColumns(ctx, "misc", []string{"id"}, "", nil, func(vals []ColumnValue) error {
		count++
		return nil
	}); err != nil || count != 2 {
		t.Errorf("post-rollback scan count=%d err=%v, want 2", count, err)
	}
}
