package cqlite

import (
	"bytes"
	"context"
	"math"
	"reflect"
	"strings"
	"sync"
	"testing"
)

// The direct (no argument slice) search dispatch must be indistinguishable
// from the registered slice implementations: values, types, NULLs, errors.
func TestSearchDirectEquivalence(t *testing.T) {
	cases := []struct {
		name string
		args []any
	}{
		{"text_score", []any{"Wireless headphones, noise cancelling headphones", "noise headphones"}},
		{"text_score", []any{"héllo wörld héllo", "HÉLLO"}},
		{"text_score", []any{[]byte("alpha beta alpha"), []byte("alpha gamma")}},
		{"text_score", []any{"alpha", ""}},
		{"text_score", []any{nil, "alpha"}},
		{"text_score", []any{"alpha", nil}},
		{"text_score", []any{int64(42), "42"}},
		{"text_score", []any{"only-one"}},
		{"text_score", []any{"a", "b", "c"}},
		{"similarity", []any{"[1, 0, 0]", "[0.5, 0.5, 0]"}},
		{"similarity", []any{"[1,2]", "[1,2,3]"}},
		{"similarity", []any{"[0,0]", "[1,1]"}},
		{"similarity", []any{"nope", "[1]"}},
		{"similarity", []any{"[]", "[1]"}},
		{"similarity", []any{nil, "[1]"}},
		{"similarity", []any{"[1]", nil}},
		{"similarity", []any{[]byte("[1,0]"), []byte("[1,0]")}},
		{"similarity", []any{"[1]"}},
		{"hybrid_score", []any{0.5, 1.0}},
		{"hybrid_score", []any{0.5, 1.0, 0.4, 0.6}},
		{"hybrid_score", []any{nil, 1.0}},
		{"hybrid_score", []any{0.5, nil}},
		{"hybrid_score", []any{nil, nil}},
		{"hybrid_score", []any{nil, nil, -1.0, -1.0}}, // NULL pair wins over bad weights
		{"hybrid_score", []any{0.5, 1.0, -1.0, 2.0}},
		{"hybrid_score", []any{0.5, 1.0, 0.0, 0.0}},
		{"hybrid_score", []any{0.5, 1.0, nil, nil}},
		{"hybrid_score", []any{0.5}},
		{"hybrid_score", []any{0.5, 1.0, 1.0}},
		{"fuzzy_match", []any{"wireless headphones here", "hedphones", int64(2)}},
		{"fuzzy_match", []any{"héllo wörld", "wörld", int64(0)}},
		{"fuzzy_match", []any{"alpha beta", "gamma", int64(1)}},
		{"fuzzy_match", []any{"alpha", "alpha", int64(-1)}},
		{"fuzzy_match", []any{nil, "alpha", int64(1)}},
		{"fuzzy_match", []any{"alpha", nil, int64(1)}},
		{"fuzzy_match", []any{"alpha", "alpha", nil}},
		{"fuzzy_match", []any{"alpha", "alpha"}},
		{"levenshtein", []any{"kitten", "sitting"}},
		{"levenshtein", []any{"Héllo", "héllo"}},
		{"levenshtein", []any{"", "abc"}},
		{"levenshtein", []any{nil, "abc"}},
		{"levenshtein", []any{"abc", nil}},
		{"levenshtein", []any{int64(123), "124"}},
		{"levenshtein", []any{"abc"}},
	}
	sliceFns := map[string]ScalarFunc{
		"text_score": fnTextScore, "similarity": fnSimilarity,
		"hybrid_score": fnHybridScore, "fuzzy_match": fnFuzzyMatch,
		"levenshtein": fnLevenshtein,
	}
	for _, tc := range cases {
		want, wantErr := sliceFns[tc.name](tc.args)
		var a [4]any
		copy(a[:], tc.args)
		got, handled, err := callSearchFuncDirect(tc.name, a[0], a[1], a[2], a[3], len(tc.args))
		if !handled {
			t.Fatalf("%s %v: direct path not handled", tc.name, tc.args)
		}
		if (err == nil) != (wantErr == nil) || (err != nil && err.Error() != wantErr.Error()) {
			t.Fatalf("%s %v: err = %v, want %v", tc.name, tc.args, err, wantErr)
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("%s %v: got %#v (%T), want %#v (%T)", tc.name, tc.args, got, got, want, want)
		}
	}
	// Typed API agrees with the SQL functions.
	if got := TextScore("noise cancelling headphones", "noise headphones"); got <= 0 || got >= 1 {
		t.Fatalf("TextScore = %v", got)
	}
	if got, err := Similarity("[1,0]", "[1,0]"); err != nil || got != 1 {
		t.Fatalf("Similarity = %v, %v", got, err)
	}
	if !FuzzyMatch("wireless headphones", "hedphones", 2) || Levenshtein("kitten", "sitting") != 3 {
		t.Fatal("typed fuzzy/levenshtein disagree")
	}
}

// A user override (or unregister) of a search name must win over the
// direct dispatch, exactly as it wins over the registered function.
func TestSearchDirectRespectsOverride(t *testing.T) {
	d, err := Open(":memory:", Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	ctx := context.Background()
	query := func(sql string) any {
		rows, err := d.Query(ctx, sql)
		if err != nil {
			t.Fatal(err)
		}
		row, ok := rows.Next()
		if !ok {
			t.Fatal("no row for " + sql)
		}
		return row[0]
	}
	if got := query(`SELECT text_score('alpha alpha', 'alpha')`); got != TextScore("alpha alpha", "alpha") {
		t.Fatalf("text_score = %#v", got)
	}
	if got := query(`SELECT text_score(NULL, 'alpha'), similarity(NULL, '[1]'), levenshtein(NULL, 'a'), fuzzy_match(NULL, 'a', 1), hybrid_score(NULL, NULL)`); got != nil {
		t.Fatalf("NULL handling = %#v", got)
	}
	RegisterFunction("text_score", func(args []any) (any, error) { return 42.5, nil })
	defer RegisterFunction("text_score", fnTextScore)
	if got := query(`SELECT text_score('alpha', 'alpha')`); got != 42.5 {
		t.Fatalf("override ignored: text_score = %#v, want 42.5", got)
	}
	UnregisterFunction("text_score")
	if _, err := d.Query(ctx, `SELECT text_score('alpha', 'alpha')`); err == nil {
		t.Fatal("unregistered text_score still callable")
	}
	RegisterFunction("text_score", fnTextScore)
	// NaN results normalise to NULL: Inf weight makes the weighted mean
	// Inf/Inf. The slice path agrees (NaN), evalFunc maps it to NULL.
	if got := query(`SELECT hybrid_score(0.5, 0.5, 1e308 * 10, 1)`); got != nil {
		t.Fatalf("hybrid_score NaN = %#v, want NULL", got)
	}
}

// Snapshot isolation across the tail-claim append path: appends past the
// fork point, rival appenders, truncate-then-append into snapshot rows,
// and Mut/Set of snapshot rows after claiming.
func TestRowStoreClaimIsolation(t *testing.T) {
	mk := func(n int) rowStore {
		var s rowStore
		for i := 0; i < n; i++ {
			s.Append(rv(int64(i)))
		}
		return s
	}
	check := func(label string, s *rowStore, want []int64) {
		t.Helper()
		if s.Len() != len(want) {
			t.Fatalf("%s: len %d want %d", label, s.Len(), len(want))
		}
		for i, id := range want {
			r := s.At(i)
			if r.RowID != id || r.Pos[0] != id || r.Values["id"] != id {
				t.Fatalf("%s: row %d = %v/%v/%v want %d", label, i, r.RowID, r.Pos[0], r.Values["id"], id)
			}
		}
	}
	ids := func(n int) []int64 {
		out := make([]int64, n)
		for i := range out {
			out[i] = int64(i)
		}
		return out
	}

	// Append past the fork point (claim), then Mut/Set snapshot rows and
	// appended rows; the snapshot must not move.
	base := mk(300) // tail chunk 44/256
	snap := base.Fork()
	for i := 300; i < 600; i++ { // crosses into a fresh chunk
		base.Append(rv(int64(i)))
	}
	check("snap after appends", &snap, ids(300))
	r := base.Mut(10) // snapshot row in a full chunk
	r.RowID, r.Pos[0], r.Values["id"] = -10, int64(-10), int64(-10)
	r = base.Mut(299) // snapshot row in the claimed tail chunk
	r.RowID, r.Pos[0], r.Values["id"] = -299, int64(-299), int64(-299)
	base.Set(301, rv(-301)) // appended row
	check("snap after mut/set", &snap, ids(300))
	want := ids(600)
	want[10], want[299], want[301] = -10, -299, -301
	check("base after mut/set", &base, want)

	// Rival appenders from one snapshot: both append, neither sees the
	// other's rows.
	base = mk(100)
	a := base.Fork()
	b := base.Fork()
	for i := 0; i < 50; i++ {
		a.Append(rv(int64(1000 + i)))
		b.Append(rv(int64(2000 + i)))
	}
	check("rival base", &base, ids(100))
	wantA, wantB := ids(100), ids(100)
	for i := 0; i < 50; i++ {
		wantA = append(wantA, int64(1000+i))
		wantB = append(wantB, int64(2000+i))
	}
	check("rival a", &a, wantA)
	check("rival b", &b, wantB)

	// Truncate below the fork point, then append over snapshot slots
	// (the physical-shrink case): must copy, snapshot intact. Also
	// claim-then-truncate-then-append on the claiming store itself.
	base = mk(300)
	snap = base.Fork()
	base.Append(rv(300)) // claim
	base.Truncate(250)
	for i := 0; i < 60; i++ {
		base.Append(rv(int64(5000 + i)))
	}
	check("snap after shrink-append", &snap, ids(300))
	want = ids(250)
	for i := 0; i < 60; i++ {
		want = append(want, int64(5000+i))
	}
	check("base after shrink-append", &base, want)

	// Fork of a claiming store: the fork appends (re-claim after
	// release), the original then appends too (must copy), and both
	// mutate snapshot rows.
	base = mk(100)
	base.Append(rv(100)) // sole owner, no claim needed
	snap = base.Fork()
	snap.Append(rv(1000)) // claims the tail
	base.Append(rv(2000)) // rival: copies
	snap.Mut(50).Pos[0] = int64(-50)
	base.Mut(50).Pos[0] = int64(-51)
	if snap.At(50).Pos[0] != int64(-50) || base.At(50).Pos[0] != int64(-51) {
		t.Fatalf("fork-of-claimer mut: snap %v base %v", snap.At(50).Pos[0], base.At(50).Pos[0])
	}
	if snap.Len() != 102 || base.Len() != 102 || snap.At(101).RowID != 1000 || base.At(101).RowID != 2000 {
		t.Fatalf("fork-of-claimer appends: snap %d/%v base %d/%v",
			snap.Len(), snap.At(101).RowID, base.Len(), base.At(101).RowID)
	}

	// Concurrent snapshot reads while the writer appends through the
	// claimed tail and mutates appended rows: run under -race.
	base = mk(300)
	snap = base.Fork()
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 300; i < 900; i++ {
			base.Append(rv(int64(i)))
			base.Mut(i).Pos[0] = int64(i)
		}
	}()
	for i := 0; i < 200; i++ {
		check("concurrent snap", &snap, ids(300))
	}
	wg.Wait()
	check("concurrent snap final", &snap, ids(300))
	if base.Len() != 900 {
		t.Fatalf("concurrent base len %d", base.Len())
	}
}

// appendRowVersion must produce exactly encodeRowVersion's bytes, and
// encodedRowVersionSize its exact length, including error cases.
func TestAppendRowVersionEquivalence(t *testing.T) {
	schema := rowCodecTestSchema()
	rows := []rowVersion{
		{RowID: 7, Created: 11, Deleted: 13, Pos: []any{int64(7), 3.5, "Ada", []byte("bytes"), nil}},
		{RowID: -1, Pos: []any{int64(-9223372036854775808), math.Inf(1), strings.Repeat("x", 300), []byte{}, nil}},
		{RowID: 0, Pos: []any{nil, nil, nil, nil, nil}},
		{RowID: 123456789, Created: 1 << 40, Pos: []any{int32(-5), float32(1.25), "", []byte(nil), true}},
		{RowID: 9, Values: map[string]any{"id": int64(9), "name": "map-only"}},
	}
	for i, row := range rows {
		want, err := encodeRowVersion(schema, row)
		if err != nil {
			t.Fatalf("row %d: %v", i, err)
		}
		size, err := encodedRowVersionSize(schema, row)
		if err != nil || size != len(want) {
			t.Fatalf("row %d: size %d err %v, want %d", i, size, err, len(want))
		}
		prefix := []byte("prefix!")
		got, err := appendRowVersion(append([]byte(nil), prefix...), schema, row)
		if err != nil {
			t.Fatalf("row %d: %v", i, err)
		}
		if !bytes.Equal(got[:len(prefix)], prefix) || !bytes.Equal(got[len(prefix):], want) {
			t.Fatalf("row %d: append bytes differ from encode bytes", i)
		}
		// Appending into spare capacity must not allocate (the map-only
		// row still pays ensurePositioned, as encodeRowVersion did).
		if len(row.Pos) > 0 {
			buf := make([]byte, 0, len(want))
			if n := testing.AllocsPerRun(50, func() {
				buf, _ = appendRowVersion(buf[:0], schema, row)
			}); n != 0 {
				t.Fatalf("row %d: appendRowVersion allocs/run = %v, want 0", i, n)
			}
		}
	}
	// Error cases: same error, dst length unchanged.
	bad := []rowVersion{
		{RowID: 1, Pos: []any{uint64(math.MaxInt64) + 1, nil, nil, nil, nil}},
		{RowID: 1, Pos: []any{struct{ X int }{1}, nil, nil, nil, nil}},
	}
	for i, row := range bad {
		_, wantErr := encodeRowVersion(schema, row)
		if wantErr == nil {
			t.Fatalf("bad row %d: encode succeeded", i)
		}
		dst := []byte("keep")
		got, err := appendRowVersion(dst, schema, row)
		if err == nil || err.Error() != wantErr.Error() {
			t.Fatalf("bad row %d: err = %v, want %v", i, err, wantErr)
		}
		if string(got) != "keep" {
			t.Fatalf("bad row %d: dst = %q, want unchanged", i, got)
		}
		if _, err := encodedRowVersionSize(schema, row); err == nil || err.Error() != wantErr.Error() {
			t.Fatalf("bad row %d: size err = %v, want %v", i, err, wantErr)
		}
	}
	if _, err := appendRowVersion(nil, nil, rows[0]); err == nil {
		t.Fatal("nil schema append succeeded")
	}
}
