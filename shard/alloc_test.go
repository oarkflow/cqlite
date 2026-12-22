package shard

import "testing"

func TestRowKeyCanonical(t *testing.T) {
	if rowKey([]any{int64(1), "a"}) != rowKey([]any{1.0, "a"}) {
		t.Fatal("1 and 1.0 must group together")
	}
	if rowKey([]any{"1|a"}) == rowKey([]any{int64(1), "a"}) {
		t.Fatal("distinct rows must not collide")
	}
	if rowKey([]any{nil}) == rowKey([]any{"n"}) {
		t.Fatal("nil and 'n' must differ")
	}
	if rowKey([]any{[]byte{1, 2}}) != rowKey([]any{[]byte{1, 2}}) {
		t.Fatal("equal blobs must match")
	}
}

func TestNormalizeParamsPrescan(t *testing.T) {
	// ':' inside a string literal: prescan lexes, finds no named param,
	// statement untouched.
	sql, args, err := normalizeParams("SELECT * FROM t WHERE x = 'a:b' AND id = ?", []any{int64(1)})
	if err != nil || sql != "SELECT * FROM t WHERE x = 'a:b' AND id = ?" || len(args) != 1 {
		t.Fatalf("got %q %v %v", sql, args, err)
	}
	sql, args, err = normalizeParams("SELECT * FROM t WHERE id = ?", []any{int64(2)})
	if err != nil || len(args) != 1 || args[0] != int64(2) {
		t.Fatalf("got %q %v %v", sql, args, err)
	}
}
