package cluster

import (
	"encoding/json"
	"fmt"
	"reflect"
	"testing"
)

// marshalCommand must decode to exactly what json.Marshal(command) decodes
// to, including tricky strings, so old and new log entries interoperate.
func TestMarshalCommandEquivalence(t *testing.T) {
	cmds := []command{
		{},
		{SQL: "INSERT INTO t VALUES (?, ?)", Args: []wireArg{{T: "i", V: json.RawMessage("42")}, {T: "s", V: json.RawMessage(`"x"`)}}},
		{Op: "prepare", TxID: "tx\"\\\n<>&\x01\xff", Stmts: []wireStmt{
			{SQL: "UPDATE t SET a = :n WHERE b = 'üñïçødé'", Args: []wireArg{{N: "n", T: "f", V: json.RawMessage("1.5")}, {T: "n"}}},
			{SQL: "DELETE FROM t"},
		}},
		{Op: "commit", TxID: "abc"},
	}
	for i, cmd := range cmds {
		var want, got command
		raw, _ := json.Marshal(cmd)
		if err := json.Unmarshal(raw, &want); err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(marshalCommand(cmd), &got); err != nil {
			t.Fatalf("cmd %d: %v (%s)", i, err, marshalCommand(cmd))
		}
		if !reflect.DeepEqual(want, got) {
			t.Fatalf("cmd %d:\nwant %+v\ngot  %+v", i, want, got)
		}
	}
}

func TestAppendJSONStringValid(t *testing.T) {
	for _, s := range []string{"", "plain", "a\"b\\c\nd\te\rf", "<>&", "üñï", "\x00\x1f\x7f", "\xff\xfe invalid", "lone\x80continuation", "\xed\xa0\x80 surrogate", "\xf4\x90\x80\x80 too big"} {
		enc := appendJSONString(nil, s)
		var viaJSON, viaManual string
		raw, _ := json.Marshal(s)
		if err := json.Unmarshal(raw, &viaJSON); err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(enc, &viaManual); err != nil {
			t.Fatalf("%q: manual encoding %s invalid: %v", s, enc, err)
		}
		if viaJSON != viaManual {
			t.Fatalf("%q: json %q manual %q", s, viaJSON, viaManual)
		}
	}
}

func TestEncodeDecodeArgsRoundTrip(t *testing.T) {
	args := []any{nil, int64(-9223372036854775808), int(7), true, false, 1.25, "text with \"quotes\" and \\ slash", "plain", []byte{0, 1, 2, 255}}
	wa, err := encodeArgs(args)
	if err != nil {
		t.Fatal(err)
	}
	got, err := decodeArgs(wa)
	if err != nil {
		t.Fatal(err)
	}
	want := []any{nil, int64(-9223372036854775808), int64(7), int64(1), int64(0), 1.25, "text with \"quotes\" and \\ slash", "plain", []byte{0, 1, 2, 255}}
	if !reflect.DeepEqual(want, got) {
		t.Fatalf("want %#v\ngot  %#v", want, got)
	}
}

func TestTablesOfAndCheck(t *testing.T) {
	cases := map[string][]string{
		"SELECT * FROM Customers c JOIN orders o ON o.customer_id = c.id WHERE c.id = 1": {"customers", "orders"},
		"INSERT INTO t VALUES (1)":                    {"t"},
		"CREATE TABLE IF NOT EXISTS Foo (id INTEGER)": {"foo"},
		"CREATE INDEX i ON Bar (x)":                   {"bar"},
		"SELECT * FROM a, b WHERE a.id = b.id":        {"a", "b"},
		"UPDATE T SET x = 1; DELETE FROM U":           {"t", "u"},
	}
	for sql, want := range cases {
		if got := TablesOf(sql); !reflect.DeepEqual(want, got) {
			t.Errorf("TablesOf(%q) = %v, want %v", sql, got, want)
		}
	}
	for _, sql := range []string{"INSERT INTO t VALUES (random())", "VACUUM", "SELECT now()", "begin"} {
		if err := Check(sql); err == nil {
			t.Errorf("Check(%q) = nil, want error", sql)
		}
	}
	for _, sql := range []string{"INSERT INTO t VALUES (?)", "SELECT * FROM t WHERE x = 'now()'", "UPDATE t SET x = 1"} {
		if err := Check(sql); err != nil {
			t.Errorf("Check(%q) = %v, want nil", sql, err)
		}
	}
	_ = fmt.Sprint()
}
