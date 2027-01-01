package cqlite

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

func TestEncryptedDatabaseLeavesNoPlaintext(t *testing.T) {
	for _, o := range []Options{{}, {MemoryLimit: 1 << 20}, {PagedStorage: true}} {
		lim := o.MemoryLimit
		dir := t.TempDir()
		o.EncryptionKey = bytes.Repeat([]byte{7}, 32)
		d, err := Open(dir, o)
		if err != nil {
			t.Fatal(err)
		}
		d.Exec(t.Context(), `CREATE TABLE t(email TEXT PRIMARY KEY, v INT)`)
		d.Exec(t.Context(), `BEGIN`)
		for i := range 20000 {
			d.Exec(t.Context(), `INSERT INTO t VALUES(?,1)`, fmt.Sprintf("SECRETVALUE%08d", i))
		}
		d.Exec(t.Context(), `COMMIT`)
		d.Close()
		d, _ = Open(dir, o)
		d.Exec(t.Context(), `UPDATE t SET v=2 WHERE email='SECRETVALUE00000001'`)
		leaks := map[string]bool{}
		scan := func() {
			files, _ := filepath.Glob(filepath.Join(dir, "*"))
			for _, f := range files {
				if b, _ := os.ReadFile(f); bytes.Contains(b, []byte("SECRETVALUE")) {
					leaks[filepath.Base(f)] = true
				}
			}
		}
		scan()
		d.Close()
		scan()
		d2, err := Open(dir, o)
		if err != nil {
			t.Fatal(err)
		}
		if len(leaks) > 0 {
			t.Fatalf("limit %d: plaintext in %v", lim, leaks)
		}
		got := fmt.Sprint(queryAll(t, d2, `SELECT count(*), sum(v) FROM t`))
		if got != "[]interface {}{20000, 20001};" {
			t.Fatal(got)
		}
		d2.Close()
	}
}
