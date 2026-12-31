package platform

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	cqlite "github.com/oarkflow/cqlite"
)

// A directory written by the SQL-backed KV keeps its data, and the old table.
func TestKVMigratesSQLRows(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	db, err := cqlite.Open(filepath.Join(dir, "platform.cq"), cqlite.Options{})
	if err != nil {
		t.Fatal(err)
	}
	exec := func(q string, args ...any) {
		t.Helper()
		if _, err := db.Exec(ctx, q, args...); err != nil {
			t.Fatal(err)
		}
	}
	exec(`CREATE TABLE platform_kv (ns TEXT NOT NULL, k TEXT NOT NULL, v BLOB NOT NULL,
		expires_at INTEGER NOT NULL DEFAULT 0, PRIMARY KEY (ns, k))`)
	exec(`INSERT INTO platform_kv VALUES (?, ?, ?, ?)`, "app", "kept", []byte("v1"), int64(0))
	exec(`INSERT INTO platform_kv VALUES (?, ?, ?, ?)`, "app", "later", []byte("v2"), time.Now().Add(time.Hour).UnixNano())
	exec(`INSERT INTO platform_kv VALUES (?, ?, ?, ?)`, "app", "expired", []byte("v3"), int64(1))
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	for pass := 0; pass < 2; pass++ {
		p, err := Open(dir, nil)
		if err != nil {
			t.Fatal(err)
		}
		for key, want := range map[string]string{"kept": "v1", "later": "v2"} {
			if v, err := p.KVGet(ctx, "app", key); err != nil || string(v) != want {
				t.Fatalf("pass %d %s: %q %v", pass, key, v, err)
			}
		}
		if _, err := p.KVGet(ctx, "app", "expired"); err != ErrNotFound {
			t.Fatalf("expired row came back: %v", err)
		}
		row, err := p.queryOne(ctx, `SELECT COUNT(*) FROM platform_kv_migrated`)
		if err != nil || asInt64(row[0]) != 3 {
			t.Fatalf("old rows: %v %v", row, err)
		}
		p.Close()
	}
}

// Secrets written to the former table stay readable, version by version.
func TestSecretsMigrateAndDelete(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	p, err := Open(dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := p.db.Exec(ctx, `CREATE TABLE platform_secrets (name TEXT NOT NULL, version INTEGER NOT NULL,
		cipher BLOB NOT NULL, created_at INTEGER NOT NULL, PRIMARY KEY (name, version))`); err != nil {
		t.Fatal(err)
	}
	for _, v := range []int{2, 1} { // newest first: latest must not go back
		nonce := make([]byte, p.aead.NonceSize())
		nonce[0] = byte(v)
		sealed := p.aead.Seal(nonce, nonce, []byte{byte('0' + v)}, secretAAD("old", v))
		if _, err := p.db.Exec(ctx, `INSERT INTO platform_secrets VALUES (?, ?, ?, ?)`, "old", int64(v), sealed, int64(1)); err != nil {
			t.Fatal(err)
		}
	}
	p.Close()
	if p, err = Open(dir, nil); err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	for version, want := range map[int]string{0: "2", 1: "1", 2: "2"} {
		if v, err := p.SecretGet(ctx, "old", version); err != nil || string(v) != want {
			t.Fatalf("v%d: %q %v", version, v, err)
		}
	}
	if n, err := p.SecretSet(ctx, "old", []byte("3")); err != nil || n != 3 {
		t.Fatal(n, err)
	}
	if _, err := p.SecretSet(ctx, "older", []byte("x")); err != nil {
		t.Fatal(err)
	}
	if v, err := p.SecretVersions(ctx, "old"); err != nil || len(v) != 3 || v[2] != 3 {
		t.Fatal(v, err)
	}
	if keys, err := p.KV().Keys("*", "", 0); err != nil || len(keys) != 0 {
		t.Fatalf("secrets visible in the KV: %v %v", keys, err)
	}
	if err := p.SecretDelete(ctx, "old"); err != nil {
		t.Fatal(err)
	}
	if _, err := p.SecretGet(ctx, "old", 1); err != ErrNotFound {
		t.Fatal(err)
	}
	if names, err := p.SecretList(ctx); err != nil || len(names) != 1 || names[0] != "older" {
		t.Fatal(names, err)
	}
}
