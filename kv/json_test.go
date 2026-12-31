package kv

import (
	"errors"
	"testing"
	"time"
)

func TestJSONPaths(t *testing.T) {
	d, err := Open(t.TempDir(), Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	set := func(path, value string) {
		t.Helper()
		if err := d.JSONSet("doc", path, []byte(value)); err != nil {
			t.Fatalf("set %s: %v", path, err)
		}
	}
	want := func(path, value string) {
		t.Helper()
		got, err := d.JSONGet("doc", path)
		if err != nil || string(got) != value {
			t.Fatalf("get %s = %s %v, want %s", path, got, err, value)
		}
	}
	set("user.name", `"ann<b>"`)
	set("$.user.tags", `["a"]`)
	set("user.tags.1", `"b"`)
	set("big", `9007199254740993`)
	want("", `{"big":9007199254740993,"user":{"name":"ann<b>","tags":["a","b"]}}`)
	want("user.tags.-1", `"b"`)
	if _, err := d.Expire("doc", time.Hour); err != nil {
		t.Fatal(err)
	}
	if removed, err := d.JSONDelete("doc", "user.tags.0"); err != nil || !removed {
		t.Fatal(removed, err)
	}
	want("user.tags", `["b"]`)
	if ttl, err := d.TTL("doc"); err != nil || ttl <= 0 {
		t.Fatalf("expiry lost: %v %v", ttl, err)
	}
	if _, err := d.JSONGet("doc", "user.none"); !errors.Is(err, ErrNotFound) {
		t.Fatal(err)
	}
	if err := d.JSONSet("doc", "big.x", []byte("1")); !errors.Is(err, ErrPath) {
		t.Fatal(err)
	}
	if err := d.JSONSet("doc", "x", []byte("1 2")); !errors.Is(err, ErrNotJSON) {
		t.Fatal(err)
	}
}
