package kv

import (
	"bytes"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestLocksFence(t *testing.T) {
	dir := t.TempDir()
	d, err := Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	first, err := d.Lock("job", time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := d.Lock("job", time.Hour); !errors.Is(err, ErrLocked) {
		t.Fatal(err)
	}
	if err := d.Unlock("job", first+1); !errors.Is(err, ErrNotHeld) {
		t.Fatal(err)
	}
	if err := d.Renew("job", first, time.Millisecond); err != nil {
		t.Fatal(err)
	}
	time.Sleep(5 * time.Millisecond)
	if err := d.Renew("job", first, time.Hour); !errors.Is(err, ErrNotHeld) {
		t.Fatal("renewed an expired lock", err)
	}
	if err := d.Clear(); err != nil {
		t.Fatal(err)
	}
	d.Close()
	if d, err = Open(dir, Options{}); err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	second, err := d.Lock("job", time.Hour)
	if err != nil || second <= first {
		t.Fatalf("token %d after %d: %v", second, first, err)
	}
	if err := d.Unlock("job", second); err != nil {
		t.Fatal(err)
	}
}

func TestExportImport(t *testing.T) {
	src, _ := Open(t.TempDir(), Options{})
	defer src.Close()
	dst, _ := Open(t.TempDir(), Options{})
	defer dst.Close()
	src.SetWith("s", []byte{0, 1, 2}, SetOptions{TTL: time.Hour})
	src.HSet("h", Pair{Key: "f", Value: []byte("v")})
	src.SAdd("set", "a", "b")
	src.Push("l", Right, []byte("1"), []byte("2"))
	src.ZAdd("z", Member{Name: "m", Score: 1.5})
	var b bytes.Buffer
	if err := src.ExportJSON(&b, "*"); err != nil {
		t.Fatal(err)
	}
	dst.Set("h", []byte("was a string"))
	if n, err := dst.ImportJSON(&b); err != nil || n != 5 {
		t.Fatal(n, err)
	}
	var again, want bytes.Buffer
	src.ExportJSON(&want, "[^s]*")
	dst.ExportJSON(&again, "[^s]*")
	if !reflect.DeepEqual(want.Bytes(), again.Bytes()) {
		t.Fatalf("%s\n!=\n%s", again.String(), want.String())
	}
	if v, err := dst.Get("s"); err != nil || !bytes.Equal(v, []byte{0, 1, 2}) {
		t.Fatal(v, err)
	}
	if ttl, _ := dst.TTL("s"); ttl < time.Minute {
		t.Fatal("expiry lost", ttl)
	}

	env := "# c\nexport A=1\nB=\"two\\nlines\"\nC='x y'\n"
	if n, err := dst.ImportEnv(strings.NewReader(env), "app/"); err != nil || n != 3 {
		t.Fatal(n, err)
	}
	var out bytes.Buffer
	if err := dst.ExportEnv(&out, "app/"); err != nil || out.String() != "A=\"1\"\nB=\"two\\nlines\"\nC=\"x y\"\n" {
		t.Fatalf("%q %v", out.String(), err)
	}
	if _, err := dst.ImportEnv(strings.NewReader("D=1\nbad line\n"), "app/"); err == nil {
		t.Fatal("accepted a malformed file")
	}
	if _, err := dst.Get("app/D"); !errors.Is(err, ErrNotFound) {
		t.Fatal("a rejected file was partly applied")
	}
}
