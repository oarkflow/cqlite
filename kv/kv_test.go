package kv

import (
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"
)

func openTest(t *testing.T, dir string, o Options) *DB {
	t.Helper()
	d, err := Open(dir, o)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { d.Close() })
	return d
}

func must[T any](v T, err error) T {
	if err != nil {
		panic(err)
	}
	return v
}

func eq(t *testing.T, got, want any) {
	t.Helper()
	if fmt.Sprintf("%v", got) != fmt.Sprintf("%v", want) {
		t.Fatalf("got %v, want %v", got, want)
	}
}

func TestStringsExpiryAndConditions(t *testing.T) {
	d := openTest(t, t.TempDir(), Options{ReapInterval: -1})
	if _, err := d.Get("a"); !errors.Is(err, ErrNotFound) {
		t.Fatal(err)
	}
	if err := d.Set("a", []byte("1")); err != nil {
		t.Fatal(err)
	}
	eq(t, string(must(d.Get("a"))), "1")
	eq(t, must(d.SetWith("a", []byte("2"), SetOptions{NX: true})), false)
	eq(t, must(d.SetWith("b", []byte("2"), SetOptions{XX: true})), false)
	eq(t, must(d.SetWith("b", []byte("2"), SetOptions{NX: true, TTL: time.Hour})), true)
	if ttl := must(d.TTL("b")); ttl <= 59*time.Minute || ttl > time.Hour {
		t.Fatal(ttl)
	}
	eq(t, must(d.SetWith("b", []byte("3"), SetOptions{KeepTTL: true})), true)
	if must(d.TTL("b")) == 0 {
		t.Fatal("expiry was dropped")
	}
	eq(t, must(d.IncrBy("a", 41)), 42)
	eq(t, must(d.Append("a", []byte("!"))), 3)
	if _, err := d.IncrBy("a", 1); !errors.Is(err, ErrNotNumber) {
		t.Fatal(err)
	}

	must(d.SetWith("gone", []byte("x"), SetOptions{TTL: time.Millisecond}))
	must(d.SetWith("kept", []byte("x"), SetOptions{TTL: time.Millisecond}))
	if err := d.Set("kept", []byte("y")); err != nil { // rewritten without expiry
		t.Fatal(err)
	}
	time.Sleep(5 * time.Millisecond)
	if _, err := d.Get("gone"); !errors.Is(err, ErrNotFound) {
		t.Fatal("expired value returned")
	}
	eq(t, must(d.Type("gone")), None)
	must(d.Reap(100))
	eq(t, string(must(d.Get("kept"))), "y")
	eq(t, must(d.Keys("*", "", 0)), []string{"a", "b", "kept"})
	eq(t, must(d.Keys("k*", "", 0)), []string{"kept"})
	eq(t, must(d.Keys("*", "a", 1)), []string{"b"})
	eq(t, must(d.Delete("a")), true)
	eq(t, must(d.Delete("a")), false)
}

func TestCollections(t *testing.T) {
	d := openTest(t, t.TempDir(), Options{ReapInterval: -1})

	eq(t, must(d.HSet("h", Pair{"b", []byte("2")}, Pair{"a", []byte("1")}, Pair{"a", []byte("9")})), 2)
	eq(t, string(must(d.HGet("h", "a"))), "9")
	eq(t, must(d.HIncrBy("h", "a", 1)), 10)
	eq(t, len(must(d.HGetAll("h"))), 2)
	eq(t, must(d.HDel("h", "a", "a", "zz")), 1)
	eq(t, must(d.Len("h", Hash)), 1)
	if _, err := d.Get("h"); !errors.Is(err, ErrWrongType) {
		t.Fatal(err)
	}
	if _, err := d.SAdd("h", "x"); !errors.Is(err, ErrWrongType) {
		t.Fatal(err)
	}
	eq(t, must(d.HDel("h", "b")), 1)
	eq(t, must(d.Type("h")), None) // empty collections disappear

	eq(t, must(d.SAdd("s1", "a", "b", "c", "a")), 3)
	eq(t, must(d.SAdd("s2", "b", "c", "d")), 3)
	eq(t, must(d.SCombine(Union, "s1", "s2")), []string{"a", "b", "c", "d"})
	eq(t, must(d.SCombine(Intersect, "s1", "s2")), []string{"b", "c"})
	eq(t, must(d.SCombine(Difference, "s1", "s2")), []string{"a"})
	eq(t, must(d.SRem("s1", "a", "q")), 1)
	eq(t, must(d.SIsMember("s1", "a")), false)

	d.Push("l", Right, []byte("b"), []byte("c"))
	d.Push("l", Left, []byte("a"))
	eq(t, must(d.Range("l", 0, -1)), [][]byte{[]byte("a"), []byte("b"), []byte("c")})
	eq(t, must(d.Range("l", -2, -1)), [][]byte{[]byte("b"), []byte("c")})
	if err := d.LSet("l", -1, []byte("z")); err != nil {
		t.Fatal(err)
	}
	eq(t, string(must(d.Pop("l", Right))), "z")
	if err := d.Trim("l", 1, 1); err != nil {
		t.Fatal(err)
	}
	eq(t, must(d.Range("l", 0, -1)), [][]byte{[]byte("b")})

	eq(t, must(d.ZAdd("z", Member{"b", 2}, Member{"a", -1.5}, Member{"c", 10})), 3)
	eq(t, must(d.ZAdd("z", Member{"c", 0})), 0)
	eq(t, must(d.ZRange("z", 0, -1, false)), []Member{{"a", -1.5}, {"c", 0}, {"b", 2}})
	eq(t, must(d.ZRange("z", 0, 1, true)), []Member{{"b", 2}, {"c", 0}})
	eq(t, must(d.ZRangeByScore("z", -1.5, 0, 0, -1)), []Member{{"a", -1.5}, {"c", 0}})
	eq(t, must(d.ZRangeByScore("z", math.Inf(-1), math.Inf(1), 1, 1)), []Member{{"c", 0}})
	eq(t, must(d.ZRank("z", "b")), 2)
	eq(t, must(d.ZIncrBy("z", "a", 100)), 98.5)
	eq(t, must(d.ZRem("z", "a")), 1)

	// Overwriting or deleting a collection must not leave elements behind.
	if err := d.Set("s2", []byte("now a string")); err != nil {
		t.Fatal(err)
	}
	must(d.Delete("s2"))
	must(d.SAdd("s2", "only"))
	eq(t, must(d.SMembers("s2")), []string{"only"})

	// An expired collection starts over.
	must(d.Expire("s2", time.Millisecond))
	time.Sleep(5 * time.Millisecond)
	eq(t, must(d.Type("s2")), None)
	must(d.SAdd("s2", "fresh"))
	eq(t, must(d.SMembers("s2")), []string{"fresh"})
}

func TestAtomicIsAllOrNothing(t *testing.T) {
	d := openTest(t, t.TempDir(), Options{})
	boom := errors.New("boom")
	err := d.Atomic(func(tx *Tx) error {
		tx.Set("a", []byte("1"))
		tx.SAdd("s", "x")
		return boom
	})
	if !errors.Is(err, boom) {
		t.Fatal(err)
	}
	eq(t, must(d.Keys("*", "", 0)), []string{})
	if err := d.Atomic(func(tx *Tx) error {
		tx.Set("a", []byte("1"))
		eq(t, string(must(tx.Get("a"))), "1") // reads its own writes
		tx.SAdd("s", "x", "y")
		eq(t, must(tx.SMembers("s")), []string{"x", "y"})
		tx.SRem("s", "x")
		eq(t, must(tx.SMembers("s")), []string{"y"})
		tx.Delete("a")
		eq(t, must(tx.Type("a")), None)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	eq(t, must(d.Keys("*", "", 0)), []string{"s"})
}

func TestPersistenceAndEncryption(t *testing.T) {
	dir := t.TempDir()
	key := []byte("0123456789abcdef0123456789abcdef")
	o := Options{EncryptionKey: key, MemtableBytes: 4096} // forces table files
	d := openTest(t, dir, o)
	want := map[string]string{}
	r := rand.New(rand.NewSource(1))
	for i := 0; i < 3000; i++ {
		k := "k" + strconv.Itoa(r.Intn(500))
		if r.Intn(5) == 0 {
			must(d.Delete(k))
			delete(want, k)
			continue
		}
		v := strconv.Itoa(i)
		if err := d.Set(k, []byte(v)); err != nil {
			t.Fatal(err)
		}
		want[k] = v
	}
	must(d.HSet("h", Pair{"f", []byte("secret")}))
	d.Close()

	d = openTest(t, dir, o)
	got := map[string]string{}
	var order []string
	if err := d.Scan("k", "", func(k string, v []byte) bool {
		got[k] = string(v)
		order = append(order, k)
		return true
	}); err != nil {
		t.Fatal(err)
	}
	if len(got) != len(want) || !slices.IsSorted(order) {
		t.Fatalf("got %d keys, want %d", len(got), len(want))
	}
	for k, v := range want {
		eq(t, got[k], v)
	}
	eq(t, string(must(d.HGet("h", "f"))), "secret")
	eq(t, must(d.Type("h")), Hash)
	d.Close()

	wrong := openTest(t, dir, Options{EncryptionKey: []byte("x123456789abcdef0123456789abcdef")})
	if _, err := wrong.HGet("h", "f"); err == nil {
		t.Fatal("decrypted with the wrong key")
	}
}

func TestConcurrentDurableWrites(t *testing.T) {
	dir := t.TempDir()
	d := openTest(t, dir, Options{Sync: SyncData})
	var wg sync.WaitGroup
	for w := 0; w < 32; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 50; i++ {
				if err := d.Set(fmt.Sprintf("w%02d-%02d", w, i), []byte("v")); err != nil {
					t.Error(err)
				}
				if _, err := d.IncrBy("total", 1); err != nil {
					t.Error(err)
				}
			}
		}()
	}
	wg.Wait()
	d.Close()
	d = openTest(t, dir, Options{})
	eq(t, string(must(d.Get("total"))), "1600")
	eq(t, len(must(d.Keys("w*", "", 0))), 1600)
}

func TestEventsAndBlockingPop(t *testing.T) {
	d := openTest(t, t.TempDir(), Options{})
	w := d.Watch("user:*")
	g := d.Guard("balance")
	d.Set("user:1", []byte("a"))
	d.Set("other", []byte("b"))
	eq(t, <-w.C, Event{"set", "user:1"})
	eq(t, g.Dirty(), false)
	d.Set("balance", []byte("1"))
	eq(t, g.Dirty(), true)
	w.Close()
	g.Close()

	s := d.Subscribe([]string{"news"}, []string{"n*"})
	eq(t, d.Publish("news", []byte("hi")), 2)
	eq(t, string((<-s.C).Payload), "hi")
	s.Close()
	eq(t, d.Publish("news", nil), 0)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for i := 0; i < 50; i++ {
		go func() {
			if _, err := d.Push("q", Right, []byte("job")); err != nil {
				t.Error(err)
			}
		}()
		k, v, err := d.BlockingPop(ctx, Left, "q0", "q")
		if err != nil {
			t.Fatal(err)
		}
		eq(t, k+" "+string(v), "q job")
	}
}

func TestMatch(t *testing.T) {
	for _, c := range []struct {
		pattern, s string
		want       bool
	}{
		{"*", "", true}, {"a*c", "abbbc", true}, {"a*c", "abbb", false}, {"a?c", "abc", true},
		{"[a-c]x", "bx", true}, {"[^a-c]x", "bx", false}, {`a\*`, "a*", true}, {`a\*`, "ab", false},
		{"*ab", "aab", true}, {"a[", "a", false},
	} {
		if got := Match(c.pattern, c.s); got != c.want {
			t.Errorf("Match(%q, %q) = %v", c.pattern, c.s, got)
		}
	}
}
