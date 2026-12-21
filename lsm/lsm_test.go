package lsm

import (
	"bytes"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"testing"
)

func small() Options {
	return Options{MemtableBytes: 16 << 10, L0Trigger: 3, LevelBase: 64 << 10, TableBytes: 24 << 10}
}

func open(t testing.TB, dir string, o Options) *DB {
	t.Helper()
	d, err := Open(dir, o)
	if err != nil {
		t.Fatal(err)
	}
	return d
}

func TestBasicOps(t *testing.T) {
	d := open(t, t.TempDir(), small())
	defer d.Close()
	if _, ok, _ := d.Get([]byte("a")); ok {
		t.Fatal("empty db has a key")
	}
	d.Put([]byte("a"), []byte("1"))
	d.Put([]byte("b"), []byte("2"))
	d.Put([]byte("a"), []byte("3"))
	if v, ok, _ := d.Get([]byte("a")); !ok || string(v) != "3" {
		t.Fatalf("a = %q", v)
	}
	d.Delete([]byte("a"))
	if _, ok, _ := d.Get([]byte("a")); ok {
		t.Fatal("deleted key visible")
	}
	var b Batch
	b.Put([]byte("x"), []byte("1"))
	b.Put([]byte("y"), []byte("2"))
	b.Delete([]byte("b"))
	d.Write(&b)
	it := d.NewIterator(nil, nil)
	var got []string
	for it.Next() {
		got = append(got, string(it.Key())+"="+string(it.Value()))
	}
	it.Close()
	if fmt.Sprint(got) != "[x=1 y=2]" {
		t.Fatalf("iteration: %v", got)
	}
	it = d.NewIterator([]byte("y"), []byte("z"))
	got = nil
	for it.Next() {
		got = append(got, string(it.Key()))
	}
	it.Close()
	if fmt.Sprint(got) != "[y]" {
		t.Fatalf("range: %v", got)
	}
}

func TestSnapshotIsolation(t *testing.T) {
	d := open(t, t.TempDir(), small())
	defer d.Close()
	for i := 0; i < 200; i++ {
		d.Put([]byte(fmt.Sprintf("k%03d", i)), []byte("v1"))
	}
	snap := d.Snapshot()
	defer snap.Release()
	for i := 0; i < 200; i += 2 {
		d.Put([]byte(fmt.Sprintf("k%03d", i)), []byte("v2"))
	}
	for i := 1; i < 200; i += 2 {
		d.Delete([]byte(fmt.Sprintf("k%03d", i)))
	}
	d.Flush()
	d.Compact() // must keep what the snapshot can see
	for i := 0; i < 200; i++ {
		v, ok, err := snap.Get([]byte(fmt.Sprintf("k%03d", i)))
		if err != nil || !ok || string(v) != "v1" {
			t.Fatalf("snapshot k%03d = %q %v %v", i, v, ok, err)
		}
	}
	n := 0
	it := snap.NewIterator(nil, nil)
	for it.Next() {
		n++
	}
	if n != 200 {
		t.Fatalf("snapshot iterates %d keys", n)
	}
	it = d.NewIterator(nil, nil)
	m := 0
	for it.Next() {
		if string(it.Value()) != "v2" {
			t.Fatalf("current value %q", it.Value())
		}
		m++
	}
	it.Close()
	if m != 100 {
		t.Fatalf("live keys %d", m)
	}
}

// Random operations against a map, with a tiny memtable so flushes and
// compactions happen constantly; the tree must agree at every checkpoint.
func TestRandomAgainstMap(t *testing.T) {
	for seed := int64(1); seed <= 4; seed++ {
		rnd := rand.New(rand.NewSource(seed))
		d := open(t, t.TempDir(), small())
		model := map[string]string{}
		keyOf := func() string { return fmt.Sprintf("key-%04d", rnd.Intn(1500)) }
		check := func(when string) {
			var keys []string
			for k := range model {
				keys = append(keys, k)
			}
			sort.Strings(keys)
			it := d.NewIterator(nil, nil)
			i := 0
			for it.Next() {
				if i >= len(keys) || string(it.Key()) != keys[i] || string(it.Value()) != model[keys[i]] {
					t.Fatalf("seed %d %s: iterator at %d: %q=%q", seed, when, i, it.Key(), it.Value())
				}
				i++
			}
			it.Close()
			if i != len(keys) {
				t.Fatalf("seed %d %s: iterator saw %d keys, model has %d", seed, when, i, len(keys))
			}
			for _, k := range keys[:min(len(keys), 100)] {
				if v, ok, _ := d.Get([]byte(k)); !ok || string(v) != model[k] {
					t.Fatalf("seed %d %s: get %s = %q %v", seed, when, k, v, ok)
				}
			}
		}
		for step := 0; step < 12000; step++ {
			k := keyOf()
			switch rnd.Intn(10) {
			case 0, 1:
				d.Delete([]byte(k))
				delete(model, k)
			case 2:
				var b Batch
				for j := 0; j < 5; j++ {
					kk := keyOf()
					v := fmt.Sprint("b", step, j)
					b.Put([]byte(kk), []byte(v))
					model[kk] = v
				}
				d.Write(&b)
			default:
				v := fmt.Sprintf("val-%d-%s", step, bytes.Repeat([]byte("x"), rnd.Intn(80)))
				d.Put([]byte(k), []byte(v))
				model[k] = v
			}
			if step%3000 == 2999 {
				check(fmt.Sprint("step ", step))
			}
		}
		st := d.Stats()
		if st.Flushes < 5 || st.Compactions < 1 {
			t.Fatalf("seed %d: the tree never flushed/compacted: %+v", seed, st)
		}
		d.Compact()
		check("after compact")
		if err := d.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestPersistenceAndRecovery(t *testing.T) {
	dir := t.TempDir()
	d := open(t, dir, small())
	for i := 0; i < 3000; i++ {
		d.Put([]byte(fmt.Sprintf("k%05d", i)), []byte(fmt.Sprint("v", i)))
	}
	d.Delete([]byte("k00007"))
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	d = open(t, dir, small())
	for _, i := range []int{0, 1, 2999, 1500} {
		if v, ok, _ := d.Get([]byte(fmt.Sprintf("k%05d", i))); !ok || string(v) != fmt.Sprint("v", i) {
			t.Fatalf("k%05d = %q %v after reopen", i, v, ok)
		}
	}
	if _, ok, _ := d.Get([]byte("k00007")); ok {
		t.Fatal("delete lost across reopen")
	}
	// Writes since the last flush are only in the WAL: simulate a crash by
	// copying the directory without closing.
	for i := 0; i < 50; i++ {
		d.Put([]byte(fmt.Sprintf("late%02d", i)), []byte("L"))
	}
	crash := t.TempDir()
	files, _ := filepath.Glob(filepath.Join(dir, "*"))
	for _, f := range files {
		data, _ := os.ReadFile(f)
		os.WriteFile(filepath.Join(crash, filepath.Base(f)), data, 0o644)
	}
	d.Close()
	c := open(t, crash, small())
	defer c.Close()
	for i := 0; i < 50; i++ {
		if v, ok, _ := c.Get([]byte(fmt.Sprintf("late%02d", i))); !ok || string(v) != "L" {
			t.Fatalf("late%02d lost in the crash copy", i)
		}
	}
	// A torn final WAL record is dropped, earlier ones survive.
	torn := t.TempDir()
	d2 := open(t, torn, small())
	d2.Put([]byte("good"), []byte("1"))
	d2.Put([]byte("bad"), []byte("2"))
	logs, _ := filepath.Glob(filepath.Join(torn, "*.log"))
	sort.Strings(logs)
	last := logs[len(logs)-1]
	data, _ := os.ReadFile(last)
	snapshot := t.TempDir()
	os.WriteFile(filepath.Join(snapshot, filepath.Base(last)), data[:len(data)-3], 0o644)
	if mf, err := os.ReadFile(filepath.Join(torn, "MANIFEST")); err == nil {
		os.WriteFile(filepath.Join(snapshot, "MANIFEST"), mf, 0o644)
	}
	d2.Close()
	r := open(t, snapshot, small())
	defer r.Close()
	if _, ok, _ := r.Get([]byte("good")); !ok {
		t.Fatal("record before the torn one lost")
	}
	if _, ok, _ := r.Get([]byte("bad")); ok {
		t.Fatal("torn record applied")
	}
}

func TestBloomFiltersSkipTables(t *testing.T) {
	d := open(t, t.TempDir(), small())
	defer d.Close()
	for i := 0; i < 4000; i++ {
		d.Put([]byte(fmt.Sprintf("present-%05d", i)), []byte("v"))
	}
	d.Flush()
	before := d.Stats().BloomSkips
	for i := 0; i < 2000; i++ {
		if _, ok, _ := d.Get([]byte(fmt.Sprintf("present-%05d-x", i))); ok {
			t.Fatal("found an absent key")
		}
	}
	if skipped := d.Stats().BloomSkips - before; skipped < 1500 {
		t.Fatalf("bloom filters skipped only %d of 2000 absent lookups", skipped)
	}
}

func TestConcurrentReadersAndWriters(t *testing.T) {
	d := open(t, t.TempDir(), small())
	defer d.Close()
	var wg sync.WaitGroup
	for w := 0; w < 3; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < 2500; i++ {
				d.Put([]byte(fmt.Sprintf("w%d-%05d", w, i)), []byte(fmt.Sprint(i)))
			}
		}(w)
	}
	stop := make(chan struct{})
	var rg sync.WaitGroup
	for r := 0; r < 3; r++ {
		rg.Add(1)
		go func() {
			defer rg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				it := d.NewIterator(nil, nil)
				var prev []byte
				for it.Next() {
					if prev != nil && bytes.Compare(prev, it.Key()) >= 0 {
						t.Errorf("iterator out of order: %q then %q", prev, it.Key())
						break
					}
					prev = append(prev[:0], it.Key()...)
				}
				it.Close()
				d.Get([]byte("w1-00100"))
			}
		}()
	}
	wg.Wait()
	close(stop)
	rg.Wait()
	for w := 0; w < 3; w++ {
		if v, ok, _ := d.Get([]byte(fmt.Sprintf("w%d-02499", w))); !ok || string(v) != "2499" {
			t.Fatalf("w%d last key = %q %v", w, v, ok)
		}
	}
}
