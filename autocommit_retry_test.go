package cqlite

import (
	"context"
	"fmt"
	"sync"
	"testing"
)

// Autocommit statements never surface ErrConflict: they are re-run on fresh
// state, including DDL and inserts into a table created while others write.
func TestAutocommitRetriesConflicts(t *testing.T) {
	d, ctx := memDB(t)
	if _, err := d.Exec(ctx, `CREATE TABLE hot (id INTEGER PRIMARY KEY, n INTEGER)`); err != nil {
		t.Fatal(err)
	}
	if _, err := d.Exec(ctx, `INSERT INTO hot VALUES (1,0),(2,0)`); err != nil {
		t.Fatal(err)
	}
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for g := 1; g <= 2; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				if _, err := d.Exec(context.Background(), `UPDATE hot SET n = n + 1 WHERE id = ?`, id); err != nil {
					t.Errorf("update: %v", err)
					return
				}
			}
		}(g)
	}
	for i := 0; i < 40; i++ {
		name := fmt.Sprintf("t%d", i)
		if _, err := d.Exec(ctx, `CREATE TABLE `+name+` (n INTEGER)`); err != nil {
			t.Fatalf("create %s: %v", name, err)
		}
		if _, err := d.Exec(ctx, `INSERT INTO `+name+` VALUES (1)`); err != nil {
			t.Fatalf("insert %s: %v", name, err)
		}
	}
	close(stop)
	wg.Wait()
	for i := 0; i < 40; i++ {
		v, _, err := d.queryOne(ctx, fmt.Sprintf(`SELECT count(*) FROM t%d`, i))
		if err != nil || v != int64(1) {
			t.Fatalf("t%d count %v err %v", i, v, err)
		}
	}
}
