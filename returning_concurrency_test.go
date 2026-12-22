package cqlite

import (
	"context"
	"fmt"
	"sync"
	"testing"
)

func TestReturningConcurrentWrites(t *testing.T) {
	db, err := Open(":memory:", Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	if _, err := db.Exec(ctx, "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)"); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	errs := make(chan error, 64)
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < 25; i++ {
				want := fmt.Sprintf("g%d-%d", g, i)
				rows, err := db.Query(ctx, "INSERT INTO t(v) VALUES (?) RETURNING v", want)
				if err != nil {
					errs <- err
					return
				}
				row, ok := rows.Next()
				if !ok || len(row) != 1 || row[0] != want {
					errs <- fmt.Errorf("returning = %v ok=%v, want %q", row, ok, want)
					return
				}
			}
		}(g)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
}
