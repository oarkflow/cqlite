package sambandha

import (
	"fmt"
	"sync"
	"testing"
)

// Independent databases share package-level helpers; they must be safe to
// use from separate goroutines (run with -race).
func TestIndependentDatabasesDoNotRace(t *testing.T) {
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			db, _ := Open(":memory:", Options{})
			if _, err := db.Exec(`thing Line { code: text NATURAL KEY, price: decimal, qty: int }`); err != nil {
				t.Error(err)
				return
			}
			for i := 0; i < 50; i++ {
				if _, err := db.Exec(`INSERT INTO Line { code: :code, price: :price, qty: :qty }`,
					map[string]any{"code": fmt.Sprintf("g%d-%d", g, i), "price": Decimal(fmt.Sprintf("%d.25", i)), "qty": i}); err != nil {
					t.Error(err)
					return
				}
			}
			for i := 0; i < 20; i++ {
				if _, err := db.Exec(`UPDATE Line SET price = price * 1.5 WHERE qty > 10`); err != nil {
					t.Error(err)
					return
				}
				if _, err := db.Query(`SELECT SUM(price), AVG(price), MIN(price), MAX(qty), COUNT(*) FROM Line`); err != nil {
					t.Error(err)
					return
				}
			}
		}(g)
	}
	wg.Wait()
}

// One database used by many goroutines (reads and writes interleaved).
func TestSharedDatabaseConcurrentUse(t *testing.T) {
	db, _ := Open(":memory:", Options{})
	if _, err := db.Exec(`thing Line { code: text NATURAL KEY, price: decimal, qty: int }`); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < 40; i++ {
				if g%2 == 0 {
					if _, err := db.Exec(`INSERT INTO Line { code: :code, price: :price, qty: :qty }`,
						map[string]any{"code": fmt.Sprintf("g%d-%d", g, i), "price": Decimal(fmt.Sprintf("%d.5", i)), "qty": i}); err != nil {
						t.Error(err)
						return
					}
				} else if _, err := db.Query(`SELECT SUM(price), AVG(price), COUNT(*) FROM Line`); err != nil {
					t.Error(err)
					return
				}
			}
		}(g)
	}
	wg.Wait()
}
