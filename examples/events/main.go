// Events for an online shop: the order lifecycle announces itself.
//
// Scenario: checkout writes orders; accounting, fulfilment, e-mail and a
// fraud desk each need to react. Nobody calls Emit by hand. Event rules turn
// row changes into events inside the same transaction as the change, so an
// order and its "order.created" event commit or vanish together, and an event
// can never describe data that was rolled back.
//
// Run:      go run ./examples/events
package main

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	db "github.com/oarkflow/cqlite"
)

func must(err error) {
	if err != nil {
		panic(err)
	}
}

func wait(cond func() bool) {
	for i := 0; i < 500 && !cond(); i++ {
		time.Sleep(10 * time.Millisecond)
	}
}

// inbox collects what a consumer group received, so the output is printed in
// a stable order after the goroutines have finished.
type inbox struct {
	mu   sync.Mutex
	rows []string
}

func (b *inbox) add(s string) { b.mu.Lock(); b.rows = append(b.rows, s); b.mu.Unlock() }
func (b *inbox) len() int     { b.mu.Lock(); defer b.mu.Unlock(); return len(b.rows) }
func (b *inbox) print(title string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	sort.Strings(b.rows)
	fmt.Println(title)
	for _, r := range b.rows {
		fmt.Println("   ", r)
	}
}

func main() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	d, err := db.Open(":memory:", db.Options{})
	must(err)
	defer d.Close()

	_, err = d.Exec(ctx, `CREATE TABLE orders (
		id INTEGER PRIMARY KEY, customer_email TEXT, total_cents INTEGER, status TEXT, card_token TEXT)`)
	must(err)

	// ---- 1. Declare which row changes are business events -----------------
	// Every new order. card_token is excluded, so it never reaches the event
	// table, the consumers or the webhook.
	must(d.EmitOn(ctx, db.EventRule{Name: "order_created", Table: "orders", On: []string{db.ChangeInsert},
		Topic: "order.created", Exclude: []string{"card_token"}}))
	// Only the moment an order becomes paid (not every update to the row).
	must(d.EmitOn(ctx, db.EventRule{Name: "order_paid", Table: "orders", On: []string{db.ChangeUpdate},
		Columns: []string{"status"}, When: "NEW.status = 'paid'", Topic: "order.paid",
		Payload: map[string]string{"order_id": "NEW.id", "total_cents": "NEW.total_cents", "was": "OLD.status", "changed": "$dirty"}}))
	// A second, independent rule on the same table: big orders go to the fraud desk.
	must(d.EmitOn(ctx, db.EventRule{Name: "fraud_review", Table: "orders", On: []string{db.ChangeInsert},
		When: "NEW.total_cents >= 500000", Topic: "fraud.review",
		Payload: map[string]string{"order_id": "NEW.id", "email": "NEW.customer_email", "total_cents": "NEW.total_cents"}}))
	must(d.EmitOn(ctx, db.EventRule{Name: "order_cancelled", Table: "orders", On: []string{db.ChangeUpdate},
		Columns: []string{"status"}, When: "NEW.status = 'cancelled'", Topic: "order.cancelled"}))

	rules, _ := d.EventRules(ctx)
	fmt.Printf("%d event rules registered\n", len(rules))

	// ---- 2. Consumers: each group sees every event ------------------------
	var accounting, fulfilment, fraud inbox
	opts := db.ConsumeOptions{Poll: 5 * time.Millisecond}
	go d.Consume(ctx, "order.paid", "accounting", opts, func(_ context.Context, m db.Message) error {
		var p struct {
			OrderID    int      `json:"order_id"`
			TotalCents int      `json:"total_cents"`
			Was        string   `json:"was"`
			Changed    []string `json:"changed"`
		}
		must(m.Decode(&p))
		accounting.add(fmt.Sprintf("book order %d: %d.%02d (was %s, changed %v)", p.OrderID, p.TotalCents/100, p.TotalCents%100, p.Was, p.Changed))
		return nil
	})
	go d.Consume(ctx, "order.created", "fulfilment", opts, func(_ context.Context, m db.Message) error {
		var p struct {
			After struct {
				ID    int    `json:"id"`
				Email string `json:"customer_email"`
				Token string `json:"card_token"`
			} `json:"after"`
		}
		must(m.Decode(&p))
		fulfilment.add(fmt.Sprintf("pick order %d for %s (card token visible: %v)", p.After.ID, p.After.Email, p.After.Token != ""))
		return nil
	})
	go d.Consume(ctx, "fraud.review", "fraud-desk", opts, func(_ context.Context, m db.Message) error {
		fraud.add("review " + string(m.Payload))
		return nil
	})

	// ---- 3. The application just writes data ------------------------------
	checkout := func(id int, email string, cents int, abandon bool) {
		tx, err := d.Begin(ctx, db.TxOptions{})
		must(err)
		_, err = tx.Exec(ctx, `INSERT INTO orders VALUES (?, ?, ?, 'pending', 'tok_'||?)`, id, email, cents, id)
		must(err)
		if abandon { // payment form closed: nothing is created, nothing is announced
			must(tx.Rollback())
			return
		}
		must(tx.Commit())
	}
	checkout(1, "ada@example.com", 4999, false)
	checkout(2, "bob@example.com", 1250000, false) // large: also goes to the fraud desk
	checkout(3, "cy@example.com", 999, true)       // rolled back

	d.Exec(ctx, `UPDATE orders SET customer_email = 'ada@work.example' WHERE id = 1`) // not a status change: no event
	d.Exec(ctx, `UPDATE orders SET status = 'paid' WHERE id = 1`)
	d.Exec(ctx, `UPDATE orders SET status = 'cancelled' WHERE id = 2`)

	wait(func() bool { return accounting.len() == 1 && fulfilment.len() == 2 && fraud.len() == 1 })
	fulfilment.print("fulfilment (order.created):")
	accounting.print("accounting (order.paid):")
	fraud.print("fraud desk (fraud.review):")

	// ---- 4. Events that are not a row change still use Emit ---------------
	// A payment gateway callback has no row of its own. This consumer fails, is
	// retried with backoff, and lands in the dead-letter queue.
	_, err = d.Emit(ctx, "payment.captured", map[string]any{"order_id": 1, "gateway_ref": "ch_123"})
	must(err)
	go d.Consume(ctx, "payment.captured", "ledger", db.ConsumeOptions{Poll: 5 * time.Millisecond, MaxAttempts: 3, Backoff: time.Millisecond},
		func(context.Context, db.Message) error { return fmt.Errorf("ledger unavailable") })
	wait(func() bool { dl, _ := d.DeadLetters(ctx, "payment.captured", "ledger"); return len(dl) == 1 })
	dl, _ := d.DeadLetters(ctx, "payment.captured", "ledger")
	fmt.Printf("payment.captured dead-lettered after %d attempts: %v\n", dl[0].Message.Attempts, dl[0].LastError)

	// ---- 5. Push events to an ERP as a signed webhook ---------------------
	var calls atomic.Int32
	erp := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		n := calls.Add(1)
		fmt.Printf("ERP call %d: signature valid=%v\n", n, db.VerifyWebhookSignature("s3cret", body, r.Header.Get("X-Signature")))
		if n == 1 {
			http.Error(w, "try again", http.StatusServiceUnavailable) // transient outage: delivery is retried
		}
	}))
	defer erp.Close()
	go d.Consume(ctx, "order.cancelled", "erp", db.ConsumeOptions{Poll: 5 * time.Millisecond, Backoff: 5 * time.Millisecond},
		db.WebhookHandler(erp.URL, "s3cret", nil))
	wait(func() bool { return calls.Load() == 2 })
}
