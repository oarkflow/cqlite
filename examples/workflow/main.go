// Durable workflows: fulfilling an order as a saga.
//
// Scenario: placing an order means reserving stock, charging the card and
// shipping, across systems that can each fail. A workflow records its progress
// in the database, retries a flaky step with backoff, uses an idempotency key
// so a retried charge cannot double-bill, and when a step fails for good it
// runs the compensations of the earlier steps in reverse (release the stock).
// Because progress is stored, a workflow resumes after a crash.
//
// Shows:    RegisterWorkflow, steps with Retries and Backoff, Compensate,
//
//	IdempotencyKey, StartWorkflow, WorkflowStatus.
//
// Run:      go run ./examples/workflow
// Expect:   workflow 1 retries the charge twice and completes; workflow 2 is
//
//	declined, compensates (releases the stock) and ends failed.
package main

import (
	"context"
	"errors"
	"fmt"
	"time"

	db "github.com/oarkflow/cqlite"
)

func must(err error) {
	if err != nil {
		panic(err)
	}
}

func main() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	d, err := db.Open(":memory:", db.Options{})
	must(err)
	defer d.Close()

	paymentAttempts := 0
	say := func(s string) func(context.Context, *db.WorkflowContext) error {
		return func(_ context.Context, w *db.WorkflowContext) error {
			fmt.Printf("  [wf %d] %s\n", w.ID, s)
			return nil
		}
	}
	d.RegisterWorkflow("fulfil_order",
		db.WorkflowStep{Name: "reserve_stock", Run: say("reserve stock"), Compensate: say("release stock")},
		db.WorkflowStep{Name: "charge", Retries: 2, Backoff: time.Millisecond,
			Run: func(_ context.Context, w *db.WorkflowContext) error {
				paymentAttempts++
				if paymentAttempts < 3 {
					fmt.Printf("  [wf %d] charge failed (attempt %d)\n", w.ID, paymentAttempts)
					return errors.New("gateway timeout")
				}
				w.State["receipt"] = w.IdempotencyKey("charge") // safe to pass to the payment API
				fmt.Printf("  [wf %d] charged, idempotency key %s\n", w.ID, w.State["receipt"])
				return nil
			}, Compensate: say("refund")},
		db.WorkflowStep{Name: "ship", Run: say("ship")},
	)
	d.RegisterWorkflow("doomed",
		db.WorkflowStep{Name: "reserve", Run: say("reserve stock"), Compensate: say("release stock")},
		db.WorkflowStep{Name: "charge", Run: func(context.Context, *db.WorkflowContext) error { return errors.New("card declined") }},
	)
	go d.RunWorkflows(ctx, 5*time.Millisecond)

	fmt.Println("workflow with retries:")
	id1, _ := d.StartWorkflow(ctx, "fulfil_order", map[string]any{"sku": "A-1"})
	fmt.Println("workflow that fails and compensates:")
	id2, _ := d.StartWorkflow(ctx, "doomed", nil)
	for _, id := range []int64{id1, id2} {
		for {
			info, _ := d.WorkflowStatus(ctx, id)
			if info.Status != db.WorkflowRunning {
				fmt.Printf("workflow %d: %s %s\n", id, info.Status, info.Error)
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
}
