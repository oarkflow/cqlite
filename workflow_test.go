package cqlite

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

func TestWorkflowRetriesAndCompensation(t *testing.T) {
	d, ctx := memDB(t)
	var mu sync.Mutex
	var log []string
	rec := func(s string) { mu.Lock(); log = append(log, s); mu.Unlock() }
	fails := 0
	d.RegisterWorkflow("order",
		WorkflowStep{Name: "reserve", Run: func(_ context.Context, w *WorkflowContext) error {
			rec("reserve")
			w.State["reserved"] = true
			return nil
		},
			Compensate: func(context.Context, *WorkflowContext) error { rec("unreserve"); return nil }},
		WorkflowStep{Name: "pay", Retries: 2, Backoff: time.Millisecond, Run: func(_ context.Context, w *WorkflowContext) error {
			fails++
			rec("pay")
			if fails < 3 {
				return errors.New("card declined")
			}
			w.State["paid"] = w.IdempotencyKey("pay")
			return nil
		}, Compensate: func(context.Context, *WorkflowContext) error { rec("refund"); return nil }},
		WorkflowStep{Name: "ship", Run: func(_ context.Context, w *WorkflowContext) error { rec("ship"); return nil }},
	)
	d.RegisterWorkflow("doomed",
		WorkflowStep{Name: "a", Run: func(context.Context, *WorkflowContext) error { rec("a"); return nil }, Compensate: func(context.Context, *WorkflowContext) error { rec("undo-a"); return nil }},
		WorkflowStep{Name: "b", Run: func(context.Context, *WorkflowContext) error { rec("b"); return errors.New("nope") }},
	)
	cctx, cancel := context.WithCancel(ctx)
	defer cancel()
	go d.RunWorkflows(cctx, 5*time.Millisecond)

	id, err := d.StartWorkflow(ctx, "order", map[string]any{"sku": "x"})
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool { i, _ := d.WorkflowStatus(ctx, id); return i.Status == WorkflowCompleted })
	info, _ := d.WorkflowStatus(ctx, id)
	if info.State["reserved"] != true || info.State["paid"] == nil {
		t.Fatalf("state %+v", info.State)
	}
	id2, _ := d.StartWorkflow(ctx, "doomed", nil)
	waitFor(t, func() bool { i, _ := d.WorkflowStatus(ctx, id2); return i.Status == WorkflowCompensated })
	mu.Lock()
	defer mu.Unlock()
	want := []string{"reserve", "pay", "pay", "pay", "ship"}
	for i, w := range want {
		if i >= len(log) || log[i] != w {
			t.Fatalf("log %v", log)
		}
	}
	found := false
	for i := range log {
		if log[i] == "b" && i+1 < len(log) && log[i+1] == "undo-a" {
			found = true
		}
	}
	if !found {
		t.Fatalf("compensation did not follow the failure: %v", log)
	}
}

func TestWorkflowResumesAfterRestart(t *testing.T) {
	d, ctx := memDB(t)
	var ran1, ran2 int
	d.RegisterWorkflow("two",
		WorkflowStep{Name: "one", Run: func(_ context.Context, w *WorkflowContext) error { ran1++; w.State["one"] = 1; return nil }},
		WorkflowStep{Name: "two", Run: func(_ context.Context, w *WorkflowContext) error { ran2++; return nil }},
	)
	id, _ := d.StartWorkflow(ctx, "two", nil)
	// One scheduler pass runs step one only ("crash" before step two).
	d.stepWorkflows(ctx)
	if i, _ := d.WorkflowStatus(ctx, id); i.NextStep != 1 || i.Status != WorkflowRunning {
		t.Fatalf("after one pass: %+v", i)
	}
	// A fresh runner continues with step two without repeating step one.
	d.stepWorkflows(ctx)
	d.stepWorkflows(ctx)
	if i, _ := d.WorkflowStatus(ctx, id); i.Status != WorkflowCompleted || ran1 != 1 || ran2 != 1 || i.State["one"] != int64(1) {
		t.Fatalf("final: %+v ran %d %d", i, ran1, ran2)
	}
}
