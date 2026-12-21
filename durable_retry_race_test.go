package cqlite

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// A dead letter that is retried must come back to the consumers, however the workers' polling
// interleaves with the retry.

func deadLetter(t *testing.T, d *DB, topic, group string) int64 {
	t.Helper()
	ctx := context.Background()
	opts := ConsumeOptions{Visibility: time.Minute, MaxAttempts: 1}
	if _, err := d.Emit(ctx, topic, map[string]any{"n": 1}); err != nil {
		t.Fatal(err)
	}
	m, err := d.Poll(ctx, topic, group, opts)
	if err != nil || m == nil {
		t.Fatalf("first poll: %v %v", m, err)
	}
	if err := d.Nack(ctx, group, m.ID, "boom", 0); err != nil {
		t.Fatal(err)
	}
	// the next poll sees the message has used its attempts and parks it
	if again, err := d.Poll(ctx, topic, group, opts); err != nil || again != nil {
		t.Fatalf("second poll: %v %v", again, err)
	}
	dl, err := d.DeadLetters(ctx, topic, group)
	if err != nil || len(dl) != 1 {
		t.Fatalf("dead letters: %v %v", dl, err)
	}
	return m.ID
}

// The interleaving that used to lose the event: a worker read the delivery rows while the
// message was dead, the operator retried it, and only then did the worker write the new
// low-water mark it had worked out.
func TestRetriedDeadLetterSurvivesAStaleWorkersAdvance(t *testing.T) {
	d, err := Open(t.TempDir(), Options{SyncPolicy: SyncOff})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	ctx := context.Background()
	id := deadLetter(t, d, "jobs", "workers")

	if err := d.RetryDeadLetter(ctx, "workers", id); err != nil {
		t.Fatal(err)
	}
	d.setGroupLow(ctx, "workers", "jobs", id) // the stale worker's write, after the retry
	if low, _ := d.groupLow(ctx, "workers", "jobs"); low >= id {
		t.Fatalf("the mark moved to %d, over the retried event %d", low, id)
	}
	m, err := d.Poll(ctx, "jobs", "workers", ConsumeOptions{Visibility: time.Minute, MaxAttempts: 1})
	if err != nil || m == nil || m.ID != id {
		t.Fatalf("the retried event was not delivered: %v %v", m, err)
	}
	// finished events do still move the mark forward
	if err := d.Ack(ctx, "workers", m.ID); err != nil {
		t.Fatal(err)
	}
	d.setGroupLow(ctx, "workers", "jobs", id)
	if low, _ := d.groupLow(ctx, "workers", "jobs"); low != id {
		t.Fatalf("a finished prefix should advance the mark to %d, got %d", id, low)
	}
}

// Many workers polling flat out while an operator retries dead letters as they appear.
func TestRetryDeadLettersWhileWorkersPoll(t *testing.T) {
	d, err := Open(t.TempDir(), Options{SyncPolicy: SyncOff})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	const topic, group, jobs = "jobs", "workers", 40
	opts := ConsumeOptions{Visibility: 150 * time.Millisecond, MaxAttempts: 2}
	for i := 0; i < jobs; i++ {
		if _, err := d.Emit(ctx, topic, map[string]any{"n": i}); err != nil {
			t.Fatal(err)
		}
	}
	var fixed atomic.Bool
	var done sync.Map
	var finished atomic.Int64
	var wg sync.WaitGroup
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for ctx.Err() == nil {
				m, err := d.Poll(ctx, topic, group, opts)
				if err != nil || m == nil {
					time.Sleep(time.Millisecond)
					continue
				}
				var p struct{ N int }
				m.Decode(&p)
				if p.N%2 == 0 && !fixed.Load() { // half the jobs fail until the "fix" is deployed
					d.Nack(ctx, group, m.ID, "bad", 0)
					continue
				}
				if err := d.Ack(ctx, group, m.ID); err == nil {
					if _, dup := done.LoadOrStore(m.ID, true); !dup {
						finished.Add(1)
					}
				}
			}
		}()
	}
	// wait for the failing half to be parked, deploy the fix, then retry as they appear
	deadline := time.Now().Add(20 * time.Second)
	for {
		dl, _ := d.DeadLetters(ctx, topic, group)
		if len(dl) == jobs/2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("only %d dead letters parked", len(dl))
		}
		time.Sleep(5 * time.Millisecond)
	}
	fixed.Store(true)
	dl, _ := d.DeadLetters(ctx, topic, group)
	for _, l := range dl {
		if err := d.RetryDeadLetter(ctx, group, l.Message.ID); err != nil {
			t.Fatal(err)
		}
	}
	for finished.Load() < jobs && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	cancel()
	wg.Wait()
	if got := finished.Load(); got != jobs {
		left, _ := d.DeadLetters(context.Background(), topic, group)
		t.Fatalf("%d of %d jobs finished (%d dead letters left): a retried job was lost", got, jobs, len(left))
	}
	_ = fmt.Sprint
}
