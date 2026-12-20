package cqlite

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func memDB(t *testing.T) (*DB, context.Context) {
	t.Helper()
	d, err := Open(":memory:", Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { d.Close() })
	return d, context.Background()
}

func TestChangeLogAndDurableConsumer(t *testing.T) {
	d, ctx := memDB(t)
	d.Exec(ctx, `CREATE TABLE orders (id INTEGER PRIMARY KEY, total INTEGER, status TEXT)`)
	if err := d.EnableChangeLog(ctx, "orders"); err != nil {
		t.Fatal(err)
	}
	d.Exec(ctx, `INSERT INTO orders VALUES (1, 100, 'pending')`)
	d.Exec(ctx, `UPDATE orders SET status = 'done' WHERE id = 1`)
	d.Exec(ctx, `DELETE FROM orders WHERE id = 1`)
	// A rolled-back transaction leaves no log entries.
	tx, _ := d.Begin(ctx, TxOptions{})
	tx.Exec(ctx, `INSERT INTO orders VALUES (2, 5, 'x')`)
	tx.Rollback()

	es, err := d.ReadLog(ctx, 0, 0)
	if err != nil || len(es) != 3 {
		t.Fatalf("log: %v %+v", err, es)
	}
	if es[0].Op != "insert" || es[0].After["total"] != int64(100) || es[1].Op != "update" || es[1].Before["status"] != "pending" || es[1].After["status"] != "done" || es[2].Op != "delete" || es[2].Before["id"] != int64(1) {
		t.Fatalf("entries: %+v", es)
	}

	// A named consumer resumes where it stopped.
	var mu sync.Mutex
	var seen []int64
	run := func(n int) {
		cctx, cancel := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func() {
			done <- d.ConsumeLog(cctx, "audit", ConsumeOptions{Batch: 2}, func(_ context.Context, es []LogEntry) error {
				mu.Lock()
				defer mu.Unlock()
				for _, e := range es {
					seen = append(seen, e.Cursor)
				}
				return nil
			})
		}()
		deadline := time.After(5 * time.Second)
		for {
			mu.Lock()
			l := len(seen)
			mu.Unlock()
			if l >= n {
				break
			}
			select {
			case <-deadline:
				t.Fatalf("consumer saw %d of %d", l, n)
			case <-time.After(10 * time.Millisecond):
			}
		}
		cancel()
		<-done
	}
	run(3)
	d.Exec(ctx, `INSERT INTO orders VALUES (3, 7, 'new')`)
	run(4) // only the new entry is delivered after the "restart"
	if len(seen) != 4 || seen[3] != 4 {
		t.Fatalf("seen %v", seen)
	}
	if pos, _ := d.LogCursor(ctx, "audit"); pos != 4 {
		t.Fatalf("cursor %d", pos)
	}
	// A failing handler stops the consumer without skipping the batch.
	d.Exec(ctx, `INSERT INTO orders VALUES (4, 1, 'y')`)
	err = d.ConsumeLog(ctx, "bad", ConsumeOptions{MaxAttempts: 2, Backoff: time.Millisecond}, func(context.Context, []LogEntry) error { return io.ErrUnexpectedEOF })
	if err == nil {
		t.Fatal("expected ErrConsumerStopped")
	}
	if pos, _ := d.LogCursor(ctx, "bad"); pos != 0 {
		t.Fatalf("failed consumer advanced to %d", pos)
	}
	if err := d.TrimLog(ctx, 3); err != nil {
		t.Fatal(err)
	}
	if es, _ := d.ReadLog(ctx, 0, 0); len(es) != 2 {
		t.Fatalf("after trim: %d", len(es))
	}
}

func TestEventsOutboxGroupsAndDeadLetters(t *testing.T) {
	d, ctx := memDB(t)
	d.Exec(ctx, `CREATE TABLE orders (id INTEGER PRIMARY KEY)`)
	if err := d.EnableEvents(ctx); err != nil {
		t.Fatal(err)
	}
	tx, _ := d.Begin(ctx, TxOptions{})
	tx.Exec(ctx, `INSERT INTO orders VALUES (1)`)
	if _, err := tx.Emit(ctx, "order.created", map[string]any{"id": 1}); err != nil {
		t.Fatal(err)
	}
	tx.Rollback()
	if v, _, _ := d.queryOne(ctx, `SELECT count(*) FROM _cq_events`); v != int64(0) {
		t.Fatalf("rolled-back event leaked: %v", v)
	}
	tx, _ = d.Begin(ctx, TxOptions{})
	tx.Exec(ctx, `INSERT INTO orders VALUES (2)`)
	tx.Emit(ctx, "order.created", map[string]any{"id": 2})
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	for i := 3; i <= 20; i++ {
		d.Emit(ctx, "order.created", map[string]any{"id": i}, EmitOptions{Key: "k"})
	}

	cctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var mu sync.Mutex
	got := map[string]map[int64]int{"a": {}, "b": {}}
	handler := func(group string) func(context.Context, Message) error {
		return func(_ context.Context, m Message) error {
			var p struct{ ID int64 }
			m.Decode(&p)
			mu.Lock()
			got[group][p.ID]++
			mu.Unlock()
			return nil
		}
	}
	// Group "a" has two workers sharing the load; group "b" has one and sees all.
	for _, g := range []struct{ group string }{{"a"}, {"a"}, {"b"}} {
		go d.Consume(cctx, "order.created", g.group, ConsumeOptions{Poll: 5 * time.Millisecond}, handler(g.group))
	}
	waitFor(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(got["a"]) == 19 && len(got["b"]) == 19
	})
	mu.Lock()
	for id, n := range got["a"] {
		if n != 1 {
			t.Errorf("group a delivered %d %d times", id, n)
		}
	}
	mu.Unlock()

	// A handler that always fails parks the event as a dead letter.
	d.Emit(ctx, "poison", map[string]any{"x": 1})
	var tries atomic.Int32
	go d.Consume(cctx, "poison", "g", ConsumeOptions{Poll: 5 * time.Millisecond, MaxAttempts: 3, Backoff: time.Millisecond}, func(context.Context, Message) error {
		tries.Add(1)
		return io.ErrUnexpectedEOF
	})
	waitFor(t, func() bool { dl, _ := d.DeadLetters(ctx, "poison", "g"); return len(dl) == 1 })
	if tries.Load() != 3 {
		t.Fatalf("handler ran %d times, want 3", tries.Load())
	}
	dl, _ := d.DeadLetters(ctx, "poison", "g")
	if dl[0].LastError == "" {
		t.Error("dead letter lost its error")
	}

	// Scheduled events are not delivered early.
	var early atomic.Int32
	d.Emit(ctx, "later", map[string]any{}, EmitOptions{At: time.Now().Add(300 * time.Millisecond)})
	go d.Consume(cctx, "later", "g", ConsumeOptions{Poll: 5 * time.Millisecond}, func(context.Context, Message) error { early.Add(1); return nil })
	time.Sleep(100 * time.Millisecond)
	if early.Load() != 0 {
		t.Fatal("scheduled event delivered early")
	}
	waitFor(t, func() bool { return early.Load() == 1 })
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(8 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("condition not met in time")
}

func TestWebhookAndJobs(t *testing.T) {
	d, ctx := memDB(t)
	var calls atomic.Int32
	var sigOK atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		sigOK.Store(VerifyWebhookSignature("s3cret", body, r.Header.Get("X-Signature")))
		if calls.Add(1) == 1 {
			http.Error(w, "boom", 500) // first attempt fails, retry succeeds
			return
		}
		w.WriteHeader(204)
	}))
	defer srv.Close()
	d.Emit(ctx, "hook", map[string]any{"a": 1})
	cctx, cancel := context.WithCancel(ctx)
	defer cancel()
	go d.Consume(cctx, "hook", "erp", ConsumeOptions{Poll: 5 * time.Millisecond, Backoff: 5 * time.Millisecond}, WebhookHandler(srv.URL, "s3cret", nil))
	waitFor(t, func() bool { return calls.Load() == 2 })
	if !sigOK.Load() {
		t.Error("signature did not verify")
	}

	// Jobs: due jobs run, schedules persist.
	d.Exec(ctx, `CREATE TABLE ticks (n INTEGER)`)
	var clockNS atomic.Int64 // the webhook consumer is still running and reads the clock
	clockNS.Store(time.Now().UnixNano())
	SetClock(func() time.Time { return time.Unix(0, clockNS.Load()) })
	defer SetClock(nil)
	if err := d.ScheduleJob(ctx, "tick", time.Minute, `INSERT INTO ticks VALUES (1)`); err != nil {
		t.Fatal(err)
	}
	if n, _ := d.RunDueJobs(ctx); n != 0 {
		t.Fatal("job ran before its time")
	}
	clockNS.Add(int64(61 * time.Second))
	if n, _ := d.RunDueJobs(ctx); n != 1 {
		t.Fatalf("due jobs run: %d", n)
	}
	clockNS.Add(int64(61 * time.Second))
	d.RunDueJobs(ctx)
	if v, _, err := d.queryOne(ctx, `SELECT count(*) FROM ticks`); v != int64(2) {
		t.Fatalf("ticks %v (err %v)", v, err)
	}
	js, _ := d.Jobs(ctx)
	if len(js) != 1 || js[0].Runs != 2 {
		t.Fatalf("jobs %+v", js)
	}
}

// Workers on separate DB handles (as separate processes would be) share one
// queue without ever receiving the same message twice.
func TestConsumerGroupAcrossHandles(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	h1, err := Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer h1.Close()
	h2, err := Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer h2.Close()
	const n = 60
	if err := h1.EnableEvents(ctx); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < n; i++ {
		h1.Emit(ctx, "jobs", map[string]any{"i": i})
	}
	var mu sync.Mutex
	got := map[int64]int{}
	cctx, cancel := context.WithCancel(ctx)
	defer cancel()
	handler := func(_ context.Context, m Message) error {
		mu.Lock()
		got[m.ID]++
		mu.Unlock()
		return nil
	}
	for _, h := range []*DB{h1, h1, h2, h2} {
		go func(h *DB) {
			if err := h.Consume(cctx, "jobs", "workers", ConsumeOptions{Poll: 2 * time.Millisecond}, handler); err != nil {
				t.Errorf("consume: %v", err)
			}
		}(h)
	}
	start := time.Now()
	deadline := time.Now().Add(60 * time.Second)
	for time.Now().Before(deadline) {
		mu.Lock()
		done := len(got) == n
		mu.Unlock()
		if done {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	mu.Lock()
	t.Logf("delivered %d/%d in %s", len(got), n, time.Since(start))
	mu.Unlock()
	time.Sleep(100 * time.Millisecond)
	mu.Lock()
	defer mu.Unlock()
	for id, c := range got {
		if c != 1 {
			t.Errorf("message %d delivered %d times", id, c)
		}
	}
}

// A dead letter can be retried even after the group has moved on: the group's
// low-water mark advances past finished and dead events, and a retry used to
// leave the event behind it, where no consumer ever looks.
func TestRetryDeadLetterAfterTheGroupMovedOn(t *testing.T) {
	ctx := context.Background()
	d, err := Open(":memory:", Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	opts := ConsumeOptions{MaxAttempts: 2, Visibility: time.Hour}
	for _, v := range []string{"bad", "good1", "good2"} {
		if _, err := d.Emit(ctx, "jobs", map[string]string{"v": v}); err != nil {
			t.Fatal(err)
		}
	}
	// Fail the first event until it is dead, finish the others, and keep polling
	// so the mark moves beyond all three.
	for i := 0; i < 20; i++ {
		m, err := d.Poll(ctx, "jobs", "g", opts)
		if err != nil {
			t.Fatal(err)
		}
		if m == nil {
			break
		}
		var p map[string]string
		m.Decode(&p)
		if p["v"] == "bad" {
			d.Nack(ctx, "g", m.ID, "boom", 0)
		} else {
			d.Ack(ctx, "g", m.ID)
		}
	}
	dl, _ := d.DeadLetters(ctx, "jobs", "g")
	if len(dl) != 1 {
		t.Fatalf("dead letters = %d, want 1", len(dl))
	}
	if err := d.RetryDeadLetter(ctx, "g", dl[0].Message.ID); err != nil {
		t.Fatal(err)
	}
	m, err := d.Poll(ctx, "jobs", "g", opts)
	if err != nil || m == nil {
		t.Fatalf("the retried event was not delivered: %v %v", m, err)
	}
	if m.ID != dl[0].Message.ID || m.Attempts != 1 {
		t.Fatalf("got event %d attempt %d, want event %d attempt 1", m.ID, m.Attempts, dl[0].Message.ID)
	}
	d.Ack(ctx, "g", m.ID)
	if m, _ := d.Poll(ctx, "jobs", "g", opts); m != nil {
		t.Fatalf("an acked event came back: %+v", m)
	}
}
