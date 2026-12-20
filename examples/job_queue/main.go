// A durable job queue: image thumbnails, with crashes and bad files.
//
// Scenario: users upload images and a pool of workers makes thumbnails. The
// queue must survive a worker dying mid-job, retry flaky jobs, not retry a
// hopeless job forever, let an operator look at the failures and re-run them
// after a fix, and support "do this later". There is no separate queue server:
// the queue is a table in the same database, written in the same transaction as
// the upload if you want that (see the events example).
//
// How it works: a job is an event. A worker claims one with Poll; the job then
// stays invisible to other workers for the visibility timeout. Ack means done.
// Nack puts it back after a delay. If the worker simply dies, the timeout
// expires and another worker gets the job, so every job runs at least once.
//
// Shows:    Emit (with a delayed At), Poll / Ack / Nack, visibility timeout,
//
//	attempt counting, dead letters (DeadLetters, RetryDeadLetter).
//
// Run:      go run ./examples/job_queue
// Expect:   six uploads processed by three workers; one job taken by a worker
//
//	that "crashes" is completed by another after the timeout; one
//	corrupt file fails three times and lands in the dead-letter list,
//	then succeeds after the operator retries it; a delayed job is not
//	delivered until its time.
package main

import (
	"context"
	"fmt"
	"os"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	db "github.com/oarkflow/cqlite"
)

func must(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, "job_queue:", err)
		os.Exit(1)
	}
}

func expect(ok bool, what string) {
	if !ok {
		fmt.Fprintln(os.Stderr, "job_queue: unexpected result:", what)
		os.Exit(1)
	}
}

type job struct {
	Image string `json:"image"`
}

func main() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	d, err := db.Open(":memory:", db.Options{})
	must(err)
	defer d.Close()
	const topic, group = "thumbnails", "workers"
	opts := db.ConsumeOptions{Visibility: 200 * time.Millisecond, MaxAttempts: 3}

	// ---- Producer: six uploads ------------------------------------------------
	for _, img := range []string{"cat.png", "dog.png", "crash-me.png", "corrupt.png", "bird.png", "fish.png"} {
		_, err := d.Emit(ctx, topic, job{Image: img})
		must(err)
	}

	var (
		mu        sync.Mutex
		done      = map[string]string{} // image -> worker that finished it
		attempts  = map[string]int{}    // image -> times it was started
		crashedOn atomic.Bool           // the "crash" happens once
		crashedBy string
		fixed     atomic.Bool // the operator's fix for corrupt.png
		inFlight  atomic.Int64
	)

	worker := func(name string) {
		for ctx.Err() == nil {
			m, err := d.Poll(ctx, topic, group, opts)
			if err != nil || m == nil {
				time.Sleep(10 * time.Millisecond) // queue empty
				continue
			}
			var j job
			must(m.Decode(&j))
			inFlight.Add(1)
			mu.Lock()
			attempts[j.Image]++
			mu.Unlock()
			switch {
			case j.Image == "crash-me.png" && crashedOn.CompareAndSwap(false, true):
				// The process dies here: no Ack, no Nack, and this worker is gone
				// for good. The job simply stays claimed until the visibility
				// timeout runs out, then another worker is handed it.
				mu.Lock()
				crashedBy = name
				mu.Unlock()
				fmt.Printf("%s took %s and crashed\n", name, j.Image)
				inFlight.Add(-1)
				return
			case j.Image == "corrupt.png" && !fixed.Load():
				must(d.Nack(ctx, group, m.ID, "decode error: truncated PNG", 10*time.Millisecond))
			default:
				time.Sleep(5 * time.Millisecond) // "make the thumbnail"
				must(d.Ack(ctx, group, m.ID))
				mu.Lock()
				done[j.Image] = name
				mu.Unlock()
			}
			inFlight.Add(-1)
		}
	}
	for _, n := range []string{"worker-1", "worker-2", "worker-3"} {
		go worker(n)
	}

	waitFor := func(what string, cond func() bool) {
		for i := 0; i < 600; i++ {
			if cond() {
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
		must(fmt.Errorf("timed out waiting for %s", what))
	}
	count := func() int { mu.Lock(); defer mu.Unlock(); return len(done) }

	// ---- Everything except the corrupt file completes ---------------------------
	waitFor("five good jobs", func() bool { return count() == 5 })
	waitFor("the corrupt job to be parked", func() bool {
		dl, _ := d.DeadLetters(ctx, topic, group)
		return len(dl) == 1
	})
	mu.Lock()
	fmt.Printf("\ncompleted: %d of 6\n", len(done))
	imgs := make([]string, 0, len(done))
	for img := range done {
		imgs = append(imgs, img)
	}
	sort.Strings(imgs)
	for _, img := range imgs {
		fmt.Printf("  %-13s by %s (started %d time(s))\n", img, done[img], attempts[img])
	}
	expect(attempts["crash-me.png"] == 2, "the crashed job runs twice: once lost, once completed")
	expect(crashedBy != "" && done["crash-me.png"] != crashedBy, "the crashed job is finished by a different worker")
	expect(attempts["corrupt.png"] == 3, "a failing job is attempted MaxAttempts times, then stops")
	mu.Unlock()

	// ---- The operator looks at the dead letters, fixes the cause, retries --------
	dl, err := d.DeadLetters(ctx, topic, group)
	must(err)
	var j job
	must(dl[0].Message.Decode(&j))
	fmt.Printf("\ndead letter: %s after %d attempts: %s\n", j.Image, dl[0].Message.Attempts, dl[0].LastError)
	fixed.Store(true) // e.g. deploy a decoder that tolerates truncated files
	must(d.RetryDeadLetter(ctx, group, dl[0].Message.ID))
	waitFor("the retried job", func() bool { return count() == 6 })
	left, _ := d.DeadLetters(ctx, topic, group)
	fmt.Printf("after the operator's retry: corrupt.png done by %s, dead letters left: %d\n", done["corrupt.png"], len(left))
	expect(len(left) == 0, "no dead letters after the retry")

	// ---- A delayed job: "send the reminder in 400 ms" -----------------------------
	cancel() // stop the pool so this section can poll by hand
	time.Sleep(50 * time.Millisecond)
	pctx := context.Background()
	at := time.Now().Add(400 * time.Millisecond)
	_, err = d.Emit(pctx, topic, job{Image: "reminder.png"}, db.EmitOptions{At: at})
	must(err)
	m, err := d.Poll(pctx, topic, group, opts)
	must(err)
	fmt.Println("\ndelayed job delivered immediately?", m != nil)
	expect(m == nil, "a scheduled job must not be delivered before its time")
	time.Sleep(450 * time.Millisecond)
	m, err = d.Poll(pctx, topic, group, opts)
	must(err)
	fmt.Println("delayed job delivered once its time has come?", m != nil)
	expect(m != nil, "a scheduled job is delivered at its time")
	must(d.Ack(pctx, group, m.ID))
}
