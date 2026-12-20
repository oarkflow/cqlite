package cqlite

// Benchmarks of the modern layer: change log, events, workflows, row-level
// security, temporal tables, branches, views, sync, live queries, advisor,
// cache, search functions and utilities. Each group has a baseline (the same
// work without the feature) so the cost of the feature is visible.

import (
	"bytes"
	"context"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func mustB(b *testing.B, err error) {
	b.Helper()
	if err != nil {
		b.Fatal(err)
	}
}

// ---------------------------------------------------------------- change log

func BenchmarkLogInsertWithoutLog(b *testing.B) {
	d, ctx := benchDB(b)
	d.Exec(ctx, `CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER, name TEXT)`)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		d.Exec(ctx, `INSERT INTO t VALUES (?, ?, 'x')`, int64(i+1), int64(i))
	}
}

func BenchmarkLogInsertWithLog(b *testing.B) {
	d, ctx := benchDB(b)
	d.Exec(ctx, `CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER, name TEXT)`)
	mustB(b, d.EnableChangeLog(ctx, "t"))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		d.Exec(ctx, `INSERT INTO t VALUES (?, ?, 'x')`, int64(i+1), int64(i))
	}
}

func BenchmarkLogUpdateWithLog(b *testing.B) {
	d, ctx := benchDB(b)
	seedT(b, d, ctx, 5000)
	mustB(b, d.EnableChangeLog(ctx, "t"))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		d.Exec(ctx, `UPDATE t SET v = ? WHERE id = ?`, int64(i), int64(i%5000+1))
	}
}

func BenchmarkLogReadLog1000(b *testing.B) {
	d, ctx := benchDB(b)
	d.Exec(ctx, `CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)`)
	mustB(b, d.EnableChangeLog(ctx, "t"))
	tx, _ := d.Begin(ctx, TxOptions{})
	for i := 1; i <= 1000; i++ {
		tx.Exec(ctx, `INSERT INTO t VALUES (?, ?)`, int64(i), int64(i))
	}
	tx.Commit()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		es, err := d.ReadLog(ctx, 0, 1000)
		if err != nil || len(es) != 1000 {
			b.Fatal(err, len(es))
		}
	}
	b.ReportMetric(float64(b.N)*1000/b.Elapsed().Seconds(), "entries/s")
}

func BenchmarkLogConsumeThroughput(b *testing.B) {
	d, ctx := benchDB(b)
	d.Exec(ctx, `CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)`)
	mustB(b, d.EnableChangeLog(ctx, "t"))
	tx, _ := d.Begin(ctx, TxOptions{})
	for i := 1; i <= 2000; i++ {
		tx.Exec(ctx, `INSERT INTO t VALUES (?, ?)`, int64(i), int64(i))
	}
	tx.Commit()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		name := fmt.Sprint("c", i)
		cctx, cancel := context.WithCancel(ctx)
		var n atomic.Int64
		done := make(chan struct{})
		go func() {
			d.ConsumeLog(cctx, name, ConsumeOptions{Batch: 500, Poll: time.Millisecond}, func(_ context.Context, es []LogEntry) error {
				if n.Add(int64(len(es))) >= 2000 {
					cancel()
				}
				return nil
			})
			close(done)
		}()
		<-done
	}
	b.ReportMetric(float64(b.N)*2000/b.Elapsed().Seconds(), "entries/s")
}

// -------------------------------------------------------------------- events

func BenchmarkEventsEmit(b *testing.B) {
	d, ctx := benchDB(b)
	mustB(b, d.EnableEvents(ctx))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := d.Emit(ctx, "t", map[string]any{"i": i}); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkEventsOutboxInTx(b *testing.B) {
	d, ctx := benchDB(b)
	d.Exec(ctx, `CREATE TABLE o (id INTEGER PRIMARY KEY)`)
	mustB(b, d.EnableEvents(ctx))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		tx, _ := d.Begin(ctx, TxOptions{})
		tx.Exec(ctx, `INSERT INTO o VALUES (?)`, int64(i+1))
		tx.Emit(ctx, "o.created", map[string]any{"id": i})
		if err := tx.Commit(); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkEventsPollAck(b *testing.B) {
	d, ctx := benchDB(b)
	mustB(b, d.EnableEvents(ctx))
	for i := 0; i < b.N; i++ {
		d.Emit(ctx, "t", map[string]any{"i": i})
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		m, err := d.Poll(ctx, "t", "g", ConsumeOptions{})
		if err != nil || m == nil {
			b.Fatal(err, i)
		}
		if err := d.Ack(ctx, "g", m.ID); err != nil {
			b.Fatal(err)
		}
	}
}

func benchConsume(b *testing.B, workers int) {
	const n = 300
	for iter := 0; iter < b.N; iter++ {
		b.StopTimer()
		d, ctx := benchDB(b)
		mustB(b, d.EnableEvents(ctx))
		for i := 0; i < n; i++ {
			d.Emit(ctx, "t", map[string]any{"i": i})
		}
		cctx, cancel := context.WithCancel(ctx)
		var got atomic.Int64
		var wg sync.WaitGroup
		b.StartTimer()
		for w := 0; w < workers; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				d.Consume(cctx, "t", "g", ConsumeOptions{Poll: time.Millisecond}, func(context.Context, Message) error {
					if got.Add(1) >= n {
						cancel()
					}
					return nil
				})
			}()
		}
		wg.Wait()
		b.StopTimer()
		cancel()
	}
	b.ReportMetric(float64(b.N)*n/b.Elapsed().Seconds(), "events/s")
}

func BenchmarkEventsConsume1Worker(b *testing.B)  { benchConsume(b, 1) }
func BenchmarkEventsConsume4Workers(b *testing.B) { benchConsume(b, 4) }

func BenchmarkWorkflowThreeSteps(b *testing.B) {
	d, ctx := benchDB(b)
	step := func(name string) WorkflowStep {
		return WorkflowStep{Name: name, Run: func(_ context.Context, w *WorkflowContext) error { w.State[name] = true; return nil }}
	}
	d.RegisterWorkflow("w", step("a"), step("b"), step("c"))
	for i := 0; i < b.N; i++ {
		d.StartWorkflow(ctx, "w", map[string]any{"i": i})
	}
	b.ResetTimer()
	for {
		n, err := d.stepWorkflows(ctx)
		if err != nil {
			b.Fatal(err)
		}
		if n == 0 {
			break
		}
	}
	b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "workflows/s")
}

func BenchmarkJobsRunDue(b *testing.B) {
	d, ctx := benchDB(b)
	d.Exec(ctx, `CREATE TABLE tick (n INTEGER)`)
	now := time.Now()
	SetClock(func() time.Time { return now })
	defer SetClock(nil)
	d.ScheduleJob(ctx, "j", time.Second, `INSERT INTO tick VALUES (1)`)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		now = now.Add(2 * time.Second)
		if n, err := d.RunDueJobs(ctx); err != nil || n != 1 {
			b.Fatal(err, n)
		}
	}
}

// ------------------------------------------------------------------ security

func secBench(b *testing.B, rows int) (*DB, context.Context, *Session) {
	d, ctx := benchDB(b)
	seedT(b, d, ctx, rows)
	mustB(b, d.CreatePolicy(ctx, Policy{Name: "grp", Table: "t", Using: "grp = session.g"}))
	mustB(b, d.CreateMask(ctx, Mask{Table: "t", Column: "name", Func: "upper"}))
	return d, ctx, d.Session(SessionConfig{Values: map[string]any{"g": 7}})
}

func BenchmarkSecRawPointQuery(b *testing.B) {
	d, ctx := benchDB(b)
	seedT(b, d, ctx, 10000)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rows, _ := d.Query(ctx, `SELECT name FROM t WHERE id = ?`, int64(i%10000+1))
		drain(rows)
	}
}

func BenchmarkSecSessionPointQuery(b *testing.B) {
	_, ctx, s := secBench(b, 10000)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rows, err := s.Query(ctx, `SELECT name FROM t WHERE id = ?`, int64(i%10000+1))
		if err != nil {
			b.Fatal(err)
		}
		drain(rows)
	}
}

func BenchmarkSecRawScan10k(b *testing.B) {
	d, ctx := benchDB(b)
	seedT(b, d, ctx, 10000)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rows, _ := d.Query(ctx, `SELECT count(*), sum(v) FROM t WHERE grp = 7`)
		drain(rows)
	}
}

func BenchmarkSecSessionScan10k(b *testing.B) {
	_, ctx, s := secBench(b, 10000)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rows, err := s.Query(ctx, `SELECT count(*), sum(v) FROM t`)
		if err != nil {
			b.Fatal(err)
		}
		drain(rows)
	}
}

func BenchmarkSecRawUpdate(b *testing.B) {
	d, ctx := benchDB(b)
	seedT(b, d, ctx, 2000)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		d.Exec(ctx, `UPDATE t SET v = ? WHERE id = ? AND grp = 7`, int64(i), int64(i%2000+1))
	}
}

func BenchmarkSecSessionUpdateVerified(b *testing.B) {
	_, ctx, s := secBench(b, 2000)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := s.Exec(ctx, `UPDATE t SET v = ? WHERE id = ?`, int64(i), int64(i%2000+1)); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkSecEnforceGuardOverhead(b *testing.B) {
	d, ctx := benchDB(b)
	seedT(b, d, ctx, 1000)
	d.Exec(ctx, `CREATE TABLE open_t (id INTEGER PRIMARY KEY)`)
	mustB(b, d.CreatePolicy(ctx, Policy{Name: "p", Table: "t", Using: "1"}))
	d.SetEnforcePolicies(true)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rows, err := d.Query(ctx, `SELECT count(*) FROM open_t WHERE id = ?`, int64(i))
		if err != nil {
			b.Fatal(err)
		}
		drain(rows)
	}
}

func BenchmarkSecEnforceOffBaseline(b *testing.B) {
	d, ctx := benchDB(b)
	seedT(b, d, ctx, 1000)
	d.Exec(ctx, `CREATE TABLE open_t (id INTEGER PRIMARY KEY)`)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rows, _ := d.Query(ctx, `SELECT count(*) FROM open_t WHERE id = ?`, int64(i))
		drain(rows)
	}
}

// ------------------------------------------------------------------ temporal

func BenchmarkTemporalUpdateWithoutHistory(b *testing.B) {
	d, ctx := benchDB(b)
	seedT(b, d, ctx, 5000)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		d.Exec(ctx, `UPDATE t SET v = ? WHERE id = ?`, int64(i), int64(i%5000+1))
	}
}

func BenchmarkTemporalUpdateWithHistory(b *testing.B) {
	d, ctx := benchDB(b)
	seedT(b, d, ctx, 5000)
	mustB(b, d.EnableHistory(ctx, "t"))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		d.Exec(ctx, `UPDATE t SET v = ? WHERE id = ?`, int64(i), int64(i%5000+1))
	}
}

func temporalSetup(b *testing.B) (*DB, context.Context, time.Time) {
	d, ctx := benchDB(b)
	seedT(b, d, ctx, 300)
	mustB(b, d.EnableHistory(ctx, "t"))
	for r := 0; r < 3; r++ {
		tx, _ := d.Begin(ctx, TxOptions{})
		for i := 1; i <= 300; i++ {
			tx.Exec(ctx, `UPDATE t SET v = ? WHERE id = ?`, int64(r*10000+i), int64(i))
		}
		tx.Commit()
	}
	return d, ctx, time.Now()
}

func BenchmarkTemporalQueryAsOfPoint(b *testing.B) {
	d, ctx, ts := temporalSetup(b)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rows, err := d.QueryAsOf(ctx, ts, `SELECT v FROM t WHERE id = ?`, int64(i%300+1))
		if err != nil {
			b.Fatal(err)
		}
		drain(rows)
	}
}

func BenchmarkTemporalQueryAsOfAggregate(b *testing.B) {
	d, ctx, ts := temporalSetup(b)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rows, err := d.QueryAsOf(ctx, ts, `SELECT count(*), sum(v) FROM t`)
		if err != nil {
			b.Fatal(err)
		}
		drain(rows)
	}
}

func BenchmarkTemporalHistoryOfRow(b *testing.B) {
	d, ctx, _ := temporalSetup(b)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if vs, err := d.History(ctx, "t", int64(i%300+1)); err != nil || len(vs) != 4 {
			b.Fatal(err, len(vs))
		}
	}
}

// ------------------------------------------------------------------ branches

func branchBench(b *testing.B, rows int, clone bool) {
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		d, ctx := benchDB(b)
		seedT(b, d, ctx, rows)
		d.Checkpoint(ctx)
		b.StartTimer()
		if clone {
			br, err := d.CreateBranch(ctx, "x")
			if err != nil {
				b.Fatal(err)
			}
			b.StopTimer()
			br.DB.Close()
		} else { // what CreateBranch did before: backup + restore
			dir := b.TempDir()
			mustB(b, d.Backup(ctx, dir+"/s.bak"))
			mustB(b, RestoreBackup(ctx, dir+"/s.bak", dir+"/data"))
			b.StopTimer()
		}
	}
}

func BenchmarkBranchCreateHardlink1k(b *testing.B)       { branchBench(b, 1000, true) }
func BenchmarkBranchCreateHardlink10k(b *testing.B)      { branchBench(b, 10000, true) }
func BenchmarkBranchCreateHardlink20k(b *testing.B)      { branchBench(b, 20000, true) }
func BenchmarkBranchCreateBackupRestore1k(b *testing.B)  { branchBench(b, 1000, false) }
func BenchmarkBranchCreateBackupRestore10k(b *testing.B) { branchBench(b, 10000, false) }
func BenchmarkBranchCreateBackupRestore20k(b *testing.B) { branchBench(b, 20000, false) }

func BenchmarkBranchDiffAndMerge(b *testing.B) {
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		d, ctx := benchDB(b)
		seedT(b, d, ctx, 5000)
		br, err := d.CreateBranch(ctx, "x")
		mustB(b, err)
		for k := 1; k <= 200; k++ {
			br.DB.Exec(ctx, `UPDATE t SET v = -1 WHERE id = ?`, int64(k*10))
		}
		b.StartTimer()
		if _, err := br.Diff(ctx, nil); err != nil {
			b.Fatal(err)
		}
		if res, err := br.Merge(ctx, d, ConflictManual); err != nil || res.Applied != 200 {
			b.Fatal(err, res.Applied)
		}
		b.StopTimer()
		br.DB.Close()
	}
}

// --------------------------------------------------------------------- views

func BenchmarkViewFullRecomputeGroupBy(b *testing.B) {
	d, ctx := benchDB(b)
	seedT(b, d, ctx, 10000)
	for i := 0; i < b.N; i++ {
		rows, _ := d.Query(ctx, `SELECT grp, count(*), sum(v) FROM t GROUP BY grp`)
		drain(rows)
	}
}

func BenchmarkViewMatViewRefreshOneRowChanged(b *testing.B) {
	d, ctx := benchDB(b)
	seedT(b, d, ctx, 10000)
	mustB(b, d.CreateMaterializedView(ctx, "mv", `SELECT grp, count(*) AS n, sum(v) AS s FROM t GROUP BY grp`, MatViewOptions{Key: []string{"grp"}}))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		d.Exec(ctx, `UPDATE t SET v = ? WHERE id = ?`, int64(i+5000), int64(i%10000+1))
		b.StartTimer()
		if _, err := d.RefreshMaterializedView(ctx, "mv"); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkViewAggregateIncrementalApply(b *testing.B) {
	d, ctx := benchDB(b)
	seedT(b, d, ctx, 10000)
	mustB(b, d.EnableChangeLog(ctx, "t"))
	mustB(b, d.CreateAggregateView(ctx, AggregateView{Name: "av", Source: "t", GroupBy: []string{"grp"},
		Aggregates: []AggSpec{{Func: "count", As: "n"}, {Func: "sum", Column: "v", As: "s"}}}))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		d.Exec(ctx, `UPDATE t SET v = ? WHERE id = ?`, int64(i+5000), int64(i%10000+1))
		b.StartTimer()
		if n, err := d.ApplyAggregateViews(ctx); err != nil || n == 0 {
			b.Fatal(err, n)
		}
	}
}

// ---------------------------------------------------------------------- sync

func syncBenchPair(b *testing.B) (*DB, *DB, context.Context) {
	a, ctx := benchDB(b)
	c, _ := benchDB(b)
	for _, d := range []*DB{a, c} {
		d.Exec(ctx, `CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)`)
		mustB(b, d.EnableChangeLog(ctx, "t"))
	}
	return a, c, ctx
}

func BenchmarkSyncReplicate1000Changes(b *testing.B) {
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		p, r, ctx := syncBenchPair(b)
		tx, _ := p.Begin(ctx, TxOptions{})
		for k := 1; k <= 1000; k++ {
			tx.Exec(ctx, `INSERT INTO t VALUES (?, ?)`, int64(k), int64(k))
		}
		tx.Commit()
		b.StartTimer()
		if res, err := Replicate(ctx, p, r, "r", SyncOptions{}); err != nil || res.Applied != 1000 {
			b.Fatal(err, res)
		}
	}
	b.ReportMetric(float64(b.N)*1000/b.Elapsed().Seconds(), "changes/s")
}

func BenchmarkSyncBidirectional500Each(b *testing.B) {
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		x, y, ctx := syncBenchPair(b)
		tx, _ := x.Begin(ctx, TxOptions{})
		ty, _ := y.Begin(ctx, TxOptions{})
		for k := 1; k <= 500; k++ {
			tx.Exec(ctx, `INSERT INTO t VALUES (?, ?)`, int64(k), int64(k))
			ty.Exec(ctx, `INSERT INTO t VALUES (?, ?)`, int64(10000+k), int64(k))
		}
		tx.Commit()
		ty.Commit()
		b.StartTimer()
		if res, err := Sync(ctx, x, y, "X", "Y", SyncOptions{}); err != nil || res.Applied != 1000 {
			b.Fatal(err, res)
		}
	}
	b.ReportMetric(float64(b.N)*1000/b.Elapsed().Seconds(), "changes/s")
}

func BenchmarkSyncCounterMerge500(b *testing.B) {
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		x, y, ctx := syncBenchPair(b)
		for _, d := range []*DB{x, y} {
			mustB(b, d.SetMergeStrategy(ctx, "t", "v", MergeCounter))
			d.Exec(ctx, `INSERT INTO t VALUES (1, 0)`)
		}
		Sync(ctx, x, y, "X", "Y", SyncOptions{})
		for k := 0; k < 250; k++ {
			x.Exec(ctx, `UPDATE t SET v = v + 1 WHERE id = 1`)
			y.Exec(ctx, `UPDATE t SET v = v - 1 WHERE id = 1`)
		}
		b.StartTimer()
		if _, err := Sync(ctx, x, y, "X", "Y", SyncOptions{}); err != nil {
			b.Fatal(err)
		}
	}
}

// ---------------------------------------------------------------------- live

func BenchmarkLiveSnapshot10k(b *testing.B) {
	d, ctx := benchDB(b)
	seedT(b, d, ctx, 10000)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		lq, err := d.Live(ctx, `SELECT id, v FROM t WHERE v >= 0`, LiveOptions{Buffer: 4})
		if err != nil {
			b.Fatal(err)
		}
		<-lq.Events()
		lq.Close()
	}
}

func liveLatency(b *testing.B, rows int, query string) {
	d, ctx := benchDB(b)
	seedT(b, d, ctx, rows)
	lq, err := d.Live(ctx, query, LiveOptions{Buffer: 1024, Key: []string{"id"}})
	if err != nil {
		b.Fatal(err)
	}
	defer lq.Close()
	<-lq.Events()
	b.ReportMetric(map[bool]float64{true: 1, false: 0}[lq.Incremental()], "incremental")
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		d.Exec(ctx, `UPDATE t SET v = ? WHERE id = ?`, int64(i+2000), int64(i%rows+1))
		select {
		case <-lq.Events():
		case <-time.After(10 * time.Second):
			b.Fatal("no event")
		}
	}
}

func BenchmarkLiveUpdateLatencyIncremental20k(b *testing.B) {
	liveLatency(b, 20000, `SELECT id, v FROM t WHERE v >= 0`)
}

func BenchmarkLiveUpdateLatencyRerun2k(b *testing.B) { // a join forces re-running the query
	liveLatency(b, 2000, `SELECT t.id, t.v FROM t JOIN t t2 ON t2.id = t.id WHERE t.v >= 0`)
}

// ------------------------------------------------------------ advisor, cache

func BenchmarkAdvisorStatsOff(b *testing.B) {
	d, ctx := benchDB(b)
	seedT(b, d, ctx, 1000)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rows, _ := d.Query(ctx, `SELECT name FROM t WHERE id = ?`, int64(i%1000+1))
		drain(rows)
	}
}

func BenchmarkAdvisorStatsOn(b *testing.B) {
	d, ctx := benchDB(b)
	seedT(b, d, ctx, 1000)
	d.EnableQueryStats(0)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rows, _ := d.Query(ctx, `SELECT name FROM t WHERE id = ?`, int64(i%1000+1))
		drain(rows)
	}
}

func BenchmarkAdvisorRecommend500Shapes(b *testing.B) {
	d, ctx := benchDB(b)
	seedT(b, d, ctx, 100)
	d.EnableQueryStats(0)
	for i := 0; i < 500; i++ {
		d.Query(ctx, fmt.Sprintf(`SELECT * FROM t WHERE grp = %d AND v > %d`, i, i))
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := d.RecommendIndexes(ctx, 1); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkCacheUncachedAggregate10k(b *testing.B) {
	d, ctx := benchDB(b)
	seedT(b, d, ctx, 10000)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rows, _ := d.Query(ctx, `SELECT grp, count(*) FROM t GROUP BY grp`)
		drain(rows)
	}
}

func BenchmarkCacheHitAggregate10k(b *testing.B) {
	d, ctx := benchDB(b)
	seedT(b, d, ctx, 10000)
	d.EnableQueryCache()
	defer d.DisableQueryCache()
	d.QueryCached(ctx, time.Hour, `SELECT grp, count(*) FROM t GROUP BY grp`)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rows, hit, err := d.QueryCached(ctx, time.Hour, `SELECT grp, count(*) FROM t GROUP BY grp`)
		if err != nil || !hit {
			b.Fatal(err, hit)
		}
		drain(rows)
	}
}

func BenchmarkCacheWriteInvalidationOverhead(b *testing.B) {
	d, ctx := benchDB(b)
	seedT(b, d, ctx, 1000)
	d.EnableQueryCache()
	defer d.DisableQueryCache()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		d.Exec(ctx, `UPDATE t SET v = ? WHERE id = ?`, int64(i), int64(i%1000+1))
	}
}

func BenchmarkAutoIndexPass(b *testing.B) {
	d, ctx := benchDB(b)
	seedT(b, d, ctx, 100)
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		d.EnableQueryStats(0)
		for k := 0; k < 50; k++ {
			d.Query(ctx, `SELECT * FROM t WHERE grp = 3 AND v > 10`)
			d.Query(ctx, `SELECT * FROM t WHERE name = 'x'`)
		}
		b.StartTimer()
		if _, err := d.AutoIndexOnce(ctx, AutoIndexOptions{MinCount: 10, MaxPerPass: 1}); err != nil {
			b.Fatal(err)
		}
		b.StopTimer()
		d.Exec(ctx, `DROP INDEX IF EXISTS cq_auto_t_grp_v`)
		d.Exec(ctx, `DROP INDEX IF EXISTS cq_auto_t_name`)
	}
}

// ------------------------------------------------------------------- search

func searchBench(b *testing.B, sql string) {
	d, ctx := benchDB(b)
	d.Exec(ctx, `CREATE TABLE p (id INTEGER PRIMARY KEY, description TEXT, embedding TEXT)`)
	vec := func(i int) string {
		parts := make([]string, 32)
		for k := range parts {
			parts[k] = fmt.Sprint(float64((i*(k+3)+1)%17+1) / 18)
		}
		return "[" + strings.Join(parts, ",") + "]"
	}
	tx, _ := d.Begin(ctx, TxOptions{})
	for i := 1; i <= 5000; i++ {
		tx.Exec(ctx, `INSERT INTO p VALUES (?, ?, ?)`, int64(i), fmt.Sprint("wireless headphones model ", i, " with noise cancelling"), vec(i))
	}
	tx.Commit()
	q := vec(7)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rows, err := d.Query(ctx, strings.ReplaceAll(sql, "$V", "'"+q+"'"))
		if err != nil {
			b.Fatal(err)
		}
		drain(rows)
	}
	b.ReportMetric(float64(b.N)*5000/b.Elapsed().Seconds(), "rows/s")
}

func BenchmarkSearchTextScan5k(b *testing.B) {
	searchBench(b, `SELECT id, text_score(description, 'noise cancelling headphones') FROM p`)
}
func BenchmarkSearchSimilarity32dScan5k(b *testing.B) {
	searchBench(b, `SELECT id, similarity(embedding, $V) FROM p`)
}
func BenchmarkSearchHybridTop10of5k(b *testing.B) {
	searchBench(b, `SELECT id, hybrid_score(text_score(description, 'noise headphones'), similarity(embedding, $V), 0.4, 0.6) AS s FROM p ORDER BY s DESC LIMIT 10`)
}
func BenchmarkSearchFuzzyScan5k(b *testing.B) {
	searchBench(b, `SELECT id FROM p WHERE fuzzy_match(description, 'hedphones', 2) = 1`)
}
func BenchmarkSearchTimeBucketGroup5k(b *testing.B) {
	searchBench(b, `SELECT time_bucket('1 hour', id * 60) AS b, count(*) FROM p GROUP BY b`)
}

// ------------------------------------------------------------------- utility

func BenchmarkKVPutGet(b *testing.B) {
	d, ctx := benchDB(b)
	kv := d.KV("bench", time.Hour)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		key := fmt.Sprint("k", i%500)
		kv.Put(ctx, key, map[string]any{"i": i})
		var v map[string]any
		kv.Get(ctx, key, &v)
	}
}

func BenchmarkUpdateVersioned(b *testing.B) {
	d, ctx := benchDB(b)
	d.Exec(ctx, `CREATE TABLE p (id INTEGER PRIMARY KEY, stock INTEGER, version INTEGER NOT NULL DEFAULT 1)`)
	d.Exec(ctx, `INSERT INTO p(id, stock) VALUES (1, 0)`)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := d.UpdateVersioned(ctx, "p", map[string]any{"id": 1}, int64(i+1), map[string]any{"stock": i}); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkImportCSV10k(b *testing.B) {
	var csv strings.Builder
	csv.WriteString("id,grp,v,name\n")
	for i := 1; i <= 10000; i++ {
		fmt.Fprintf(&csv, "%d,%d,%d,name%d\n", i, i%100, i%1000, i)
	}
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		d, ctx := benchDB(b)
		d.Exec(ctx, `CREATE TABLE t (id INTEGER PRIMARY KEY, grp INTEGER, v INTEGER, name TEXT)`)
		b.StartTimer()
		if n, err := d.ImportCSV(ctx, strings.NewReader(csv.String()), "t"); err != nil || n != 10000 {
			b.Fatal(err, n)
		}
	}
	b.ReportMetric(float64(b.N)*10000/b.Elapsed().Seconds(), "rows/s")
}

func BenchmarkExportCSV10k(b *testing.B) {
	d, ctx := benchDB(b)
	seedT(b, d, ctx, 10000)
	var buf bytes.Buffer
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		buf.Reset()
		if n, err := d.ExportCSV(ctx, &buf, `SELECT * FROM t`); err != nil || n != 10000 {
			b.Fatal(err, n)
		}
	}
	b.ReportMetric(float64(b.N)*10000/b.Elapsed().Seconds(), "rows/s")
}

// ------------------------------------------------------------ engine changes

func BenchmarkChangeAmbiguityCheckJoin(b *testing.B) {
	d, ctx := benchDB(b)
	seedT(b, d, ctx, 200)
	d.Exec(ctx, `CREATE TABLE u (uid INTEGER PRIMARY KEY, t_id INTEGER)`)
	for i := 1; i <= 200; i++ {
		d.Exec(ctx, `INSERT INTO u VALUES (?, ?)`, int64(i), int64(i))
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rows, err := d.Query(ctx, `SELECT name, uid FROM t JOIN u ON u.t_id = t.id WHERE v > 100 AND uid > 3`)
		if err != nil {
			b.Fatal(err)
		}
		drain(rows)
	}
}

func BenchmarkChangeLazyRecursiveLimit(b *testing.B) {
	d, ctx := benchDB(b)
	for i := 0; i < b.N; i++ {
		rows, err := d.Query(ctx, `WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM r) SELECT n FROM r LIMIT 100`)
		if err != nil || drain(rows) != 100 {
			b.Fatal(err)
		}
	}
}

func BenchmarkChangeScriptWithParams(b *testing.B) {
	d, ctx := benchDB(b)
	d.Exec(ctx, `CREATE TABLE s (a INTEGER)`)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := d.Exec(ctx, `INSERT INTO s VALUES (?); INSERT INTO s VALUES (?)`, int64(i), int64(i)); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkChangePKUpdateMovesRow(b *testing.B) {
	d, ctx := benchDB(b)
	seedT(b, d, ctx, 5000)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		d.Exec(ctx, `UPDATE t SET id = ? WHERE id = ?`, int64(100000+i), int64(i%5000+1))
		d.Exec(ctx, `UPDATE t SET id = ? WHERE id = ?`, int64(i%5000+1), int64(100000+i))
	}
}
