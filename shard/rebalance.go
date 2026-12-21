package shard

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"

	"github.com/oarkflow/cqlite/cluster"
)

// AddShard adds a shard and moves its fair share of hash buckets to it.
//
// The router pauses all traffic while rows move: reads and writes wait on the
// router's lock, so no statement ever sees a row on two shards. The move is
// crash-safe: the new layout becomes visible only after every row is copied,
// and an interrupted move is rolled back or finished by Recover/Open. Range
// tables are not moved (their bounds are fixed); reference tables are copied.
//
// After AddShard returns, pass the new shard in Config.Shards (last) when
// reopening the router.
func (r *Router) AddShard(ctx context.Context, b Backend) (movedRows int, err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.st.Moving != nil {
		return 0, errors.New("shard: a rebalance is already in progress; run Recover")
	}
	n := len(r.shards)
	counts := make([]int, n+1)
	for _, o := range r.st.Owner {
		counts[o]++
	}
	want := r.st.Buckets / (n + 1)
	var moving []int
	for len(moving) < want {
		donor := 0
		for i := 1; i < n; i++ {
			if counts[i] > counts[donor] {
				donor = i
			}
		}
		// Take the donor's highest-numbered bucket not yet chosen.
		taken := false
		for bkt := len(r.st.Owner) - 1; bkt >= 0; bkt-- {
			if r.st.Owner[bkt] == donor && !contains(moving, bkt) {
				moving = append(moving, bkt)
				counts[donor]--
				taken = true
				break
			}
		}
		if !taken {
			break
		}
	}
	sort.Ints(moving)

	// Schema first: the new shard needs every table and index.
	for _, spec := range r.st.Tables {
		rows, err := r.shards[0].Query(ctx, `SELECT sql FROM sqlite_schema WHERE tbl_name = ? AND sql IS NOT NULL ORDER BY CASE type WHEN 'table' THEN 0 WHEN 'index' THEN 1 ELSE 2 END, name`, spec.Name)
		if err != nil {
			return 0, err
		}
		for row, ok := rows.Next(); ok; row, ok = rows.Next() {
			if _, err := b.Exec(ctx, fmt.Sprint(row[0])); err != nil && !strings.Contains(err.Error(), "already exists") {
				return 0, fmt.Errorf("shard: preparing the new shard: %w", err)
			}
		}
	}
	r.shards = append(r.shards, b)
	r.st.Moving = &moveState{To: n, Buckets: moving}
	if err := r.persist(ctx); err != nil {
		r.shards = r.shards[:n]
		r.st.Moving = nil
		return 0, err
	}
	moved, err := r.copyBuckets(ctx, n, moving)
	if err != nil {
		// Roll back: remove the partial copies. If that fails too, the move stays
		// recorded and the next Open (with the new shard configured) finishes it.
		if rerr := r.finishMove(ctx); rerr != nil {
			err = fmt.Errorf("%w; rollback incomplete (%v), reopen the router with the new shard to finish it", err, rerr)
		}
		r.shards = r.shards[:n]
		return 0, err
	}
	for _, bkt := range moving {
		r.st.Owner[bkt] = n
	}
	r.st.Shards = n + 1
	r.st.Moving.Flipped = true
	if err := r.persist(ctx); err != nil {
		return 0, err
	}
	if err := r.finishMove(ctx); err != nil {
		return moved, err
	}
	return moved, nil
}

func contains(xs []int, v int) bool {
	for _, x := range xs {
		if x == v {
			return true
		}
	}
	return false
}

// copyBuckets copies the rows of the given buckets to shard to.
func (r *Router) copyBuckets(ctx context.Context, to int, buckets []int) (int, error) {
	set := map[int]bool{}
	for _, b := range buckets {
		set[b] = true
	}
	moved := 0
	for _, spec := range r.st.Tables {
		if spec.Reference {
			rows, err := r.shards[0].Query(ctx, "SELECT * FROM "+quoteIdent(spec.Name))
			if err != nil {
				return moved, err
			}
			var batch [][]any
			for row, ok := rows.Next(); ok; row, ok = rows.Next() {
				batch = append(batch, append([]any(nil), row...))
			}
			if err := r.insertRows(ctx, to, spec, batch); err != nil {
				return moved, err
			}
			continue
		}
		if len(spec.Bounds) > 0 || spec.Lists != nil {
			continue
		}
		for s := 0; s < to; s++ {
			rows, err := r.shards[s].Query(ctx, "SELECT * FROM "+quoteIdent(spec.Name))
			if err != nil {
				return moved, err
			}
			var batch [][]any
			for row, ok := rows.Next(); ok; row, ok = rows.Next() {
				if set[r.bucketFor(spec, row[spec.KeyIdx])] && r.st.Owner[r.bucketFor(spec, row[spec.KeyIdx])] == s {
					batch = append(batch, append([]any(nil), row...))
				}
			}
			if err := r.insertRows(ctx, to, spec, batch); err != nil {
				return moved, err
			}
			moved += len(batch)
		}
	}
	return moved, nil
}

func (r *Router) insertRows(ctx context.Context, shard int, spec *TableSpec, rows [][]any) error {
	ph := "(" + strings.TrimSuffix(strings.Repeat("?, ", len(spec.Columns)), ", ") + ")"
	for len(rows) > 0 {
		n := min(len(rows), 200)
		var parts []string
		var args []any
		for _, row := range rows[:n] {
			parts = append(parts, ph)
			args = append(args, row...)
		}
		q := "INSERT OR REPLACE INTO " + quoteIdent(spec.Name) + " VALUES " + strings.Join(parts, ", ")
		if _, err := r.shards[shard].Batch(ctx, []cluster.Stmt{{SQL: q, Args: args}}); err != nil {
			return err
		}
		rows = rows[n:]
	}
	return nil
}

// finishMove removes every hash-sharded row from shards that do not own its
// bucket, then ends the move. It is idempotent: run before the new layout is
// visible it rolls the copy back; run after, it deletes the moved originals.
func (r *Router) finishMove(ctx context.Context) error {
	if r.st.Moving == nil {
		return nil
	}
	for _, spec := range r.st.Tables {
		if spec.Reference || len(spec.Bounds) > 0 || spec.Lists != nil {
			continue
		}
		for s := range r.shards {
			rows, err := r.shards[s].Query(ctx, "SELECT "+quoteIdent(spec.Columns[spec.KeyIdx])+" FROM "+quoteIdent(spec.Name))
			if err != nil {
				return err
			}
			var stray []any
			for row, ok := rows.Next(); ok; row, ok = rows.Next() {
				if r.st.Owner[r.bucketFor(spec, row[0])] != s {
					stray = append(stray, row[0])
				}
			}
			for len(stray) > 0 {
				n := min(len(stray), 200)
				q := "DELETE FROM " + quoteIdent(spec.Name) + " WHERE " + quoteIdent(spec.Columns[spec.KeyIdx]) + " IN (" + strings.TrimSuffix(strings.Repeat("?, ", n), ", ") + ")"
				if _, err := r.shards[s].Batch(ctx, []cluster.Stmt{{SQL: q, Args: stray[:n]}}); err != nil {
					return err
				}
				stray = stray[n:]
			}
		}
	}
	r.st.Moving = nil
	return r.persist(ctx)
}
