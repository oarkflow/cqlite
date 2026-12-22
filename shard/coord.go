package shard

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/oarkflow/cqlite/cluster"
)

var coordHeartbeats sync.Map // txid -> context.CancelFunc

// acquireCoord serializes router operations across instances that share Meta.
// The prepared update holds a durable table lock until releaseCoord commits it.
// Reads hold the lock while collecting rows from all shards, giving every
// result one common point in the serialized operation order.
func (r *Router) acquireCoord(ctx context.Context) (string, error) {
	txid := "coord-" + newTxID()
	state := "gate:" + strconv.FormatInt(time.Now().Unix(), 10)
	if _, err := r.meta.Exec(ctx, `INSERT INTO _shard_txlog(txid, state) VALUES (?, ?)`, txid, state); err != nil {
		return "", err
	}
	stmt := cluster.Stmt{SQL: `UPDATE _shard_coord SET generation = generation + 1 WHERE id = 1`}
	for attempt := 0; attempt < 60; attempt++ {
		if _, err := r.meta.Prepare(ctx, txid, []cluster.Stmt{stmt}); err == nil {
			hbCtx, cancel := context.WithCancel(context.Background())
			coordHeartbeats.Store(txid, cancel)
			go r.heartbeatCoord(hbCtx, txid)
			return txid, nil
		} else if !errors.Is(err, cluster.ErrLocked) {
			_, _ = r.meta.Exec(ctx, `DELETE FROM _shard_txlog WHERE txid = ?`, txid)
			return "", err
		}
		select {
		case <-ctx.Done():
			_, _ = r.meta.Exec(context.Background(), `DELETE FROM _shard_txlog WHERE txid = ?`, txid)
			return "", ctx.Err()
		case <-time.After(time.Duration(2+attempt/4) * time.Millisecond):
		}
	}
	_, _ = r.meta.Exec(ctx, `DELETE FROM _shard_txlog WHERE txid = ?`, txid)
	return "", fmt.Errorf("shard: shared coordinator is busy")
}

func (r *Router) releaseCoord(ctx context.Context, txid string) error {
	if cancel, ok := coordHeartbeats.LoadAndDelete(txid); ok {
		cancel.(context.CancelFunc)()
	}
	commitErr := r.meta.Commit(ctx, txid)
	if commitErr != nil {
		return commitErr
	}
	_, err := r.meta.Exec(ctx, `DELETE FROM _shard_txlog WHERE txid = ?`, txid)
	return err
}

func (r *Router) heartbeatCoord(ctx context.Context, txid string) {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			writeCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
			state := "gate:" + strconv.FormatInt(time.Now().Unix(), 10)
			_, _ = r.meta.Exec(writeCtx, `UPDATE _shard_txlog SET state = ? WHERE txid = ? AND state LIKE 'gate:%'`, state, txid)
			cancel()
		}
	}
}

// recoverCoord releases abandoned operation locks after the normal transaction
// recovery window. A live operation is protected by the same window used for
// undecided distributed transactions.
func (r *Router) recoverCoord(ctx context.Context) error {
	rows, err := r.meta.Query(ctx, `SELECT txid, state FROM _shard_txlog WHERE state LIKE 'gate:%'`)
	if err != nil {
		return err
	}
	var abandoned []string
	for row, ok := rows.Next(); ok; row, ok = rows.Next() {
		txid := fmt.Sprint(row[0])
		st := fmt.Sprint(row[1])
		ts, _ := strconv.ParseInt(strings.TrimPrefix(st, "gate:"), 10, 64)
		if time.Since(time.Unix(ts, 0)) >= RecoverAfter {
			abandoned = append(abandoned, txid)
		}
	}
	for _, txid := range abandoned {
		if err := r.meta.Abort(ctx, txid); err != nil {
			return err
		}
		if _, err := r.meta.Exec(ctx, `DELETE FROM _shard_txlog WHERE txid = ?`, txid); err != nil {
			return err
		}
	}
	return nil
}
