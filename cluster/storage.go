// Package cluster replicates a cqlite database across nodes with Raft.
//
// Every write goes through the Raft log: the leader appends the statement, a
// quorum stores it, and then every node executes it, in the same order, against
// its own cqlite database. Reads can be served locally (possibly stale), or
// linearizably by the leader.
//
// What is replicated is the SQL statement, so statements must be
// deterministic: those using now(), random(), uuid() and similar are rejected
// rather than allowed to make replicas diverge. Pass such values as arguments.
package cluster

import (
	"context"
	"encoding/json"
	"fmt"

	cqlite "github.com/oarkflow/cqlite"
	"github.com/oarkflow/cqlite/cluster/raft"
)

// DBStorage keeps a Raft node's hard state, log and snapshot in a cqlite
// database, so they are as durable as any other cqlite data (WAL, fsync,
// crash recovery). Use a database separate from the replicated one.
type DBStorage struct {
	db  *cqlite.DB
	ctx context.Context
}

// NewDBStorage prepares the tables in db.
func NewDBStorage(db *cqlite.DB) (*DBStorage, error) {
	s := &DBStorage{db: db, ctx: cqlite.Trusted(context.Background())}
	for _, ddl := range []string{
		`CREATE TABLE IF NOT EXISTS raft_meta (k TEXT PRIMARY KEY, v TEXT)`,
		`CREATE TABLE IF NOT EXISTS raft_log (idx INTEGER PRIMARY KEY, term INTEGER NOT NULL, kind INTEGER NOT NULL, data BLOB)`,
		`CREATE TABLE IF NOT EXISTS raft_snap (id INTEGER PRIMARY KEY, idx INTEGER NOT NULL, term INTEGER NOT NULL, data BLOB)`,
	} {
		if _, err := db.Exec(s.ctx, ddl); err != nil {
			return nil, err
		}
	}
	return s, nil
}

func (s *DBStorage) Load() (raft.HardState, raft.Snapshot, []raft.Entry, error) {
	var hs raft.HardState
	var snap raft.Snapshot
	var voters []string
	rows, err := s.db.Query(s.ctx, `SELECT k, v FROM raft_meta`)
	if err != nil {
		return hs, snap, nil, err
	}
	for r, ok := rows.Next(); ok; r, ok = rows.Next() {
		switch fmt.Sprint(r[0]) {
		case "term":
			fmt.Sscan(fmt.Sprint(r[1]), &hs.Term)
		case "voted_for":
			hs.VotedFor = fmt.Sprint(r[1])
		case "commit_index":
			fmt.Sscan(fmt.Sprint(r[1]), &hs.CommitIndex)
		case "voters":
			if err := json.Unmarshal([]byte(fmt.Sprint(r[1])), &voters); err != nil {
				return hs, snap, nil, fmt.Errorf("cluster: invalid persisted voter set: %w", err)
			}
		}
	}
	rows, err = s.db.Query(s.ctx, `SELECT idx, term, data FROM raft_snap WHERE id = 1`)
	if err != nil {
		return hs, snap, nil, err
	}
	if r, ok := rows.Next(); ok {
		snap = raft.Snapshot{Index: uint64(r[0].(int64)), Term: uint64(r[1].(int64)), Data: asBytes(r[2]), Voters: voters}
	}
	rows, err = s.db.Query(s.ctx, `SELECT idx, term, kind, data FROM raft_log WHERE idx > ? ORDER BY idx`, int64(snap.Index))
	if err != nil {
		return hs, snap, nil, err
	}
	var entries []raft.Entry
	for r, ok := rows.Next(); ok; r, ok = rows.Next() {
		entries = append(entries, raft.Entry{Index: uint64(r[0].(int64)), Term: uint64(r[1].(int64)), Kind: uint8(r[2].(int64)), Data: asBytes(r[3])})
	}
	return hs, snap, entries, nil
}

func asBytes(v any) []byte {
	switch x := v.(type) {
	case []byte:
		return append([]byte(nil), x...)
	case string:
		return []byte(x)
	}
	return nil
}

func (s *DBStorage) SaveHardState(hs raft.HardState) error {
	tx, err := s.db.Begin(s.ctx, cqlite.TxOptions{})
	if err != nil {
		return err
	}
	for k, v := range map[string]string{"term": fmt.Sprint(hs.Term), "voted_for": hs.VotedFor, "commit_index": fmt.Sprint(hs.CommitIndex)} {
		if _, err := tx.Exec(s.ctx, `INSERT INTO raft_meta(k, v) VALUES (?, ?) ON CONFLICT(k) DO UPDATE SET v = excluded.v`, k, v); err != nil {
			tx.Rollback()
			return err
		}
	}
	return tx.Commit()
}

func (s *DBStorage) Append(es []raft.Entry) error {
	tx, err := s.db.Begin(s.ctx, cqlite.TxOptions{})
	if err != nil {
		return err
	}
	for _, e := range es {
		if _, err := tx.Exec(s.ctx, `INSERT INTO raft_log(idx, term, kind, data) VALUES (?, ?, ?, ?)`, int64(e.Index), int64(e.Term), int64(e.Kind), e.Data); err != nil {
			tx.Rollback()
			return err
		}
	}
	return tx.Commit()
}

func (s *DBStorage) TruncateSuffix(from uint64) error {
	_, err := s.db.Exec(s.ctx, `DELETE FROM raft_log WHERE idx >= ?`, int64(from))
	return err
}

func (s *DBStorage) SaveSnapshot(snap raft.Snapshot) error {
	tx, err := s.db.Begin(s.ctx, cqlite.TxOptions{})
	if err != nil {
		return err
	}
	if _, err := tx.Exec(s.ctx, `INSERT INTO raft_snap(id, idx, term, data) VALUES (1, ?, ?, ?) ON CONFLICT(id) DO UPDATE SET idx = excluded.idx, term = excluded.term, data = excluded.data`,
		int64(snap.Index), int64(snap.Term), snap.Data); err != nil {
		tx.Rollback()
		return err
	}
	voters, err := json.Marshal(snap.Voters)
	if err != nil {
		tx.Rollback()
		return err
	}
	if _, err := tx.Exec(s.ctx, `INSERT INTO raft_meta(k, v) VALUES ('voters', ?) ON CONFLICT(k) DO UPDATE SET v = excluded.v`, string(voters)); err != nil {
		tx.Rollback()
		return err
	}
	if _, err := tx.Exec(s.ctx, `DELETE FROM raft_log WHERE idx <= ?`, int64(snap.Index)); err != nil {
		tx.Rollback()
		return err
	}
	return tx.Commit()
}
