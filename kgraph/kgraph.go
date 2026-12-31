// Package kgraph turns documents into searchable passages linked to the people,
// organizations and identifiers they mention, and answers one query with ranked
// passages from full-text and vector search together with their entities.
//
// Entities are found by rules, not a model. Embeddings come from a function the
// caller supplies; without one, search is full-text only.
package kgraph

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"slices"
	"sort"
	"strings"
	"sync"
	"unicode"

	cqlite "github.com/oarkflow/cqlite"
	"github.com/oarkflow/cqlite/internal/vector"
)

// Embedder returns one vector for each text.
type Embedder func(ctx context.Context, texts []string) ([][]float32, error)

// Options configure a graph.
type Options struct {
	Embed     Embedder
	ChunkSize int // runes per passage; default 1200
	Overlap   int // runes repeated between neighbours; default 150
}

// Graph lives in its own database.
type Graph struct {
	db   *cqlite.DB
	opts Options

	mu  sync.RWMutex // ingestion excludes search, so both see one state
	vec *vector.HNSW
}

var schema = []string{
	`CREATE TABLE IF NOT EXISTS kg_docs (id INTEGER PRIMARY KEY, uri TEXT UNIQUE, sha TEXT)`,
	`CREATE TABLE IF NOT EXISTS kg_chunks (id INTEGER PRIMARY KEY, doc INTEGER, body TEXT, vec BLOB, fts INTEGER)`,
	`CREATE INDEX IF NOT EXISTS kg_chunks_doc ON kg_chunks (doc)`,
	`CREATE INDEX IF NOT EXISTS kg_chunks_fts ON kg_chunks (fts)`,
	`CREATE VIRTUAL TABLE IF NOT EXISTS kg_fts USING fts5(body)`,
	`CREATE TABLE IF NOT EXISTS kg_entities (id INTEGER PRIMARY KEY, kind TEXT, name TEXT, norm TEXT, merged_into INTEGER)`,
	`CREATE INDEX IF NOT EXISTS kg_entities_norm ON kg_entities (norm)`,
	`CREATE TABLE IF NOT EXISTS kg_mentions (chunk INTEGER, entity INTEGER, PRIMARY KEY (chunk, entity))`,
	`CREATE INDEX IF NOT EXISTS kg_mentions_entity ON kg_mentions (entity)`,
	`CREATE TABLE IF NOT EXISTS kg_proposals (id INTEGER PRIMARY KEY, a INTEGER, b INTEGER, status TEXT, UNIQUE (a, b))`,
}

// Open opens or creates the graph at path.
func Open(path string, opts Options) (*Graph, error) {
	if opts.ChunkSize <= 0 {
		opts.ChunkSize = 1200
	}
	if opts.Overlap < 0 || opts.Overlap >= opts.ChunkSize/2 {
		opts.Overlap = 0
	} else if opts.Overlap == 0 {
		opts.Overlap = min(150, opts.ChunkSize/4)
	}
	db, err := cqlite.Open(path, cqlite.Options{})
	if err != nil {
		return nil, err
	}
	g := &Graph{db: db, opts: opts}
	ctx := context.Background()
	for _, q := range schema {
		if _, err := db.Exec(ctx, q); err != nil {
			db.Close()
			return nil, fmt.Errorf("kgraph: schema: %w", err)
		}
	}
	if err := g.loadVectors(ctx); err != nil {
		db.Close()
		return nil, err
	}
	return g, nil
}

// Close closes the database.
func (g *Graph) Close() error { return g.db.Close() }

type querier interface {
	Query(ctx context.Context, sql string, args ...any) (*cqlite.Rows, error)
}

func query(ctx context.Context, q querier, sql string, args ...any) ([][]any, error) {
	rows, err := q.Query(ctx, sql, args...)
	if err != nil {
		return nil, err
	}
	var out [][]any
	for row, ok := rows.Next(); ok; row, ok = rows.Next() {
		out = append(out, slices.Clone(row))
	}
	return out, nil
}

func num(v any) int64 {
	switch n := v.(type) {
	case int64:
		return n
	case float64:
		return int64(n)
	case int:
		return int64(n)
	}
	return 0
}

func str(v any) string {
	s, _ := v.(string)
	return s
}

func encodeVec(v []float32) []byte {
	out := make([]byte, 0, 4*len(v))
	for _, f := range v {
		out = binary.LittleEndian.AppendUint32(out, math.Float32bits(f))
	}
	return out
}

func decodeVec(b []byte) []float32 {
	out := make([]float32, len(b)/4)
	for i := range out {
		out[i] = math.Float32frombits(binary.LittleEndian.Uint32(b[4*i:]))
	}
	return out
}

func (g *Graph) index(id int64, v []float32) error {
	if g.vec == nil {
		h, err := vector.NewHNSW(len(v), vector.Options{})
		if err != nil {
			return err
		}
		g.vec = h
	}
	return g.vec.Insert(id, v)
}

func (g *Graph) loadVectors(ctx context.Context) error {
	rows, err := query(ctx, g.db, `SELECT id, vec FROM kg_chunks WHERE vec IS NOT NULL`)
	if err != nil {
		return err
	}
	for _, r := range rows {
		if b, ok := r[1].([]byte); ok && len(b) >= 4 {
			if err := g.index(num(r[0]), decodeVec(b)); err != nil {
				return err
			}
		}
	}
	return nil
}

// Chunk splits text into passages of at most size runes, preferring to break at
// paragraph, then sentence, then word boundaries.
func Chunk(text string, size, overlap int) []string {
	r := []rune(strings.TrimSpace(text))
	var out []string
	for start := 0; start < len(r); {
		end := min(start+size, len(r))
		if end < len(r) {
			cut := func(ok func(i int) bool) bool {
				for i := end; i > start+size/2; i-- {
					if ok(i) {
						end = i
						return true
					}
				}
				return false
			}
			_ = cut(func(i int) bool { return r[i-1] == '\n' }) ||
				cut(func(i int) bool { return unicode.IsSpace(r[i-1]) && i >= 2 && strings.ContainsRune(".!?", r[i-2]) }) ||
				cut(func(i int) bool { return unicode.IsSpace(r[i-1]) })
		}
		if part := strings.TrimSpace(string(r[start:end])); part != "" {
			out = append(out, part)
		}
		if end == len(r) {
			break
		}
		next := end - overlap
		for next > start && next < end && !unicode.IsSpace(r[next-1]) {
			next++
		}
		start = max(next, start+1)
	}
	return out
}

// Ingest adds a document under a URI, replacing an earlier version of it. It
// returns false when the same text is already there. The document is added
// whole or not at all.
func (g *Graph) Ingest(ctx context.Context, uri, text string) (bool, error) {
	if uri == "" || strings.TrimSpace(text) == "" {
		return false, errors.New("kgraph: a document needs a URI and text")
	}
	sum := sha256.Sum256([]byte(text))
	sha := hex.EncodeToString(sum[:])
	parts := Chunk(text, g.opts.ChunkSize, g.opts.Overlap)
	var vecs [][]float32
	if g.opts.Embed != nil {
		var err error
		if vecs, err = g.opts.Embed(ctx, parts); err != nil {
			return false, fmt.Errorf("kgraph: embed %s: %w", uri, err)
		}
		if len(vecs) != len(parts) {
			return false, errors.New("kgraph: the embedder returned the wrong number of vectors")
		}
	}

	g.mu.Lock()
	defer g.mu.Unlock()
	old, err := query(ctx, g.db, `SELECT id, sha FROM kg_docs WHERE uri = ?`, uri)
	if err != nil {
		return false, err
	}
	if len(old) > 0 && str(old[0][1]) == sha {
		return false, nil
	}
	if g.vec != nil && len(vecs) > 0 && len(vecs[0]) != g.vec.Dim() {
		return false, errors.New("kgraph: embedding size differs from the index")
	}
	tx, err := g.db.Begin(ctx, cqlite.TxOptions{})
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	var dropped []int64
	if len(old) > 0 {
		if dropped, err = remove(ctx, tx, num(old[0][0])); err != nil {
			return false, err
		}
	}
	res, err := tx.Exec(ctx, `INSERT INTO kg_docs (uri, sha) VALUES (?, ?)`, uri, sha)
	if err != nil {
		return false, err
	}
	doc := res.LastInsertID
	ids := make([]int64, len(parts))
	for i, part := range parts {
		var vec any
		if vecs != nil {
			vec = encodeVec(vecs[i])
		}
		res, err := tx.Exec(ctx, `INSERT INTO kg_chunks (doc, body, vec) VALUES (?, ?, ?)`, doc, part, vec)
		if err != nil {
			return false, err
		}
		ids[i] = res.LastInsertID
		// The full-text table numbers its own rows.
		entry, err := tx.Exec(ctx, `INSERT INTO kg_fts (body) VALUES (?)`, part)
		if err != nil {
			return false, err
		}
		if _, err := tx.Exec(ctx, `UPDATE kg_chunks SET fts = ? WHERE id = ?`, entry.LastInsertID, ids[i]); err != nil {
			return false, err
		}
		for _, m := range Entities(part) {
			id, err := resolve(ctx, tx, m)
			if err != nil {
				return false, err
			}
			if _, err := tx.Exec(ctx, `INSERT OR IGNORE INTO kg_mentions (chunk, entity) VALUES (?, ?)`, ids[i], id); err != nil {
				return false, err
			}
		}
	}
	if err := tx.Commit(); err != nil {
		return false, err
	}
	for _, id := range dropped {
		if g.vec != nil {
			g.vec.Delete(id)
		}
	}
	for i := range vecs {
		if err := g.index(ids[i], vecs[i]); err != nil {
			return true, err
		}
	}
	return true, nil
}

func remove(ctx context.Context, tx *cqlite.Tx, doc int64) ([]int64, error) {
	rows, err := query(ctx, tx, `SELECT id, fts FROM kg_chunks WHERE doc = ?`, doc)
	if err != nil {
		return nil, err
	}
	var ids []int64
	for _, r := range rows {
		id := num(r[0])
		ids = append(ids, id)
		if _, err := tx.Exec(ctx, `DELETE FROM kg_fts WHERE rowid = ?`, num(r[1])); err != nil {
			return nil, err
		}
		for _, q := range []string{`DELETE FROM kg_mentions WHERE chunk = ?`, `DELETE FROM kg_chunks WHERE id = ?`} {
			if _, err := tx.Exec(ctx, q, id); err != nil {
				return nil, err
			}
		}
	}
	_, err = tx.Exec(ctx, `DELETE FROM kg_docs WHERE id = ?`, doc)
	return ids, err
}

// Remove deletes a document and its passages.
func (g *Graph) Remove(ctx context.Context, uri string) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	rows, err := query(ctx, g.db, `SELECT id FROM kg_docs WHERE uri = ?`, uri)
	if err != nil || len(rows) == 0 {
		return err
	}
	tx, err := g.db.Begin(ctx, cqlite.TxOptions{})
	if err != nil {
		return err
	}
	defer tx.Rollback()
	ids, err := remove(ctx, tx, num(rows[0][0]))
	if err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	for _, id := range ids {
		if g.vec != nil {
			g.vec.Delete(id)
		}
	}
	return nil
}

// Passage is one search hit with what it mentions.
type Passage struct {
	URI      string
	Text     string
	Score    float64
	Entities []Entity
}

// Search ranks passages by full-text relevance and, with an embedder, by
// closeness in meaning, combining the two rankings (reciprocal rank fusion).
func (g *Graph) Search(ctx context.Context, q string, k int) ([]Passage, error) {
	if k <= 0 {
		k = 10
	}
	var qvec []float32
	if g.opts.Embed != nil {
		v, err := g.opts.Embed(ctx, []string{q})
		if err != nil || len(v) != 1 {
			return nil, fmt.Errorf("kgraph: embed query: %w", errors.Join(err, errors.New("no vector")))
		}
		qvec = v[0]
	}
	g.mu.RLock()
	defer g.mu.RUnlock()
	scores := map[int64]float64{}
	fuse := func(rank int, id int64) { scores[id] += 1 / float64(60+rank) }
	// Words are quoted, so that query syntax in user input has no effect.
	var terms []string
	for _, w := range strings.FieldsFunc(q, func(r rune) bool { return !unicode.IsLetter(r) && !unicode.IsDigit(r) }) {
		terms = append(terms, `"`+w+`"`)
	}
	if len(terms) > 0 {
		rows, err := query(ctx, g.db, `SELECT rowid FROM kg_fts WHERE kg_fts MATCH ? ORDER BY rank LIMIT ?`, strings.Join(terms, " OR "), 4*k)
		if err != nil {
			return nil, err
		}
		for i, r := range rows {
			chunk, err := query(ctx, g.db, `SELECT id FROM kg_chunks WHERE fts = ?`, num(r[0]))
			if err != nil {
				return nil, err
			}
			if len(chunk) > 0 {
				fuse(i, num(chunk[0][0]))
			}
		}
	}
	if qvec != nil && g.vec != nil {
		hits, err := g.vec.Search(qvec, 4*k, 0)
		if err != nil {
			return nil, err
		}
		for i, h := range hits {
			fuse(i, h.ID)
		}
	}
	ids := make([]int64, 0, len(scores))
	for id := range scores {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool {
		if scores[ids[i]] != scores[ids[j]] {
			return scores[ids[i]] > scores[ids[j]]
		}
		return ids[i] < ids[j]
	})
	var out []Passage
	for _, id := range ids[:min(k, len(ids))] {
		rows, err := query(ctx, g.db, `SELECT doc, body FROM kg_chunks WHERE id = ?`, id)
		if err != nil || len(rows) == 0 {
			return nil, errors.Join(err, errors.New("kgraph: index and passages disagree"))
		}
		doc, err := query(ctx, g.db, `SELECT uri FROM kg_docs WHERE id = ?`, num(rows[0][0]))
		if err != nil || len(doc) == 0 {
			return nil, errors.Join(err, errors.New("kgraph: passage without a document"))
		}
		p := Passage{URI: str(doc[0][0]), Text: str(rows[0][1]), Score: scores[id]}
		mentions, err := query(ctx, g.db, `SELECT entity FROM kg_mentions WHERE chunk = ?`, id)
		if err != nil {
			return nil, err
		}
		for _, m := range mentions {
			e, err := g.entity(ctx, num(m[0]))
			if err != nil {
				return nil, err
			}
			if !slices.ContainsFunc(p.Entities, func(x Entity) bool { return x.ID == e.ID }) {
				p.Entities = append(p.Entities, e)
			}
		}
		out = append(out, p)
	}
	return out, nil
}
