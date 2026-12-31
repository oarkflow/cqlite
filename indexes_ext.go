package cqlite

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"

	"github.com/oarkflow/cqlite/internal/geo"
	"github.com/oarkflow/cqlite/internal/vector"
)

// VectorHit is one nearest-neighbour result.
type VectorHit struct {
	RowID    int64
	Distance float32
}

// GeoHit is one geo nearest result.
type GeoHit struct {
	RowID  int64
	Meters float64
}

var extIndexes sync.Map // map[*DB]*extIndexSet

type extIndexSet struct {
	mu      sync.RWMutex
	vectors map[string]*vector.HNSW
	geos    map[string]*geo.RTree
	geojson map[string]*geoJSONIndex
}

func extSetFor(d *DB) *extIndexSet {
	v, _ := extIndexes.LoadOrStore(d, &extIndexSet{
		vectors: make(map[string]*vector.HNSW),
		geos:    make(map[string]*geo.RTree),
		geojson: make(map[string]*geoJSONIndex),
	})
	return v.(*extIndexSet)
}

// VectorOptions tunes a vector index. Zero values are defaults.
type VectorOptions struct {
	Metric         string // cosine (default), l2 or inner_product
	M              int    // links per node; default 16
	EfConstruction int    // build width; default 200
}

// BuildVectorIndex builds an in-memory HNSW index over a TEXT column that
// stores vectors as JSON arrays ("[0.1,0.2,...]"). It reflects the rows at the
// time of the build: keep it current with UpsertVector and DeleteVector, or
// build again. SaveVectorIndex keeps it across restarts. For ad-hoc queries
// without an index use vector_distance_cosine() in SQL.
func (d *DB) BuildVectorIndex(ctx context.Context, name, table, column, metric string) error {
	return d.BuildVectorIndexWith(ctx, name, table, column, VectorOptions{Metric: metric})
}

// BuildVectorIndexWith is BuildVectorIndex with tuning options.
func (d *DB) BuildVectorIndexWith(ctx context.Context, name, table, column string, opts VectorOptions) error {
	var m vector.Metric
	if opts.Metric != "" {
		var err error
		if m, err = vector.ParseMetric(opts.Metric); err != nil {
			return err
		}
	}
	rows, err := d.Query(ctx, fmt.Sprintf("SELECT rowid, %s FROM %s", quoteIdent(column), quoteIdent(table)))
	if err != nil {
		return err
	}
	var idx *vector.HNSW
	for {
		row, ok := rows.Next()
		if !ok {
			break
		}
		rowid, _ := asInt(row[0])
		if row[1] == nil {
			continue
		}
		v, err := vector.Parse(stringifySQL(row[1]))
		if err != nil {
			return fmt.Errorf("row %d: %w", rowid, err)
		}
		if idx == nil {
			idx, err = vector.NewHNSW(len(v), vector.Options{Metric: m, M: opts.M, EfConstruction: opts.EfConstruction})
			if err != nil {
				return err
			}
		}
		if err := idx.Insert(rowid, v); err != nil {
			return fmt.Errorf("row %d: %w", rowid, err)
		}
	}
	if idx == nil {
		return errors.New("BuildVectorIndex: no vectors found")
	}
	d.setVectorIndex(name, idx)
	return nil
}

func (d *DB) setVectorIndex(name string, idx *vector.HNSW) {
	set := extSetFor(d)
	set.mu.Lock()
	set.vectors[name] = idx
	set.mu.Unlock()
}

func (d *DB) vectorIndex(name string) (*vector.HNSW, error) {
	set := extSetFor(d)
	set.mu.RLock()
	defer set.mu.RUnlock()
	if idx := set.vectors[name]; idx != nil {
		return idx, nil
	}
	return nil, fmt.Errorf("vector index %q not built", name)
}

// SearchVector returns the k nearest rowids from a built vector index.
func (d *DB) SearchVector(name string, query []float32, k int) ([]VectorHit, error) {
	return d.SearchVectorEf(name, query, k, 0)
}

// SearchVectorEf is SearchVector with the search width: a larger ef finds more
// of the true neighbours and takes longer. Zero selects the default, 128.
func (d *DB) SearchVectorEf(name string, query []float32, k, ef int) ([]VectorHit, error) {
	idx, err := d.vectorIndex(name)
	if err != nil {
		return nil, err
	}
	results, err := idx.Search(query, k, ef)
	if err != nil {
		return nil, err
	}
	hits := make([]VectorHit, len(results))
	for i, r := range results {
		hits[i] = VectorHit{RowID: r.ID, Distance: r.Distance}
	}
	return hits, nil
}

// UpsertVector adds or replaces one row's vector in a built index.
func (d *DB) UpsertVector(name string, rowID int64, vec []float32) error {
	idx, err := d.vectorIndex(name)
	if err != nil {
		return err
	}
	return idx.Insert(rowID, vec)
}

// DeleteVector removes a row from a built index.
func (d *DB) DeleteVector(name string, rowID int64) error {
	idx, err := d.vectorIndex(name)
	if err != nil {
		return err
	}
	idx.Delete(rowID)
	return nil
}

// SaveVectorIndex writes a built index to a file, replacing it atomically.
// The file holds the vectors in the clear, even for an encrypted database.
func (d *DB) SaveVectorIndex(name, path string) (err error) {
	idx, err := d.vectorIndex(name)
	if err != nil {
		return err
	}
	f, err := os.CreateTemp(filepath.Dir(path), ".vector-*")
	if err != nil {
		return err
	}
	defer func() {
		if err != nil {
			f.Close()
			os.Remove(f.Name())
		}
	}()
	if err = idx.Save(f); err != nil {
		return err
	}
	if err = f.Sync(); err != nil {
		return err
	}
	if err = f.Close(); err != nil {
		return err
	}
	return os.Rename(f.Name(), path)
}

// LoadVectorIndex reads an index saved by SaveVectorIndex, without reading the
// table or rebuilding the graph.
func (d *DB) LoadVectorIndex(name, path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	idx, err := vector.Load(f)
	if err != nil {
		return err
	}
	d.setVectorIndex(name, idx)
	return nil
}

// BuildGeoIndex builds an in-memory R-tree over latitude/longitude columns.
func (d *DB) BuildGeoIndex(ctx context.Context, name, table, latColumn, lonColumn string) error {
	rows, err := d.Query(ctx, fmt.Sprintf("SELECT rowid, %s, %s FROM %s",
		quoteIdent(latColumn), quoteIdent(lonColumn), quoteIdent(table)))
	if err != nil {
		return err
	}
	tree, err := geo.NewRTree(geo.Options{})
	if err != nil {
		return err
	}
	count := 0
	for {
		row, ok := rows.Next()
		if !ok {
			break
		}
		rowid, _ := asInt(row[0])
		lat, ok1 := asFloat(row[1])
		lon, ok2 := asFloat(row[2])
		if !ok1 || !ok2 {
			continue
		}
		if err := tree.Insert(rowid, geo.PointBBox(geo.Point{Lat: lat, Lon: lon})); err != nil {
			return fmt.Errorf("row %d: %w", rowid, err)
		}
		count++
	}
	if count == 0 {
		return errors.New("BuildGeoIndex: no points found")
	}
	set := extSetFor(d)
	set.mu.Lock()
	set.geos[name] = tree
	set.mu.Unlock()
	return nil
}

// SearchGeoNearest returns the k nearest rowids to a point.
func (d *DB) SearchGeoNearest(name string, lat, lon float64, k int) ([]GeoHit, error) {
	set := extSetFor(d)
	set.mu.RLock()
	tree := set.geos[name]
	set.mu.RUnlock()
	if tree == nil {
		return nil, fmt.Errorf("geo index %q not built", name)
	}
	results, err := tree.Nearest(geo.Point{Lat: lat, Lon: lon}, k)
	if err != nil {
		return nil, err
	}
	hits := make([]GeoHit, len(results))
	for i, r := range results {
		hits[i] = GeoHit{RowID: r.ID, Meters: r.DistanceMeters}
	}
	return hits, nil
}

// --- Role-based access control -------------------------------------------

// Privilege is a table-level grant.
type Privilege string

const (
	PrivilegeSelect Privilege = "select"
	PrivilegeInsert Privilege = "insert"
	PrivilegeUpdate Privilege = "update"
	PrivilegeDelete Privilege = "delete"
	PrivilegeDDL    Privilege = "ddl"
	PrivilegeAll    Privilege = "all"
)

// Role is a named set of grants: table name (or "*") to privileges.
type Role struct {
	Name   string
	Grants map[string][]Privilege
}

// RBACAuthorizer returns an Authorizer enforcing role grants based on the
// statement kind and the table it names. Read statements need select,
// INSERT needs insert, UPDATE update, DELETE delete, DDL ddl (or all).
// Statements that name no table (PRAGMA reads, SELECT without FROM) are
// allowed; maintenance requires ddl.
func RBACAuthorizer(roles ...Role) Authorizer {
	grants := make(map[string]map[Privilege]bool)
	for _, role := range roles {
		for table, privs := range role.Grants {
			m := grants[table]
			if m == nil {
				m = make(map[Privilege]bool)
				grants[table] = m
			}
			for _, p := range privs {
				m[p] = true
			}
		}
	}
	has := func(table string, p Privilege) bool {
		for _, key := range []string{table, "*"} {
			if m := grants[key]; m != nil && (m[p] || m[PrivilegeAll]) {
				return true
			}
		}
		return false
	}
	return func(action, table, sql string) error {
		if table == "" {
			table = statementTable(sql)
		}
		var need Privilege
		switch action {
		case "read":
			need = PrivilegeSelect
		case "write":
			lower := lowerSQL(sql)
			switch {
			case hasPrefixWord(lower, "insert") || hasPrefixWord(lower, "replace"):
				need = PrivilegeInsert
			case hasPrefixWord(lower, "update"):
				need = PrivilegeUpdate
			case hasPrefixWord(lower, "delete"):
				need = PrivilegeDelete
			default:
				need = PrivilegeAll
			}
		case "ddl", "vacuum", "attach", "pragma":
			need = PrivilegeDDL
		default:
			return nil
		}
		if table == "" && need == PrivilegeSelect {
			return nil
		}
		if !has(table, need) {
			return fmt.Errorf("%s on %s denied", need, table)
		}
		return nil
	}
}

func lowerSQL(sql string) string {
	b := []byte(sql)
	for i, c := range b {
		if c >= 'A' && c <= 'Z' {
			b[i] = c + 32
		}
	}
	return string(b)
}

func hasPrefixWord(s, word string) bool {
	s = trimSpaceLeft(s)
	if len(s) < len(word) || s[:len(word)] != word {
		return false
	}
	return len(s) == len(word) || s[len(word)] == ' ' || s[len(word)] == '\t' || s[len(word)] == '\n'
}

func trimSpaceLeft(s string) string {
	for len(s) > 0 && (s[0] == ' ' || s[0] == '\t' || s[0] == '\n' || s[0] == '\r') {
		s = s[1:]
	}
	return s
}

// statementTable extracts the primary table name from common statement
// shapes (FROM/INTO/UPDATE/TABLE name).
func statementTable(sql string) string {
	lower := lowerSQL(sql)
	for _, marker := range []string{" from ", " into ", "update ", " table ", " on "} {
		if i := indexOf(lower, marker); i >= 0 {
			rest := trimSpaceLeft(sql[i+len(marker):])
			name := readIdent(rest)
			if name != "" {
				return lowerSQL(name)
			}
		}
	}
	return ""
}

func indexOf(s, sub string) int {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return i
		}
	}
	return -1
}

func readIdent(s string) string {
	if s == "" {
		return ""
	}
	if s[0] == '"' || s[0] == '`' || s[0] == '[' {
		end := 1
		for end < len(s) && s[end] != s[0] && s[end] != ']' {
			end++
		}
		return s[1:end]
	}
	end := 0
	for end < len(s) {
		c := s[end]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_' || c == '.' {
			end++
		} else {
			break
		}
	}
	return s[:end]
}
