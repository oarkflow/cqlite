package cqlite

import (
	"context"
	"errors"
	"fmt"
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

// BuildVectorIndex builds an in-memory HNSW index over a TEXT column that
// stores vectors as JSON arrays ("[0.1,0.2,...]"). The index is rebuilt
// from current rows; call again after bulk changes. For ad-hoc queries
// without an index use vector_distance_cosine() in SQL.
func (d *DB) BuildVectorIndex(ctx context.Context, name, table, column, metric string) error {
	m, err := vector.ParseMetric(metric)
	if err != nil {
		return err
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
			idx, err = vector.NewHNSW(len(v), vector.Options{Metric: m})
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
	set := extSetFor(d)
	set.mu.Lock()
	set.vectors[name] = idx
	set.mu.Unlock()
	return nil
}

// SearchVector returns the k nearest rowids from a built vector index.
func (d *DB) SearchVector(name string, query []float32, k int) ([]VectorHit, error) {
	set := extSetFor(d)
	set.mu.RLock()
	idx := set.vectors[name]
	set.mu.RUnlock()
	if idx == nil {
		return nil, fmt.Errorf("vector index %q not built", name)
	}
	results, err := idx.Search(query, k, 0)
	if err != nil {
		return nil, err
	}
	hits := make([]VectorHit, len(results))
	for i, r := range results {
		hits[i] = VectorHit{RowID: r.ID, Distance: r.Distance}
	}
	return hits, nil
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
