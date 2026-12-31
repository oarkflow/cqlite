package cqlite

import (
	"math"
	"slices"
	"strconv"
	"sync"

	catalog "github.com/oarkflow/cqlite/internal/catalog"
)

// ftsCacheLimit bounds the terms and the query results one cache keeps.
const ftsCacheLimit = 512

// ftsStamp identifies one version of an FTS table's shadow tables.
type ftsStamp struct{ terms, docsize, content uint64 }

// ftsCache holds what queries derive from one version of an FTS table, so that
// ranking does not rescan the shadow tables for every matched document. A
// write moves the version, which leaves the old entry to be evicted.
type ftsCache struct {
	mu       sync.Mutex
	docLen   map[int64]int // nil until the first ranked query
	avgLen   float64
	postings map[ftsTermKey]ftsPostings
	results  map[ftsResultKey]ftsResult
}

// ftsCaches keeps the most recent table versions. Stamps are unique across
// databases, because every write takes a process-wide generation number.
var ftsCaches struct {
	sync.Mutex
	m map[ftsStamp]*ftsCache
}

const ftsCacheVersions = 8

func ftsCacheFor(stamp ftsStamp) *ftsCache {
	ftsCaches.Lock()
	defer ftsCaches.Unlock()
	if c := ftsCaches.m[stamp]; c != nil {
		return c
	}
	if ftsCaches.m == nil {
		ftsCaches.m = map[ftsStamp]*ftsCache{}
	}
	for old := range ftsCaches.m {
		if len(ftsCaches.m) < ftsCacheVersions {
			break
		}
		delete(ftsCaches.m, old)
	}
	c := &ftsCache{postings: map[ftsTermKey]ftsPostings{}, results: map[ftsResultKey]ftsResult{}}
	ftsCaches.m[stamp] = c
	return c
}

type ftsTermKey struct {
	term   string
	prefix bool
}

type ftsResultKey struct {
	query  string
	ranked bool
}

// ftsResult is shared between queries and must not be modified.
type ftsResult struct {
	ids    []int64
	scores []float64 // nil when unranked
}

// cache returns the cache for the current version of the table, or nil when
// results cannot be cached: rows are still staged, or the documents live in
// another table this cache cannot watch.
func (f *fts5Instance) cache() *ftsCache {
	if f.s == nil || f.vt.ModuleKV["content_table"] != "" {
		return nil
	}
	terms := f.s.Tables[catalog.Normalize(f.termsTable())]
	docsize := f.s.Tables[catalog.Normalize(f.docsizeTable())]
	if terms == nil || docsize == nil || len(terms.Pending) > 0 || len(docsize.Pending) > 0 {
		return nil
	}
	stamp := ftsStamp{terms: terms.Rows.gen, docsize: docsize.Rows.gen}
	if content := f.s.Tables[catalog.Normalize(f.contentTable())]; content != nil {
		if len(content.Pending) > 0 {
			return nil
		}
		stamp.content = content.Rows.gen
	}
	if stamp.terms == 0 || stamp.docsize == 0 {
		return nil // never written
	}
	return ftsCacheFor(stamp)
}

// docStats returns every document's token count and their mean.
func (f *fts5Instance) docStats(c *ftsCache) (map[int64]int, float64) {
	if c != nil {
		c.mu.Lock()
		defer c.mu.Unlock()
		if c.docLen != nil {
			return c.docLen, c.avgLen
		}
	}
	lengths := map[int64]int{}
	total := 0
	if data := f.s.Tables[catalog.Normalize(f.docsizeTable())]; data != nil {
		tbl := f.shadowSchema(f.docsizeTable())
		names := make([]string, len(f.vt.Columns))
		for j := range names {
			names[j] = "l" + strconv.Itoa(j)
		}
		pos := shadowColPos(tbl, names...)
		for i := range data.Rows.Len() {
			row := data.Rows.Ref(i)
			if row.Deleted != 0 {
				continue
			}
			n := 0
			for j, name := range names {
				v, _ := asInt(shadowValue(row, tbl, pos[j], name))
				n += int(v)
			}
			lengths[row.RowID] = n
			total += n
		}
	}
	avg := 1.0
	if len(lengths) > 0 && total > 0 {
		avg = float64(total) / float64(len(lengths))
	}
	if c != nil {
		c.docLen, c.avgLen = lengths, avg
	}
	return lengths, avg
}

// rank scores the matched documents with BM25, best (most negative) first.
func (f *fts5Instance) rank(node ftsNode, matches map[int64]struct{}, postings ftsPostings, nDocs int, c *ftsCache) ([]int64, []float64) {
	const k1, b = 1.2, 0.75
	lengths, avgLen := f.docStats(c)

	// Per query term: the posting lists carrying it and its inverse document
	// frequency, computed once rather than once per matched document.
	type term struct {
		lists []map[int64][]int
		idf   float64
	}
	var terms []term
	for _, t := range collectFTSTerms(node) {
		token := f.tok.QueryToken(t.term)
		var lists []map[int64][]int
		n := 0
		for key, docs := range postings {
			if key.term == token {
				lists = append(lists, docs)
				n += len(docs)
			}
		}
		idf := math.Log(1 + (float64(nDocs)-float64(n)+0.5)/(float64(n)+0.5))
		terms = append(terms, term{lists, idf})
	}

	type scored struct {
		id    int64
		score float64
	}
	out := make([]scored, 0, len(matches))
	for id := range matches {
		docLen := float64(max(lengths[id], 1))
		score := 0.0
		for _, t := range terms {
			freq := 0
			for _, docs := range t.lists {
				freq += len(docs[id])
			}
			if freq == 0 {
				continue
			}
			score += t.idf * (float64(freq) * (k1 + 1)) / (float64(freq) + k1*(1-b+b*docLen/avgLen))
		}
		out = append(out, scored{id, -score})
	}
	slices.SortFunc(out, func(a, z scored) int {
		switch {
		case a.score < z.score:
			return -1
		case a.score > z.score:
			return 1
		case a.id < z.id:
			return -1
		case a.id > z.id:
			return 1
		}
		return 0
	})
	ids := make([]int64, len(out))
	scores := make([]float64, len(out))
	for i, s := range out {
		ids[i], scores[i] = s.id, s.score
	}
	return ids, scores
}
