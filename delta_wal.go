package cqlite

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"reflect"
	"sort"

	"github.com/oarkflow/cqlite/internal/catalog"
)

// Delta WAL records replace the old whole-state WAL fallback: a commit that
// cannot use the compact simple-plan encoding now writes only the catalog
// (when changed), pragmas, and the rows that actually changed, instead of
// every row of every table. Format:
//
//	0xB0 | uvarint flags | [catalogJSON len+bytes] | [pragmasJSON len+bytes] |
//	uvarint nextTx | uvarint tableCount |
//	{ name16, uvarint upserts { zigzag rowid, len+rowCodecV2 }*,
//	  uvarint deletes { zigzag rowid }* }* |
//	uvarint droppedCount { name16 }*
const deltaWALMagic byte = 0xB0

const (
	deltaFlagCatalog = 1 << iota
	deltaFlagPragmas
)

func encodeDeltaWAL(before, after *persistedState) ([]byte, error) {
	data, _, err := encodeDeltaWALChanges(before, after)
	return data, err
}

// encodeDeltaWALChanges also returns the write set (table -> changed
// rowids; nil set = dropped/whole table) so the commit path does not
// diff the state a second time.
func encodeDeltaWALChanges(before, after *persistedState) ([]byte, map[string]map[int64]bool, error) {
	if before == nil || after == nil {
		return nil, nil, errors.New("delta WAL requires before/after states")
	}
	after.materializePending()
	var buf bytes.Buffer
	buf.WriteByte(deltaWALMagic)
	var flags byte
	catalogJSON, err := json.Marshal(after.Catalog)
	if err != nil {
		return nil, nil, err
	}
	beforeCatalogJSON, _ := json.Marshal(before.Catalog)
	if !bytes.Equal(catalogJSON, beforeCatalogJSON) {
		flags |= deltaFlagCatalog
	}
	pragmasJSON, err := json.Marshal(after.Pragmas)
	if err != nil {
		return nil, nil, err
	}
	beforePragmasJSON, _ := json.Marshal(before.Pragmas)
	if !bytes.Equal(pragmasJSON, beforePragmasJSON) {
		flags |= deltaFlagPragmas
	}
	buf.WriteByte(flags)
	writeBlob := func(b []byte) {
		var tmp [binary.MaxVarintLen64]byte
		n := binary.PutUvarint(tmp[:], uint64(len(b)))
		buf.Write(tmp[:n])
		buf.Write(b)
	}
	if flags&deltaFlagCatalog != 0 {
		writeBlob(catalogJSON)
	}
	if flags&deltaFlagPragmas != 0 {
		writeBlob(pragmasJSON)
	}
	var tmp [binary.MaxVarintLen64]byte
	putU := func(v uint64) {
		n := binary.PutUvarint(tmp[:], v)
		buf.Write(tmp[:n])
	}
	putZ := func(v int64) {
		n := binary.PutVarint(tmp[:], v)
		buf.Write(tmp[:n])
	}
	putU(after.NextTx)

	type tableDelta struct {
		name    string
		upserts []rowVersion
		deletes []int64
	}
	var deltas []tableDelta
	var dropped []string
	for name := range before.Tables {
		if _, ok := after.Tables[name]; !ok {
			if _, inCatalog := after.Catalog.Tables[name]; !inCatalog {
				dropped = append(dropped, name)
			}
		}
	}
	for name, afterData := range after.Tables {
		schema := after.Catalog.Tables[name]
		if schema == nil || afterData == nil {
			continue
		}
		beforeData := before.Tables[name]
		// Materialize lazy sides so the diff is row-accurate.
		if beforeData != nil && (len(beforeData.lazyRecords) > 0 || beforeData.lazyPath != "") {
			_ = beforeData.materializeLazy(before.Catalog.Tables[name])
		}
		if len(afterData.lazyRecords) > 0 || afterData.lazyPath != "" {
			// Untouched lazy table: no row changes by construction.
			if beforeData != nil && beforeData.lazyPath == afterData.lazyPath && beforeData.Rows.Len() == afterData.Rows.Len() {
				continue
			}
			_ = afterData.materializeLazy(schema)
		}
		td := tableDelta{name: name}
		td.upserts, td.deletes = diffRowStores(storeOf(beforeData), &afterData.Rows)
		if len(td.upserts) > 0 || len(td.deletes) > 0 {
			sort.Slice(td.deletes, func(i, j int) bool { return td.deletes[i] < td.deletes[j] })
			deltas = append(deltas, td)
		}
	}
	sort.Slice(deltas, func(i, j int) bool { return deltas[i].name < deltas[j].name })
	sort.Strings(dropped)
	putU(uint64(len(deltas)))
	for _, td := range deltas {
		schema := after.Catalog.Tables[td.name]
		writeBlob([]byte(td.name))
		putU(uint64(len(td.upserts)))
		for _, r := range td.upserts {
			encoded, err := encodeRowVersion(schema, r)
			if err != nil {
				return nil, nil, err
			}
			putZ(r.RowID)
			writeBlob(encoded)
		}
		putU(uint64(len(td.deletes)))
		for _, id := range td.deletes {
			putZ(id)
		}
	}
	putU(uint64(len(dropped)))
	for _, name := range dropped {
		writeBlob([]byte(name))
	}
	changes := make(map[string]map[int64]bool, len(deltas)+len(dropped))
	for _, td := range deltas {
		ids := make(map[int64]bool, len(td.upserts)+len(td.deletes))
		for _, r := range td.upserts {
			ids[r.RowID] = true
		}
		for _, id := range td.deletes {
			ids[id] = true
		}
		changes[td.name] = ids
	}
	for _, name := range dropped {
		changes[name] = nil
	}
	return buf.Bytes(), changes, nil
}

func rowsEqual(a, b rowVersion) bool {
	if a.RowID != b.RowID || a.Created != b.Created || a.Deleted != b.Deleted {
		return false
	}
	ap, bp := a.positionedValues(), b.positionedValues()
	if len(ap) != len(bp) {
		return false
	}
	if len(ap) > 0 && &ap[0] == &bp[0] {
		return true // shared copy-on-write backing array: untouched row
	}
	for i := range ap {
		if !scalarValuesEqual(ap[i], bp[i]) {
			return false
		}
	}
	return true
}

func scalarValuesEqual(a, b any) bool {
	switch av := a.(type) {
	case nil:
		return b == nil
	case int64:
		bv, ok := b.(int64)
		return ok && av == bv
	case float64:
		bv, ok := b.(float64)
		return ok && av == bv
	case string:
		bv, ok := b.(string)
		return ok && av == bv
	case bool:
		bv, ok := b.(bool)
		return ok && av == bv
	case []byte:
		bv, ok := b.([]byte)
		return ok && bytes.Equal(av, bv)
	default:
		return reflect.DeepEqual(a, b)
	}
}

// diffRowStores is diffRows over two row stores. Chunks the stores still share
// are untouched by construction, so only chunks that were copied (or appended)
// are compared: the cost follows the changes, not the table.
func diffRowStores(before, after *rowStore) (upserts []rowVersion, deletes []int64) {
	if after.n >= before.n {
		aligned := true
	chunks:
		for ci := 0; ci<<rowChunkShift < before.n; ci++ {
			cb, ca := before.chunks[ci], after.chunks[ci]
			if cb == ca {
				continue
			}
			lim := before.n - ci<<rowChunkShift
			if lim > rowChunkSize {
				lim = rowChunkSize
			}
			cbRows, caRows := cb.get(), ca.get()
			for j := 0; j < lim; j++ {
				b, a := &cbRows[j], &caRows[j]
				if b.RowID != a.RowID {
					aligned = false
					break chunks
				}
				if b.Deleted == a.Deleted && b.Created == a.Created &&
					len(b.Pos) == len(a.Pos) && (len(b.Pos) == 0 || &b.Pos[0] == &a.Pos[0]) {
					continue
				}
				if !rowsEqual(*b, *a) {
					upserts = append(upserts, *a)
				}
			}
		}
		if aligned {
			for i := before.n; i < after.n; i++ {
				upserts = append(upserts, *after.Ref(i))
			}
			return upserts, nil
		}
	}
	return diffRowSeqs(rowSeq{st: before}, rowSeq{st: after})
}

// diffTableData diffs two tables' rows (staged rows included).
func diffTableData(before, after *tableData) ([]rowVersion, []int64) {
	var empty rowStore
	b, a := &empty, &empty
	if before != nil {
		b = &before.Rows
	}
	if after != nil {
		a = &after.Rows
	}
	if (before == nil || len(before.Pending) == 0) && (after == nil || len(after.Pending) == 0) {
		return diffRowStores(b, a)
	}
	var bs, as rowSeq
	bs.st, as.st = b, a
	if before != nil {
		bs.pend = before.Pending
	}
	if after != nil {
		as.pend = after.Pending
	}
	return diffRowSeqs(bs, as)
}

// rowSeq is a table's rows as one sequence: the row store followed by its
// staged inserts. It lets the diff read rows in place instead of copying the
// whole table into a slice.
type rowSeq struct {
	st   *rowStore
	pend []rowVersion
}

func (q rowSeq) Len() int { return q.st.n + len(q.pend) }

func (q rowSeq) At(i int) rowVersion {
	if i < q.st.n {
		return q.st.At(i)
	}
	return q.pend[i-q.st.n]
}

// diffRowSeqs returns upserted rows and deleted rowids between two row
// sequences. The common append/update-in-place shape is handled index-wise
// without building a hash map over the whole table; otherwise the map holds
// positions (8 bytes a row), not copies of the rows.
func diffRowSeqs(before, after rowSeq) (upserts []rowVersion, deletes []int64) {
	nb, na := before.Len(), after.Len()
	if na >= nb {
		prefixAligned := true
		for i := 0; i < nb; i++ {
			b, a := before.At(i), after.At(i)
			if b.RowID != a.RowID {
				prefixAligned = false
				break
			}
			// Untouched copy-on-write rows share the Pos backing array.
			if b.Deleted == a.Deleted && b.Created == a.Created &&
				len(b.Pos) == len(a.Pos) &&
				(len(b.Pos) == 0 || &b.Pos[0] == &a.Pos[0]) {
				continue
			}
			if !rowsEqual(b, a) {
				upserts = append(upserts, a)
			}
		}
		if prefixAligned {
			for i := nb; i < na; i++ {
				upserts = append(upserts, after.At(i))
			}
			return upserts, nil
		}
		upserts = nil
	}
	beforePos := make(map[int64]int, nb)
	for i := 0; i < nb; i++ {
		beforePos[before.At(i).RowID] = i
	}
	seen := make(map[int64]bool, na)
	for i := 0; i < na; i++ {
		r := after.At(i)
		seen[r.RowID] = true
		if pos, ok := beforePos[r.RowID]; !ok || !rowsEqual(before.At(pos), r) {
			upserts = append(upserts, r)
		}
	}
	for id := range beforePos {
		if !seen[id] {
			deletes = append(deletes, id)
		}
	}
	return upserts, deletes
}

func isDeltaWAL(data []byte) bool { return len(data) > 0 && data[0] == deltaWALMagic }

func applyDeltaWAL(state *persistedState, data []byte) error {
	rest := data[1:]
	next := func() (uint64, error) {
		v, n := binary.Uvarint(rest)
		if n <= 0 {
			return 0, errors.New("truncated delta WAL")
		}
		rest = rest[n:]
		return v, nil
	}
	nextZ := func() (int64, error) {
		v, n := binary.Varint(rest)
		if n <= 0 {
			return 0, errors.New("truncated delta WAL")
		}
		rest = rest[n:]
		return v, nil
	}
	readBlob := func() ([]byte, error) {
		n, err := next()
		if err != nil {
			return nil, err
		}
		if n > uint64(len(rest)) {
			return nil, errors.New("delta WAL blob too large")
		}
		b := rest[:n]
		rest = rest[n:]
		return b, nil
	}
	if len(rest) < 1 {
		return errors.New("truncated delta WAL")
	}
	flags := rest[0]
	rest = rest[1:]
	if flags&deltaFlagCatalog != 0 {
		blob, err := readBlob()
		if err != nil {
			return err
		}
		var cat catalog.Catalog
		if err := json.Unmarshal(blob, &cat); err != nil {
			return err
		}
		if cat.Tables == nil {
			cat.Tables = make(map[string]*catalog.Table)
		}
		state.Catalog = cat
	}
	if flags&deltaFlagPragmas != 0 {
		blob, err := readBlob()
		if err != nil {
			return err
		}
		if err := json.Unmarshal(blob, &state.Pragmas); err != nil {
			return err
		}
	}
	nextTx, err := next()
	if err != nil {
		return err
	}
	state.NextTx = nextTx
	if state.Tables == nil {
		state.Tables = make(map[string]*tableData)
	}
	// Ensure every catalog table has a data entry.
	for name := range state.Catalog.Tables {
		if state.Tables[name] == nil {
			state.Tables[name] = &tableData{}
		}
	}
	tableCount, err := next()
	if err != nil {
		return err
	}
	for t := uint64(0); t < tableCount; t++ {
		nameBlob, err := readBlob()
		if err != nil {
			return err
		}
		name := string(nameBlob)
		schema := state.Catalog.Tables[name]
		if schema == nil {
			return errors.New("delta WAL references unknown table " + name)
		}
		data := state.Tables[name]
		if len(data.lazyRecords) > 0 || data.lazyPath != "" {
			if err := data.materializeLazy(schema); err != nil {
				return err
			}
		}
		upserts, err := next()
		if err != nil {
			return err
		}
		posByRowID := make(map[int64]int, data.Rows.Len())
		for i, r := range data.Rows.All() {
			posByRowID[r.RowID] = i
		}
		for i := uint64(0); i < upserts; i++ {
			rowID, err := nextZ()
			if err != nil {
				return err
			}
			blob, err := readBlob()
			if err != nil {
				return err
			}
			row, err := decodeRowVersion(schema, blob)
			if err != nil {
				return err
			}
			row.RowID = rowID
			if pos, ok := posByRowID[rowID]; ok {
				data.Rows.Set(pos, row)
			} else {
				posByRowID[rowID] = data.Rows.Len()
				data.Rows.Append(row)
			}
			if rowID >= schema.NextRowID {
				schema.NextRowID = rowID + 1
			}
		}
		deletes, err := next()
		if err != nil {
			return err
		}
		if deletes > 0 {
			remove := make(map[int64]bool, deletes)
			for i := uint64(0); i < deletes; i++ {
				id, err := nextZ()
				if err != nil {
					return err
				}
				remove[id] = true
			}
			kept := make([]rowVersion, 0, data.Rows.Len())
			for _, r := range data.Rows.All() {
				if !remove[r.RowID] {
					kept = append(kept, r)
				}
			}
			data.Rows = newRowStore(kept)
		}
	}
	dropped, err := next()
	if err != nil {
		return err
	}
	for i := uint64(0); i < dropped; i++ {
		nameBlob, err := readBlob()
		if err != nil {
			return err
		}
		delete(state.Tables, string(nameBlob))
	}
	state.rebuildRuntime()
	return nil
}

// deepCloneState snapshots a state for diffing. Rows are shared
// copy-on-write: clone() marks both sides rowsShared, and every mutation
// path copies the row slice and the touched row's values first, so the
// snapshot cannot be mutated through the live state.
func deepCloneState(s persistedState) persistedState {
	return s.clone()
}

// rowsOf returns a table's row store, or an empty one for nil.
func storeOf(td *tableData) *rowStore {
	if td == nil {
		return &rowStore{}
	}
	return &td.Rows
}
