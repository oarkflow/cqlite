package cqlite

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"reflect"
	"slices"
	"sort"

	"github.com/oarkflow/cqlite/internal/catalog"
)

// Delta WAL records replace the old whole-state WAL fallback: a commit that
// cannot use the compact simple-plan encoding now writes only the catalog
// (when changed), pragmas, and the rows that actually changed, instead of
// every row of every table. Format:
//
//	0xB0 | byte flags | [catalogJSON len+bytes] | [pragmasJSON len+bytes] |
//	uvarint nextTx | uvarint tableCount |
//	{ name len+bytes, uvarint upserts { zigzag rowid, len+rowCodecV2 }*,
//	  uvarint deletes { zigzag rowid }* }* |
//	uvarint droppedCount { name len+bytes }*
//
// 0xB1 is the same layout plus one optional section, present when
// deltaFlagNextRowIDs is set, between the pragmas blob and nextTx:
//
//	uvarint count { name len+bytes, zigzag nextRowID }*
//
// NextRowID advances on almost every insert, so including it in the
// catalog comparison used to force a full catalog JSON blob (and two
// catalog marshals to detect the change) into every delta record. The
// catalog is now compared structurally, ignoring NextRowID, and a
// NextRowID-only change travels as the small section above. Records
// without that section keep the 0xB0 magic, so only records an older
// binary could not parse carry the new magic (it rejects them instead
// of misreading them).
const deltaWALMagic byte = 0xB0
const deltaWALMagicV2 byte = 0xB1

const (
	deltaFlagCatalog = 1 << iota
	deltaFlagPragmas
	deltaFlagNextRowIDs
)

func encodeDeltaWAL(before, after *persistedState) ([]byte, error) {
	data, _, err := encodeDeltaWALChanges(before, after)
	return data, err
}

type nextRowIDDelta struct {
	name string
	next int64
}

// catalogDelta reports whether the catalog changed in any way other than
// per-table NextRowID, and collects the NextRowID-only changes. It is a
// structural comparison: marshaling both catalogs to JSON just to compare
// them cost several allocations and kilobytes per commit.
func catalogDelta(before, after catalog.Catalog) (changed bool, nextRowIDs []nextRowIDDelta) {
	if len(before.Tables) != len(after.Tables) || len(before.Views) != len(after.Views) ||
		len(before.Triggers) != len(after.Triggers) || len(before.VirtualTables) != len(after.VirtualTables) {
		return true, nil
	}
	for name, at := range after.Tables {
		bt := before.Tables[name]
		if bt == nil {
			return true, nil
		}
		if bt == at {
			continue // shared table definition: NextRowID included
		}
		if !tableEqualExceptNextRowID(bt, at) {
			return true, nil
		}
		if bt.NextRowID != at.NextRowID {
			nextRowIDs = append(nextRowIDs, nextRowIDDelta{name: name, next: at.NextRowID})
		}
	}
	for name, av := range after.Views {
		bv := before.Views[name]
		if bv == nil || (bv != av && !viewEqual(bv, av)) {
			return true, nil
		}
	}
	for name, at := range after.Triggers {
		bt := before.Triggers[name]
		if bt == nil || (bt != at && !triggerEqual(bt, at)) {
			return true, nil
		}
	}
	for name, av := range after.VirtualTables {
		bv := before.VirtualTables[name]
		if bv == nil || (bv != av && !virtualTableEqual(bv, av)) {
			return true, nil
		}
	}
	sort.Slice(nextRowIDs, func(i, j int) bool { return nextRowIDs[i].name < nextRowIDs[j].name })
	return false, nextRowIDs
}

func stringSlicesEqual(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func columnsEqual(a, b []catalog.Column) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		ca, cb := &a[i], &b[i]
		if ca.ID != cb.ID || ca.Name != cb.Name || ca.Type != cb.Type ||
			ca.DeclType != cb.DeclType || ca.NotNull != cb.NotNull ||
			ca.PrimaryKey != cb.PrimaryKey || ca.Unique != cb.Unique ||
			ca.DefaultSQL != cb.DefaultSQL || ca.Check != cb.Check ||
			ca.Collation != cb.Collation || ca.Generated != cb.Generated ||
			ca.Stored != cb.Stored || ca.AutoIncrement != cb.AutoIncrement {
			return false
		}
		if !scalarValuesEqual(ca.Default, cb.Default) {
			return false
		}
		if (ca.References == nil) != (cb.References == nil) {
			return false
		}
		if ca.References != nil && !reflect.DeepEqual(ca.References, cb.References) {
			return false
		}
	}
	return true
}

func indexesEqual(a, b []catalog.Index) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		ia, ib := &a[i], &b[i]
		if ia.Name != ib.Name || ia.Unique != ib.Unique || ia.Expression != ib.Expression ||
			ia.Where != ib.Where || ia.Partial != ib.Partial || ia.SQL != ib.SQL ||
			!stringSlicesEqual(ia.Columns, ib.Columns) {
			return false
		}
	}
	return true
}

// tableEqualExceptNextRowID compares every persisted table field except
// NextRowID (carried separately) and the unexported-from-JSON PK cache.
func tableEqualExceptNextRowID(a, b *catalog.Table) bool {
	return a.Name == b.Name && a.SchemaVers == b.SchemaVers && a.Strict == b.Strict &&
		a.SQL == b.SQL && a.WithoutRowID == b.WithoutRowID &&
		columnsEqual(a.Columns, b.Columns) &&
		stringSlicesEqual(a.PrimaryKeyColumns, b.PrimaryKeyColumns) &&
		indexesEqual(a.Indexes, b.Indexes) &&
		stringSlicesEqual(a.Checks, b.Checks) &&
		reflect.DeepEqual(a.ForeignKeys, b.ForeignKeys)
}

func viewEqual(a, b *catalog.View) bool {
	return a.Name == b.Name && a.SQL == b.SQL && a.SelectSQL == b.SelectSQL &&
		a.SchemaVers == b.SchemaVers && columnsEqual(a.Columns, b.Columns)
}

func triggerEqual(a, b *catalog.Trigger) bool {
	return a.Name == b.Name && a.Table == b.Table && a.Timing == b.Timing &&
		a.Event == b.Event && a.ForEachRow == b.ForEachRow && a.WhenSQL == b.WhenSQL &&
		a.BodySQL == b.BodySQL && a.SQL == b.SQL && a.Temporary == b.Temporary &&
		stringSlicesEqual(a.UpdateOf, b.UpdateOf)
}

func virtualTableEqual(a, b *catalog.VirtualTable) bool {
	if a.Name != b.Name || a.Module != b.Module || a.Args != b.Args || a.SQL != b.SQL ||
		!stringSlicesEqual(a.Columns, b.Columns) || !stringSlicesEqual(a.Shadows, b.Shadows) ||
		len(a.ModuleKV) != len(b.ModuleKV) {
		return false
	}
	for k, v := range a.ModuleKV {
		if bv, ok := b.ModuleKV[k]; !ok || bv != v {
			return false
		}
	}
	return true
}

// encodeDeltaWALChanges also returns the write set (table -> changed
// rowids; nil set = dropped/whole table) so the commit path does not
// diff the state a second time.
func encodeDeltaWALChanges(before, after *persistedState) ([]byte, map[string]map[int64]bool, error) {
	if before == nil || after == nil {
		return nil, nil, errors.New("delta WAL requires before/after states")
	}
	after.materializePending()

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

	var flags byte
	var catalogJSON, pragmasJSON []byte
	catalogChanged, nextRowIDs := catalogDelta(before.Catalog, after.Catalog)
	if catalogChanged {
		flags |= deltaFlagCatalog
		nextRowIDs = nil // the catalog blob already carries NextRowID
		var err error
		catalogJSON, err = json.Marshal(after.Catalog)
		if err != nil {
			return nil, nil, err
		}
	} else if len(nextRowIDs) > 0 {
		flags |= deltaFlagNextRowIDs
	}
	if before.Pragmas != after.Pragmas {
		flags |= deltaFlagPragmas
		var err error
		pragmasJSON, err = json.Marshal(after.Pragmas)
		if err != nil {
			return nil, nil, err
		}
	}

	// Size the record once instead of growing a bytes.Buffer through the
	// catalog blob and every row.
	estimate := 32 + len(catalogJSON) + len(pragmasJSON)
	for _, d := range nextRowIDs {
		estimate += len(d.name) + 12
	}
	for _, td := range deltas {
		estimate += len(td.name) + 8 + len(td.deletes)*4
		schema := after.Catalog.Tables[td.name]
		for _, r := range td.upserts {
			size, err := encodedRowVersionSize(schema, r)
			if err != nil {
				return nil, nil, err
			}
			estimate += size + 2*binary.MaxVarintLen64
		}
	}
	buf := make([]byte, 0, estimate)
	if flags&deltaFlagNextRowIDs != 0 {
		buf = append(buf, deltaWALMagicV2, flags)
	} else {
		buf = append(buf, deltaWALMagic, flags)
	}
	appendBlob := func(b []byte) {
		buf = binary.AppendUvarint(buf, uint64(len(b)))
		buf = append(buf, b...)
	}
	if flags&deltaFlagCatalog != 0 {
		appendBlob(catalogJSON)
	}
	if flags&deltaFlagPragmas != 0 {
		appendBlob(pragmasJSON)
	}
	if flags&deltaFlagNextRowIDs != 0 {
		buf = binary.AppendUvarint(buf, uint64(len(nextRowIDs)))
		for _, d := range nextRowIDs {
			appendBlob([]byte(d.name))
			buf = binary.AppendVarint(buf, d.next)
		}
	}
	buf = binary.AppendUvarint(buf, after.NextTx)
	buf = binary.AppendUvarint(buf, uint64(len(deltas)))
	for _, td := range deltas {
		schema := after.Catalog.Tables[td.name]
		appendBlob([]byte(td.name))
		buf = binary.AppendUvarint(buf, uint64(len(td.upserts)))
		for _, r := range td.upserts {
			// Length prefix first (exact size, same errors), then the
			// row encoded straight into buf: no per-row allocation or
			// second copy through a scratch buffer.
			size, err := encodedRowVersionSize(schema, r)
			if err != nil {
				return nil, nil, err
			}
			buf = binary.AppendVarint(buf, r.RowID)
			buf = binary.AppendUvarint(buf, uint64(size))
			buf, err = appendRowVersion(buf, schema, r)
			if err != nil {
				return nil, nil, err
			}
		}
		buf = binary.AppendUvarint(buf, uint64(len(td.deletes)))
		for _, id := range td.deletes {
			buf = binary.AppendVarint(buf, id)
		}
	}
	buf = binary.AppendUvarint(buf, uint64(len(dropped)))
	for _, name := range dropped {
		appendBlob([]byte(name))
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
	return buf, changes, nil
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
			if pi := ci >> chunkPageShift; ci&chunkPageMask == 0 && before.pages[pi] == after.pages[pi] {
				ci += chunkPageMask // the whole page is shared, and stays unread
				continue
			}
			cb, ca := before.at(ci), after.at(ci)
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

func isDeltaWAL(data []byte) bool {
	return len(data) > 0 && (data[0] == deltaWALMagic || data[0] == deltaWALMagicV2)
}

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
	catalogChanged := flags&deltaFlagCatalog != 0
	// Tables this record redefines; the others keep their rows and indexes
	// as they are, so a schema change elsewhere does not read them.
	redefined := map[string]bool{}
	if catalogChanged {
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
		for name, table := range cat.Tables {
			old := state.Catalog.Tables[name]
			if old == nil || table == nil || !tableEqualExceptNextRowID(old, table) {
				redefined[name] = true
			}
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
	if flags&deltaFlagNextRowIDs != 0 {
		count, err := next()
		if err != nil {
			return err
		}
		for i := uint64(0); i < count; i++ {
			nameBlob, err := readBlob()
			if err != nil {
				return err
			}
			nextRowID, err := nextZ()
			if err != nil {
				return err
			}
			// Applied exactly (not max): the record is the after-state, and
			// the upserts below still bump it past any row they carry.
			if schema := state.Catalog.Tables[string(nameBlob)]; schema != nil {
				schema.NextRowID = nextRowID
			}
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
	var rebuild []string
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
		// With a valid runtime, positions never move: the rowid tree answers
		// lookups and each change is folded into the indexes. Anything else
		// rebuilds this table only.
		incremental := !redefined[name] && !data.deferRuntime && data.rowids != nil && data.indexes != nil
		if incremental {
			// addRuntime creates a missing index tree holding only the
			// upserted rows; readers would then trust it as complete.
			// Only fold incrementally when every runtime index exists.
			for _, idx := range runtimeIndexes(schema) {
				if len(idx.Columns) > 0 && data.indexes[idx.Name] == nil {
					incremental = false
					break
				}
			}
		}
		upserts, err := next()
		if err != nil {
			return err
		}
		var posByRowID map[int64]int
		if !incremental && upserts > 0 {
			posByRowID = make(map[int64]int, data.Rows.Len())
			for i, r := range data.Rows.All() {
				posByRowID[r.RowID] = i
			}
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
			row, err := decodeRowVersionLazy(schema, blob)
			if err != nil {
				return err
			}
			row.RowID = rowID
			pos, ok := 0, false
			if incremental {
				pos, ok = data.lookupRowID(rowID)
			} else {
				pos, ok = posByRowID[rowID]
			}
			var old rowVersion
			if ok {
				old = data.Rows.At(pos)
				data.Rows.Set(pos, row)
			} else {
				pos = data.Rows.Len()
				if posByRowID != nil {
					posByRowID[rowID] = pos
				}
				data.Rows.Append(row)
			}
			switch {
			case !incremental:
			case ok:
				if !data.reindexRows(schema, []rowBefore{{pos: pos, row: old}}) {
					data.rebuildRuntime(schema)
				}
			default:
				data.addRuntime(schema, pos)
			}
			if rowID >= schema.NextRowID {
				schema.NextRowID = rowID + 1
			}
		}
		deletes, err := next()
		if err != nil {
			return err
		}
		remove := make(map[int64]bool, deletes)
		for i := uint64(0); i < deletes; i++ {
			id, err := nextZ()
			if err != nil {
				return err
			}
			if !incremental {
				remove[id] = true
				continue
			}
			// Leave a deleted row behind, as a DELETE does: taking it out
			// would move every later row.
			pos, ok := data.lookupRowID(id)
			if !ok || pos >= data.Rows.Len() {
				continue
			}
			old := data.Rows.At(pos)
			if old.RowID != id || old.Deleted != 0 {
				continue
			}
			data.Rows.Mut(pos).Deleted = nextTx
			if !data.reindexRows(schema, []rowBefore{{pos: pos, row: old}}) {
				data.rebuildRuntime(schema)
			}
		}
		if len(remove) > 0 {
			kept := make([]rowVersion, 0, data.Rows.Len())
			for _, r := range data.Rows.All() {
				if !remove[r.RowID] {
					kept = append(kept, r)
				}
			}
			data.Rows = newRowStore(kept)
		}
		if !incremental {
			rebuild = append(rebuild, name)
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
	state.materializePending()
	for name := range redefined {
		if !slices.Contains(rebuild, name) {
			rebuild = append(rebuild, name)
		}
	}
	for _, name := range rebuild {
		if data := state.Tables[name]; data != nil {
			if schema := state.Catalog.Tables[name]; schema != nil {
				data.prepareIndexSidecar(schema) // before the rows are materialised
				if err := data.materializeLazy(schema); err != nil {
					return err
				}
				data.rebuildRuntime(schema)
			}
		}
	}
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
