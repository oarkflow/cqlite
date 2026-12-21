package sambandha

import (
	"fmt"
	"math"
	"math/big"
	"sort"
)

// aggColumns resolves each aggregate item to its function and scaled column
// (nil column = COUNT(*)). ok is false for anything the columns cannot
// answer exactly: non-aggregate items, aggregate expressions, nested paths.
func aggColumns(idx *index, rootKind *Kind, items []selectItem) (fns []string, cols [][]int64, ok bool) {
	fns = make([]string, len(items))
	cols = make([][]int64, len(items))
	for i, it := range items {
		if it.Agg == nil {
			continue
		}
		call, isCall := it.Agg.(aggCall)
		if !isCall {
			return nil, nil, false
		}
		fns[i] = call.Fn
		if !call.Star && call.Path != nil {
			if len(call.Path.Parts) != 1 {
				return nil, nil, false
			}
			col := idx.scaled[rootKind.Name+"."+call.Path.Parts[0]]
			if col == nil {
				return nil, nil, false
			}
			cols[i] = col
		}
	}
	return fns, cols, true
}

// idsOf returns the node ids of roots. When roots is the index's whole-kind
// list (no WHERE) it returns the index's contiguous id slice, so aggregates
// stream ids and columns instead of chasing a pointer per node.
func (idx *index) idsOf(roots []*Node) []int64 {
	if len(roots) == 0 {
		return nil
	}
	kind := roots[0].Kind
	if all, ok := idx.nodes[kind]; ok && len(all) == len(roots) && &all[0] == &roots[0] {
		return idx.byType[kind]
	}
	ids := make([]int64, len(roots))
	for i, r := range roots {
		ids[i] = r.ID
	}
	return ids
}

// colStat is SUM/MIN/MAX of one scaled column over a set of ids.
type colStat struct {
	sum, min, max int64
}

// scanColumn computes a column's stats in one pass; ok is false when any value
// is missing/not scalable or the sum overflows.
func scanColumn(col []int64, ids []int64) (st colStat, ok bool) {
	if len(ids) == 0 {
		return st, false
	}
	var sum int64
	mn, mx := int64(math.MaxInt64), int64(math.MinInt64)
	for _, id := range ids {
		if id >= int64(len(col)) {
			return st, false
		}
		v := col[id]
		if v == scaledMissing {
			return st, false
		}
		s := sum + v
		if (v > 0 && s < sum) || (v < 0 && s > sum) { // wrapped around
			return st, false
		}
		sum = s
		if v < mn {
			mn = v
		}
		if v > mx {
			mx = v
		}
	}
	return colStat{sum, mn, mx}, true
}

// addScaled folds one scaled value into a running aggregate, reporting false
// when the value is missing or the sum would overflow int64.
func addScaled(sum, v int64) (int64, bool) {
	if v == scaledMissing {
		return 0, false
	}
	if (v > 0 && sum > math.MaxInt64-v) || (v < 0 && sum < math.MinInt64-v) {
		return 0, false
	}
	return sum + v, true
}

// aggregateColumnar answers an ungrouped aggregate query (every select item an
// aggregate over a root field) with one pass over the scaled columns.
func (d *DB) aggregateColumnar(roots []*Node, items []selectItem, needRoots bool) ([]map[string]any, bool) {
	if len(roots) == 0 || len(items) == 0 {
		return nil, false
	}
	for _, it := range items {
		if it.Agg == nil {
			return nil, false
		}
	}
	rootKind := d.st.Kinds[roots[0].Kind]
	if rootKind == nil {
		return nil, false
	}
	idx := d.indexLocked()
	idx.ensureCols(d)
	fns, cols, ok := aggColumns(idx, rootKind, items)
	if !ok {
		return nil, false
	}
	n := len(items)
	sums, counts := make([]int64, n), make([]int64, n)
	mins, maxs := make([]int64, n), make([]int64, n)
	hasMM := make([]bool, n)
	ids := idx.idsOf(roots)
	// SUM(x), AVG(x), MIN(x), MAX(x) all read the same column: scan each
	// distinct column once.
	stats := map[*int64]colStat{}
	for i, col := range cols {
		if col == nil {
			counts[i] = int64(len(roots)) // COUNT(*)
			continue
		}
		if len(col) == 0 {
			return nil, false
		}
		st, seen := stats[&col[0]]
		if !seen {
			var ok bool
			if st, ok = scanColumn(col, ids); !ok {
				return nil, false
			}
			stats[&col[0]] = st
		}
		sums[i], counts[i], mins[i], maxs[i], hasMM[i] = st.sum, int64(len(roots)), st.min, st.max, true
	}
	row := map[string]any{}
	if needRoots {
		row["__roots"] = roots
	}
	for i, it := range items {
		switch fns[i] {
		case "COUNT":
			row[itemKey(it)] = counts[i]
		case "SUM":
			row[itemKey(it)] = scaledDecimal(sums[i])
		case "AVG":
			if counts[i] > 0 {
				row[itemKey(it)] = ratDecimal(big.NewRat(sums[i], counts[i]*1000000))
			}
		case "MIN":
			if hasMM[i] {
				row[itemKey(it)] = scaledDecimal(mins[i])
			}
		case "MAX":
			if hasMM[i] {
				row[itemKey(it)] = scaledDecimal(maxs[i])
			}
		}
	}
	return []map[string]any{row}, true
}

// Columnar group-by: group path role.field, aggregates over root
// fields. One pass over the roots using link/column slices indexed by node
// ID: no map lookups per row. Groups are keyed by the grouped field's VALUE
// (two different targets with the same name are one group, as in SQL). Any
// case the columns cannot represent exactly (array roles, roots with no
// target, missing or out-of-range aggregate values, int64 overflow) is left
// to the general exact path. needRoots keeps each group's member nodes (only
// HAVING needs them).
func (d *DB) groupRowsColumnar(roots []*Node, items []selectItem, groupBy []pathExpr, needRoots bool) ([]map[string]any, bool) {
	if len(groupBy) != 1 || len(roots) == 0 {
		return nil, false
	}
	gp := groupBy[0].Parts
	if len(gp) != 2 {
		return nil, false
	}
	rootKind := d.st.Kinds[roots[0].Kind]
	if rootKind == nil {
		return nil, false
	}
	roleField := rootKind.field(gp[0])
	if roleField == nil || !roleField.Link || roleField.Array {
		return nil, false
	}
	idx := d.indexLocked()
	idx.ensureCols(d)
	linkCol := idx.link1[rootKind.Name+"."+roleField.Name]
	labelCol := idx.cols[roleField.Type+"."+gp[1]]
	if linkCol == nil || labelCol == nil {
		return nil, false
	}
	fns, cols, ok := aggColumns(idx, rootKind, items)
	if !ok {
		return nil, false
	}
	type acc struct {
		label  any
		sums   []int64
		counts []int64
		mins   []int64
		maxs   []int64
		hasMM  []bool
		roots  []*Node
	}
	nItems := len(items)
	// one slab per group instead of six slices: fewer allocations
	newAcc := func(label any) *acc {
		slab := make([]int64, 4*nItems)
		return &acc{label: label,
			sums: slab[:nItems:nItems], counts: slab[nItems : 2*nItems : 2*nItems],
			mins: slab[2*nItems : 3*nItems : 3*nItems], maxs: slab[3*nItems:],
			hasMM: make([]bool, nItems)}
	}
	groups := map[string]*acc{}
	// target node id -> group number (1-based) in a scratch array owned by the
	// index (the database lock makes this single-user); touched ids are zeroed on exit
	if len(idx.slot) < len(labelCol) {
		idx.slot = make([]int32, len(labelCol))
	}
	slot := idx.slot
	var accs []*acc
	var touched []int64
	defer func() {
		for _, g := range touched {
			slot[g] = 0
		}
	}()
	var order []string
	ids := idx.idsOf(roots) // contiguous ids: no pointer chase per row unless HAVING needs the nodes
	for ri, id := range ids {
		if id >= int64(len(linkCol)) {
			return nil, false
		}
		gid := linkCol[id]
		if gid <= 0 || gid >= int64(len(slot)) {
			return nil, false // no target: general path
		}
		var a *acc
		if s := slot[gid]; s != 0 {
			a = accs[s-1]
		} else {
			if labelCol[gid] == nil {
				return nil, false
			}
			label := render(labelCol[gid])
			key := fmt.Sprint(label)
			var exists bool
			if a, exists = groups[key]; !exists {
				a = newAcc(label)
				groups[key] = a
				order = append(order, key)
			}
			accs = append(accs, a)
			slot[gid] = int32(len(accs))
			touched = append(touched, gid)
		}
		if needRoots {
			a.roots = append(a.roots, roots[ri])
		}
		for i, col := range cols {
			if fns[i] == "" {
				continue
			}
			if col == nil {
				a.counts[i]++
				continue
			}
			v := col[id]
			sum, ok := addScaled(a.sums[i], v)
			if !ok {
				return nil, false // missing, not exactly scalable, or the sum would overflow: general path
			}
			a.sums[i] = sum
			a.counts[i]++
			if !a.hasMM[i] || v < a.mins[i] {
				a.mins[i] = v
			}
			if !a.hasMM[i] || v > a.maxs[i] {
				a.maxs[i] = v
			}
			a.hasMM[i] = true
		}
	}
	sort.Strings(order) // keys are the printed labels, as in the general path
	groupKey := gp[len(gp)-1]
	rows := make([]map[string]any, 0, len(order))
	for _, key := range order {
		a := groups[key]
		row := map[string]any{groupKey: a.label}
		if needRoots {
			row["__roots"] = a.roots
		}
		for i, it := range items {
			if it.Agg == nil {
				continue
			}
			switch fns[i] {
			case "COUNT":
				row[itemKey(it)] = a.counts[i]
			case "SUM":
				row[itemKey(it)] = scaledDecimal(a.sums[i])
			case "AVG":
				if a.counts[i] > 0 {
					// exact: sum/count/1e6 as a rational, not truncated integer division
					row[itemKey(it)] = ratDecimal(big.NewRat(a.sums[i], a.counts[i]*1000000))
				}
			case "MIN":
				if a.hasMM[i] {
					row[itemKey(it)] = scaledDecimal(a.mins[i])
				}
			case "MAX":
				if a.hasMM[i] {
					row[itemKey(it)] = scaledDecimal(a.maxs[i])
				}
			}
		}
		rows = append(rows, row)
	}
	return rows, true
}

// Set-at-a-time path traversal for DISTINCT single-path queries:
// visited-stamp arrays instead of per-node slice allocation.
func (d *DB) traverseDistinct(roots []*Node, rootKind *Kind, parts []string) ([]any, bool) {
	if len(parts) == 0 || rootKind == nil {
		return nil, false
	}
	idx := d.indexLocked()
	idx.ensureCols(d)
	if int64(len(idx.stamp)) <= idx.maxID {
		idx.stamp = make([]int32, idx.maxID+1024)
	}
	current := make([]int64, 0, len(roots))
	for _, n := range roots {
		current = append(current, n.ID)
	}
	curKind := rootKind
	for si, seg := range parts {
		last := si == len(parts)-1
		if f := curKind.field(seg); f != nil && !f.Link {
			if !last {
				return nil, false
			}
			col := idx.cols[curKind.Name+"."+f.Name]
			if col == nil {
				return nil, false
			}
			seen := map[any]bool{}
			var out []any
			for _, id := range current {
				if id < int64(len(col)) {
					v := render(col[id])
					if v != nil && !seen[v] {
						seen[v] = true
						out = append(out, v)
					}
				}
			}
			return out, true
		}
		idx.stampGen++
		gen := idx.stampGen
		var next []int64
		if f := curKind.field(seg); f != nil && f.Link {
			if !f.Array {
				// single-target link via column slice
				col := idx.link1[curKind.Name+"."+f.Name]
				if col == nil {
					return nil, false
				}
				for _, id := range current {
					if id < int64(len(col)) {
						t := col[id]
						if t != 0 && t < int64(len(idx.stamp)) && idx.stamp[t] != gen {
							idx.stamp[t] = gen
							next = append(next, t)
						}
					}
				}
			} else {
				for _, id := range current {
					n := d.st.Nodes[id]
					if n == nil {
						continue
					}
					for _, t := range n.Links[f.Name] {
						if t < int64(len(idx.stamp)) && idx.stamp[t] != gen {
							idx.stamp[t] = gen
							next = append(next, t)
						}
					}
				}
			}
			nk, err := d.kind(f.Type)
			if err != nil {
				return nil, false
			}
			curKind = nk
		} else {
			// reverse path via name-keyed adjacency index (cached)
			if idx.revName == nil {
				idx.revName = map[string]map[int64][]int64{}
			}
			byTarget, cached := idx.revName[seg]
			var nextKind *Kind
			if !cached {
				byTarget = map[int64][]int64{}
				for target, revs := range idx.reverse {
					for _, rev := range revs {
						if reverseNameMatches(seg, rev.Kind, rev.Role) {
							byTarget[target] = append(byTarget[target], rev.From)
							nextKind = d.st.Kinds[rev.Kind]
						}
					}
				}
				idx.revName[seg] = byTarget
				if idx.revKind == nil {
					idx.revKind = map[string]*Kind{}
				}
				idx.revKind[seg] = nextKind
			} else {
				nextKind = idx.revKind[seg]
			}
			for _, id := range current {
				for _, from := range byTarget[id] {
					if from < int64(len(idx.stamp)) && idx.stamp[from] != gen {
						idx.stamp[from] = gen
						next = append(next, from)
					}
				}
			}
			if nextKind == nil {
				return []any{}, true
			}
			curKind = nextKind
		}
		current = next
		if last {
			// path ends at nodes: distinct ids rendered as node refs
			var out []any
			for _, id := range current {
				out = append(out, render(d.st.Nodes[id]))
			}
			return out, true
		}
	}
	return nil, false
}
