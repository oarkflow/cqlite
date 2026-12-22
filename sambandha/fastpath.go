package sambandha

import (
	"math"
	"slices"
	"strings"
)

// aggColumns resolves each aggregate item to its function and scaled column
// (nil column = COUNT(*)). ok is false for anything the columns cannot
// answer exactly: non-aggregate items, aggregate expressions, nested paths.
type aggColumn struct {
	fn  string
	col []int64
}

func aggColumns(idx *index, rootKind *Kind, items []selectItem) ([]aggColumn, bool) {
	out := make([]aggColumn, len(items))
	for i, it := range items {
		if it.Agg == nil {
			continue
		}
		call, isCall := it.Agg.(aggCall)
		if !isCall {
			return nil, false
		}
		out[i].fn = call.Fn
		if !call.Star && call.Path != nil {
			if len(call.Path.Parts) != 1 {
				return nil, false
			}
			col := idx.scaled[rootKind.Name+"."+call.Path.Parts[0]]
			if col == nil {
				return nil, false
			}
			out[i].col = col
		}
	}
	return out, true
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
	aggCols, ok := aggColumns(idx, rootKind, items)
	if !ok {
		return nil, false
	}
	n := len(items)
	slab := make([]int64, 4*n)
	sums, counts := slab[:n:n], slab[n:2*n:2*n]
	mins, maxs := slab[2*n:3*n:3*n], slab[3*n:]
	hasMM := make([]bool, n)
	ids := idx.idsOf(roots)
	// SUM(x), AVG(x), MIN(x), MAX(x) all read the same column: scan each
	// distinct column once.
	// distinct columns among few items: linear scan beats a map
	type colEntry struct {
		col *int64
		st  colStat
	}
	var stats []colEntry
	for i, ac := range aggCols {
		col := ac.col
		if col == nil {
			counts[i] = int64(len(roots)) // COUNT(*)
			continue
		}
		if len(col) == 0 {
			return nil, false
		}
		var st colStat
		seen := false
		for _, e := range stats {
			if e.col == &col[0] {
				st, seen = e.st, true
				break
			}
		}
		if !seen {
			var ok bool
			if st, ok = scanColumn(col, ids); !ok {
				return nil, false
			}
			stats = append(stats, colEntry{&col[0], st})
		}
		sums[i], counts[i], mins[i], maxs[i], hasMM[i] = st.sum, int64(len(roots)), st.min, st.max, true
	}
	row := map[string]any{}
	if needRoots {
		row["__roots"] = roots
	}
	for i, it := range items {
		switch aggCols[i].fn {
		case "COUNT":
			row[itemKey(it)] = counts[i]
		case "SUM":
			row[itemKey(it)] = scaledDecimal(sums[i])
		case "AVG":
			if counts[i] > 0 {
				row[itemKey(it)] = scaledAvgDecimal(sums[i], counts[i])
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
// to the general exact path. rootsMode is for HAVING: 1 keeps only a
// representative member and the group count (COUNT(*)/path predicates),
// 2 keeps every member node in one slab.
func (d *DB) groupRowsColumnar(roots []*Node, items []selectItem, groupBy []pathExpr, rootsMode int) ([]map[string]any, bool) {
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
	if len(items) > 64 {
		return nil, false // mmMask width; general path
	}
	aggCols, ok := aggColumns(idx, rootKind, items)
	if !ok {
		return nil, false
	}
	nItems := len(items)
	// target node id -> group index+1 in a scratch array owned by the
	// index (the database lock makes this single-user); touched ids are
	// zeroed on exit. Groups live in struct-of-arrays form (labels, one
	// flat stats slab, masks) instead of a struct per group: a group
	// costs its stats and label, not a 200-byte accumulator.
	if len(idx.slot) < len(labelCol) {
		idx.slot = make([]int32, len(labelCol))
	}
	slot := idx.slot
	// Presize modestly: group count is unknown and usually far below the
	// root count, so a large hint trades many bytes for a few growth allocs.
	capHint := len(roots)
	if capHint > 128 {
		capHint = 128
	}
	groups := make(map[string]int32, capHint)
	touched := make([]int64, 0, capHint)
	defer func() {
		for _, g := range touched {
			slot[g] = 0
		}
	}()
	keys := make([]string, 0, capHint)
	labels := make([]any, 0, capHint)
	stats := make([]int64, 0, capHint*4*nItems) // per group [sums|counts|mins|maxs]
	mmMasks := make([]uint64, 0, capHint)
	var nRoots []int32
	var reps []*Node
	if rootsMode > 0 {
		nRoots = make([]int32, 0, capHint)
		reps = make([]*Node, 0, capHint)
	}
	ids := idx.idsOf(roots) // contiguous ids: no pointer chase per row unless HAVING needs the nodes
	for ri, id := range ids {
		if id >= int64(len(linkCol)) {
			return nil, false
		}
		gid := linkCol[id]
		if gid <= 0 || gid >= int64(len(slot)) {
			return nil, false // no target: general path
		}
		gi := slot[gid] - 1
		if gi < 0 {
			if labelCol[gid] == nil {
				return nil, false
			}
			label := render(labelCol[gid])
			key := sprintVal(label)
			var exists bool
			if gi, exists = groups[key]; !exists {
				gi = int32(len(keys))
				groups[key] = gi
				keys = append(keys, key)
				labels = append(labels, label)
				if len(stats)+4*nItems > cap(stats) {
					grown := make([]int64, len(stats), max(2*cap(stats), len(stats)+4*nItems))
					copy(grown, stats)
					stats = grown
				}
				stats = stats[:len(stats)+4*nItems]
				mmMasks = append(mmMasks, 0)
				if rootsMode > 0 {
					nRoots = append(nRoots, 0)
					reps = append(reps, nil)
				}
			}
			slot[gid] = gi + 1
			touched = append(touched, gid)
		}
		if rootsMode > 0 {
			nRoots[gi]++
			if reps[gi] == nil {
				reps[gi] = roots[ri]
			}
		}
		st := stats[int(gi)*4*nItems : int(gi)*4*nItems+4*nItems]
		mask := mmMasks[gi]
		for i, ac := range aggCols {
			if ac.fn == "" {
				continue
			}
			if ac.col == nil {
				st[nItems+i]++
				continue
			}
			v := ac.col[id]
			sum, ok := addScaled(st[i], v)
			if !ok {
				return nil, false // missing, not exactly scalable, or the sum would overflow: general path
			}
			st[i] = sum
			st[nItems+i]++
			if mask&(1<<uint(i)) == 0 || v < st[2*nItems+i] {
				st[2*nItems+i] = v
			}
			if mask&(1<<uint(i)) == 0 || v > st[3*nItems+i] {
				st[3*nItems+i] = v
			}
			mask |= 1 << uint(i)
		}
		mmMasks[gi] = mask
	}
	var groupRoots [][]*Node
	if rootsMode == 2 {
		// One slab for every group's member nodes, filled in a second pass
		// over the ids, instead of a growing slice per group.
		slab := make([]*Node, len(roots))
		groupRoots = make([][]*Node, len(keys))
		off := 0
		for gi := range keys {
			groupRoots[gi] = slab[off : off+int(nRoots[gi]) : off+int(nRoots[gi])]
			off += int(nRoots[gi])
		}
		fill := make([]int32, len(keys))
		for ri, id := range ids {
			gi := slot[linkCol[id]] - 1
			groupRoots[gi][fill[gi]] = roots[ri]
			fill[gi]++
		}
	}
	order := make([]int32, len(keys))
	for i := range order {
		order[i] = int32(i)
	}
	slices.SortFunc(order, func(a, b int32) int { return strings.Compare(keys[a], keys[b]) })
	groupKey := gp[len(gp)-1]
	rows := make([]map[string]any, 0, len(order))
	for _, gi := range order {
		row := make(map[string]any, nItems+2)
		row[groupKey] = labels[gi]
		switch rootsMode {
		case 1:
			row["__rep"] = reps[gi]
			row["__count"] = int64(nRoots[gi])
		case 2:
			row["__roots"] = groupRoots[gi]
		}
		st := stats[int(gi)*4*nItems : int(gi)*4*nItems+4*nItems]
		for i, it := range items {
			if it.Agg == nil {
				continue
			}
			switch aggCols[i].fn {
			case "COUNT":
				row[itemKey(it)] = st[nItems+i]
			case "SUM":
				row[itemKey(it)] = scaledDecimal(st[i])
			case "AVG":
				if st[nItems+i] > 0 {
					row[itemKey(it)] = scaledAvgDecimal(st[i], st[nItems+i])
				}
			case "MIN":
				if mmMasks[gi]&(1<<uint(i)) != 0 {
					row[itemKey(it)] = scaledDecimal(st[2*nItems+i])
				}
			case "MAX":
				if mmMasks[gi]&(1<<uint(i)) != 0 {
					row[itemKey(it)] = scaledDecimal(st[3*nItems+i])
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
			// Reverse path: see revName for when a per-segment map is used.
			var nextKind *Kind
			visit := func(from int64) {
				if from < int64(len(idx.stamp)) && idx.stamp[from] != gen {
					idx.stamp[from] = gen
					next = append(next, from)
				}
			}
			if rn := d.reverseBySegment(idx, seg); rn != nil {
				nextKind = rn.kind
				for _, id := range current {
					for _, from := range rn.byTarget[id] {
						visit(from)
					}
				}
			} else {
				match := reverseMatcher{seg: seg}
				for _, id := range current {
					for _, rev := range idx.reverse[id] {
						if !match.match(rev.Kind, rev.Role) {
							continue
						}
						if nextKind == nil {
							nextKind = d.st.Kinds[rev.Kind]
						}
						visit(rev.From)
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
