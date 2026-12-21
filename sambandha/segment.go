package sambandha

import (
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"sort"
)

// Binary CSR adjacency segment: magic, node count, then for each node
// (sorted): id, degree, sorted target ids — all uvarint encoded.
// Compact writes it; SegmentNeighbors reads it via mmap (unix) or
// file read (other platforms) without loading the whole database.
const segMagic = "SAMBSEG1"

func writeCSRSegment(path string, adj map[int64][]int64) (int, error) {
	ids := make([]int64, 0, len(adj))
	for id := range adj {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	var buf []byte
	buf = append(buf, segMagic...)
	buf = binary.AppendUvarint(buf, uint64(len(ids)))
	for _, id := range ids {
		targets := append([]int64{}, adj[id]...)
		sort.Slice(targets, func(i, j int) bool { return targets[i] < targets[j] })
		buf = binary.AppendUvarint(buf, uint64(id))
		buf = binary.AppendUvarint(buf, uint64(len(targets)))
		prev := int64(0)
		for _, t := range targets {
			buf = binary.AppendUvarint(buf, uint64(t-prev)) // delta encoded
			prev = t
		}
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return 0, err
	}
	return len(buf), os.WriteFile(path, buf, 0o644)
}

func parseCSRSegment(data []byte) (map[int64][]int64, error) {
	if len(data) < len(segMagic) || string(data[:len(segMagic)]) != segMagic {
		return nil, fmt.Errorf("bad segment magic")
	}
	rest := data[len(segMagic):]
	next := func() (uint64, error) {
		v, n := binary.Uvarint(rest)
		if n <= 0 {
			return 0, fmt.Errorf("corrupt segment")
		}
		rest = rest[n:]
		return v, nil
	}
	count, err := next()
	if err != nil {
		return nil, err
	}
	adj := map[int64][]int64{}
	for i := uint64(0); i < count; i++ {
		id, err := next()
		if err != nil {
			return nil, err
		}
		deg, err := next()
		if err != nil {
			return nil, err
		}
		var targets []int64
		prev := int64(0)
		for j := uint64(0); j < deg; j++ {
			dv, err := next()
			if err != nil {
				return nil, err
			}
			prev += int64(dv)
			targets = append(targets, prev)
		}
		adj[int64(id)] = targets
	}
	return adj, nil
}

// SegmentNeighbors returns adjacency targets for node id from a
// compacted segment file, memory-mapped where supported.
func SegmentNeighbors(segmentPath string, id int64) ([]int64, error) {
	data, unmap, err := mapFile(segmentPath)
	if err != nil {
		return nil, err
	}
	defer unmap()
	adj, err := parseCSRSegment(data)
	if err != nil {
		return nil, err
	}
	return adj[id], nil
}
