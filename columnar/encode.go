package columnar

import (
	"math/bits"
)

// chunk is one column of one row group, encoded.
type chunk struct {
	Type     Type
	N        int
	Nulls    []uint64 // bit set = NULL; nil when there are none
	NullN    int
	HasRange bool
	MinI     int64
	MaxI     int64
	MinF     float64
	MaxF     float64
	MinS     string
	MaxS     string

	Base  int64    // Int: offsets are relative to it
	Width uint8    // bits per packed value (Int offsets, Text ids)
	Data  []uint64 // packed values (Int, Text ids, Bool bits)
	Flt   []float64
	Dict  []string
}

type rowGroup struct {
	N      int
	Chunks []*chunk
}

func (c *chunk) size() int {
	return len(c.Data)*8 + len(c.Flt)*8 + len(c.Nulls)*8 + len(c.Dict)*16
}

func (c *chunk) isNull(i int) bool { return c.Nulls != nil && c.Nulls[i>>6]&(1<<(uint(i)&63)) != 0 }

func pack(vals []uint64, width uint8) []uint64 {
	if width == 0 {
		return nil
	}
	out := make([]uint64, (len(vals)*int(width)+63)/64)
	for i, v := range vals {
		bit := i * int(width)
		w, off := bit>>6, uint(bit&63)
		out[w] |= v << off
		if off+uint(width) > 64 {
			out[w+1] |= v >> (64 - off)
		}
	}
	return out
}

func unpack(data []uint64, n int, width uint8, dst []uint64) []uint64 {
	if cap(dst) < n {
		dst = make([]uint64, n)
	}
	dst = dst[:n]
	if width == 0 {
		for i := range dst {
			dst[i] = 0
		}
		return dst
	}
	mask := uint64(1)<<width - 1
	if width == 64 {
		mask = ^uint64(0)
	}
	for i := 0; i < n; i++ {
		bit := i * int(width)
		w, off := bit>>6, uint(bit&63)
		v := data[w] >> off
		if off+uint(width) > 64 {
			v |= data[w+1] << (64 - off)
		}
		dst[i] = v & mask
	}
	return dst
}

func bitsFor(max uint64) uint8 { return uint8(bits.Len64(max)) }

func buildGroup(cols []Column, rows [][]any) *rowGroup {
	g := &rowGroup{N: len(rows), Chunks: make([]*chunk, len(cols))}
	for ci, col := range cols {
		c := &chunk{Type: col.Type, N: len(rows)}
		for i, r := range rows {
			if r[ci] == nil {
				if c.Nulls == nil {
					c.Nulls = make([]uint64, (len(rows)+63)/64)
				}
				c.Nulls[i>>6] |= 1 << (uint(i) & 63)
				c.NullN++
			}
		}
		switch col.Type {
		case Int:
			vals := make([]int64, len(rows))
			for i, r := range rows {
				if r[ci] == nil {
					continue
				}
				v := r[ci].(int64)
				vals[i] = v
				if !c.HasRange {
					c.MinI, c.MaxI, c.HasRange = v, v, true
				} else {
					c.MinI, c.MaxI = min(c.MinI, v), max(c.MaxI, v)
				}
			}
			c.Base = c.MinI
			span := uint64(c.MaxI) - uint64(c.MinI)
			c.Width = bitsFor(span)
			off := make([]uint64, len(rows))
			for i, r := range rows {
				if r[ci] != nil {
					off[i] = uint64(vals[i]) - uint64(c.Base)
				}
			}
			c.Data = pack(off, c.Width)
		case Float:
			c.Flt = make([]float64, len(rows))
			for i, r := range rows {
				if r[ci] == nil {
					continue
				}
				v := r[ci].(float64)
				c.Flt[i] = v
				if !c.HasRange {
					c.MinF, c.MaxF, c.HasRange = v, v, true
				} else {
					c.MinF, c.MaxF = min(c.MinF, v), max(c.MaxF, v)
				}
			}
		case Text:
			ids := map[string]uint64{}
			vals := make([]uint64, len(rows))
			for i, r := range rows {
				if r[ci] == nil {
					continue
				}
				s := r[ci].(string)
				id, ok := ids[s]
				if !ok {
					id = uint64(len(c.Dict))
					ids[s] = id
					c.Dict = append(c.Dict, s)
				}
				vals[i] = id
				if !c.HasRange {
					c.MinS, c.MaxS, c.HasRange = s, s, true
				} else {
					if s < c.MinS {
						c.MinS = s
					}
					if s > c.MaxS {
						c.MaxS = s
					}
				}
			}
			c.Width = bitsFor(uint64(max(len(c.Dict)-1, 0)))
			c.Data = pack(vals, c.Width)
		case Bool:
			vals := make([]uint64, len(rows))
			for i, r := range rows {
				if r[ci] == nil {
					continue
				}
				if r[ci].(bool) {
					vals[i] = 1
				}
				if !c.HasRange {
					c.HasRange = true
				}
			}
			c.Width = 1
			c.Data = pack(vals, 1)
		}
		g.Chunks[ci] = c
	}
	return g
}

// decoded column vectors
func (c *chunk) ints(buf []uint64) []int64 {
	u := unpack(c.Data, c.N, c.Width, buf)
	out := make([]int64, c.N)
	for i, v := range u {
		out[i] = int64(v + uint64(c.Base))
	}
	return out
}

func (c *chunk) ids(buf []uint64) []uint64 { return unpack(c.Data, c.N, c.Width, buf) }
