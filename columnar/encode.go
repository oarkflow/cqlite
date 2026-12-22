package columnar

import (
	"fmt"
	"math"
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

// packedAt extracts the i-th bit-packed value (Int offset, Text id, Bool bit)
// without decoding the column into a slice.
func (c *chunk) packedAt(i int) uint64 {
	w := uint(c.Width)
	if w == 0 {
		return 0
	}
	bit := uint(i) * w
	word, off := bit>>6, bit&63
	v := c.Data[word] >> off
	if off+w > 64 {
		v |= c.Data[word+1] << (64 - off)
	}
	if w == 64 {
		return v
	}
	return v & (uint64(1)<<w - 1)
}

func (c *chunk) intAt(i int) int64   { return int64(c.packedAt(i) + uint64(c.Base)) }
func (c *chunk) textAt(i int) string { return c.Dict[c.packedAt(i)] }
func (c *chunk) boolAt(i int) bool   { return c.packedAt(i) == 1 }

// valueAt boxes one cell; used only where the output itself is []any.
func (c *chunk) valueAt(i int) any {
	if c.isNull(i) {
		return nil
	}
	switch c.Type {
	case Int:
		return c.intAt(i)
	case Float:
		return c.Flt[i]
	case Text:
		return c.textAt(i)
	}
	return c.boolAt(i)
}

func bitsFor(max uint64) uint8 { return uint8(bits.Len64(max)) }

// packer writes bit-packed values into a fresh Data slice.
type packer struct {
	data  []uint64
	width uint8
}

func newPacker(n int, width uint8) packer {
	if width == 0 {
		return packer{width: 0}
	}
	return packer{data: make([]uint64, (n*int(width)+63)/64), width: width}
}

func (p *packer) set(i int, v uint64) {
	if p.width == 0 {
		return
	}
	bit := uint(i) * uint(p.width)
	word, off := bit>>6, bit&63
	p.data[word] |= v << off
	if off+uint(p.width) > 64 {
		p.data[word+1] |= v >> (64 - off)
	}
}

// buildGroup seals rows into a group. Rows are expected to be coerced to the
// column types (see EncodeGroup); values that coerce cleanly (an int in an
// INTEGER column) are accepted, anything else panics loudly rather than
// silently storing a wrong value. It allocates no per-row intermediates:
// each column is packed straight from the rows in two passes.
func buildGroup(cols []Column, rows [][]any) *rowGroup {
	b := newColBufs(cols)
	b.grow(len(rows))
	for _, r := range rows {
		if err := b.appendRow(r); err != nil {
			panic(err)
		}
	}
	return b.build(true)
}

// ---- typed column buffers ----
//
// Rows waiting to be sealed live as one typed slice per column, not as
// [][]any: appending a row boxes nothing, and sealing packs straight from
// the typed slices. The same buffers back Table's tail and GroupBuilder.

type colBuf struct {
	i     []int64
	f     []float64
	s     []string
	b     []bool
	nulls []uint64 // nil until the first NULL; may be shorter than ceil(n/64)
	nullN int
}

func (cb *colBuf) isNull(i int) bool {
	return cb.nulls != nil && i>>6 < len(cb.nulls) && cb.nulls[i>>6]&(1<<(uint(i)&63)) != 0
}

type colBufs struct {
	cols []Column
	bufs []colBuf
	n    int
	// coercion scratch, reused across rows of one appendRow call sequence
	ci    []int64
	cf    []float64
	cs    []string
	cb    []bool
	cnull []bool
}

func newColBufs(cols []Column) *colBufs {
	return &colBufs{
		cols:  cols,
		bufs:  make([]colBuf, len(cols)),
		ci:    make([]int64, len(cols)),
		cf:    make([]float64, len(cols)),
		cs:    make([]string, len(cols)),
		cb:    make([]bool, len(cols)),
		cnull: make([]bool, len(cols)),
	}
}

// grow presizes the typed slices for up to n more rows.
func (b *colBufs) grow(n int) {
	if n <= 0 {
		return
	}
	for ci, col := range b.cols {
		cb := &b.bufs[ci]
		switch col.Type {
		case Int:
			cb.i = growSlice(cb.i, b.n+n)
		case Float:
			cb.f = growSlice(cb.f, b.n+n)
		case Text:
			cb.s = growSlice(cb.s, b.n+n)
		case Bool:
			cb.b = growSlice(cb.b, b.n+n)
		}
	}
}

func growSlice[T any](s []T, want int) []T {
	// Only presize for a large jump; small growth is left to append's
	// doubling so one-row-at-a-time Append stays amortised, not O(n^2).
	if cap(s) >= want || want <= cap(s)+cap(s)/2 {
		return s
	}
	ns := make([]T, len(s), want)
	copy(ns, s)
	return ns
}

func coerceErr(typ Type, v any) error {
	return fmt.Errorf("columnar: %v (%T) does not fit a %s column", v, v, typ)
}

// appendRow coerces and appends one row. The whole row is coerced into
// scratch first, so a bad value leaves the buffers untouched. The returned
// error names the column, matching Table.Append's long-standing message.
func (b *colBufs) appendRow(r []any) error {
	if len(r) != len(b.cols) {
		return fmt.Errorf("columnar: row has %d values for %d columns", len(r), len(b.cols))
	}
	for ci, col := range b.cols {
		v := r[ci]
		b.cnull[ci] = v == nil
		if v == nil {
			b.ci[ci], b.cf[ci], b.cs[ci], b.cb[ci] = 0, 0, "", false
			continue
		}
		switch col.Type {
		case Int:
			switch x := v.(type) {
			case int64:
				b.ci[ci] = x
			case int:
				b.ci[ci] = int64(x)
			case int32:
				b.ci[ci] = int64(x)
			case bool:
				if x {
					b.ci[ci] = 1
				} else {
					b.ci[ci] = 0
				}
			case float64:
				if x != math.Trunc(x) {
					return fmt.Errorf("column %s: %w", col.Name, coerceErr(col.Type, v))
				}
				b.ci[ci] = int64(x)
			default:
				return fmt.Errorf("column %s: %w", col.Name, coerceErr(col.Type, v))
			}
		case Float:
			switch x := v.(type) {
			case float64:
				b.cf[ci] = x
			case int64:
				b.cf[ci] = float64(x)
			case int:
				b.cf[ci] = float64(x)
			default:
				return fmt.Errorf("column %s: %w", col.Name, coerceErr(col.Type, v))
			}
		case Text:
			s, ok := v.(string)
			if !ok {
				return fmt.Errorf("column %s: %w", col.Name, coerceErr(col.Type, v))
			}
			b.cs[ci] = s
		case Bool:
			switch x := v.(type) {
			case bool:
				b.cb[ci] = x
			case int64:
				b.cb[ci] = x != 0
			default:
				return fmt.Errorf("column %s: %w", col.Name, coerceErr(col.Type, v))
			}
		}
	}
	for ci, col := range b.cols {
		cb := &b.bufs[ci]
		if b.cnull[ci] {
			cb.nullN++
			word := b.n >> 6
			for len(cb.nulls) <= word {
				cb.nulls = append(cb.nulls, 0)
			}
			cb.nulls[word] |= 1 << (uint(b.n) & 63)
		}
		switch col.Type {
		case Int:
			cb.i = append(cb.i, b.ci[ci])
		case Float:
			cb.f = append(cb.f, b.cf[ci])
		case Text:
			cb.s = append(cb.s, b.cs[ci])
		case Bool:
			cb.b = append(cb.b, b.cb[ci])
		}
	}
	b.n++
	return nil
}

// build seals the buffered rows into a row group. With consume set the
// buffers reset for reuse (float and NULL slices are handed to the group
// rather than copied); without it the buffers keep their rows and the group
// is an independent snapshot.
func (b *colBufs) build(consume bool) *rowGroup {
	n := b.n
	g := &rowGroup{N: n, Chunks: make([]*chunk, len(b.cols))}
	for ci, col := range b.cols {
		cb := &b.bufs[ci]
		c := &chunk{Type: col.Type, N: n, NullN: cb.nullN}
		if cb.nullN > 0 {
			words := (n + 63) / 64
			if consume {
				for len(cb.nulls) < words {
					cb.nulls = append(cb.nulls, 0)
				}
				c.Nulls = cb.nulls[:words]
				cb.nulls = nil
			} else {
				c.Nulls = make([]uint64, words)
				copy(c.Nulls, cb.nulls)
			}
		}
		switch col.Type {
		case Int:
			for i := 0; i < n; i++ {
				if cb.isNull(i) {
					continue
				}
				v := cb.i[i]
				if !c.HasRange {
					c.MinI, c.MaxI, c.HasRange = v, v, true
				} else {
					c.MinI, c.MaxI = min(c.MinI, v), max(c.MaxI, v)
				}
			}
			c.Base = c.MinI
			c.Width = bitsFor(uint64(c.MaxI) - uint64(c.MinI))
			p := newPacker(n, c.Width)
			for i := 0; i < n; i++ {
				if !cb.isNull(i) {
					p.set(i, uint64(cb.i[i])-uint64(c.Base))
				}
			}
			c.Data = p.data
		case Float:
			for i := 0; i < n; i++ {
				if cb.isNull(i) {
					continue
				}
				v := cb.f[i]
				if !c.HasRange {
					c.MinF, c.MaxF, c.HasRange = v, v, true
				} else {
					c.MinF, c.MaxF = min(c.MinF, v), max(c.MaxF, v)
				}
			}
			if consume {
				c.Flt = cb.f[:n]
				cb.f = nil
			} else {
				c.Flt = append([]float64(nil), cb.f[:n]...)
			}
		case Text:
			ids := make(map[string]uint64, min(n, 1024))
			for i := 0; i < n; i++ {
				if cb.isNull(i) {
					continue
				}
				s := cb.s[i]
				if _, ok := ids[s]; !ok {
					ids[s] = uint64(len(c.Dict))
					c.Dict = append(c.Dict, s)
				}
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
			p := newPacker(n, c.Width)
			for i := 0; i < n; i++ {
				if !cb.isNull(i) {
					p.set(i, ids[cb.s[i]])
				}
			}
			c.Data = p.data
		case Bool:
			c.HasRange = cb.nullN < n
			c.Width = 1
			p := newPacker(n, 1)
			for i := 0; i < n; i++ {
				if !cb.isNull(i) && cb.b[i] {
					p.set(i, 1)
				}
			}
			c.Data = p.data
		}
		g.Chunks[ci] = c
	}
	if consume {
		for ci := range b.bufs {
			cb := &b.bufs[ci]
			cb.i = cb.i[:0]
			clear(cb.s)
			cb.s = cb.s[:0]
			cb.b = cb.b[:0]
			cb.nulls = nil
			cb.nullN = 0
		}
		b.n = 0
	}
	return g
}

// restore puts a sealed group's rows back into the buffers. It is the error
// path for a failed persist: sealing consumed the buffers, and the rows
// must not be lost when the write fails.
func (b *colBufs) restore(g *rowGroup) {
	b.n = g.N
	for ci, c := range g.Chunks {
		cb := &b.bufs[ci]
		cb.nullN = c.NullN
		cb.nulls = c.Nulls
		switch c.Type {
		case Int:
			cb.i = growSlice(cb.i[:0], g.N)[:g.N]
			for i := 0; i < g.N; i++ {
				cb.i[i] = c.intAt(i)
			}
		case Float:
			cb.f = c.Flt
		case Text:
			cb.s = growSlice(cb.s[:0], g.N)[:g.N]
			for i := 0; i < g.N; i++ {
				if !c.isNull(i) {
					cb.s[i] = c.textAt(i)
				}
			}
		case Bool:
			cb.b = growSlice(cb.b[:0], g.N)[:g.N]
			for i := 0; i < g.N; i++ {
				cb.b[i] = c.boolAt(i)
			}
		}
	}
}
