// Package erasure implements Reed-Solomon erasure coding over GF(256)
// with zero external dependencies.
//
// Encode splits data into k data shards and computes m parity shards, all
// of equal size. Any k of the k+m shards suffice to Reconstruct the
// original data; missing shards are passed as nil.
//
// The original length is stored internally: Encode prefixes the data with
// an 8-byte big-endian length header before splitting and zero-padding to
// a multiple of k, so Reconstruct can return the exact original bytes
// without the caller tracking the length separately. Shard size is
// ceil((8+len(data))/k).
//
// The encoding matrix is systematic (the first k shards are the data
// itself, padded) and derived from a Vandermonde matrix over GF(256)
// with polynomial 0x11d, which guarantees any k rows are invertible.
package erasure

import (
	"encoding/binary"
	"errors"
	"fmt"
	"runtime"
	"sync"
)

var (
	ErrInvalidParams = errors.New("erasure: invalid k/m parameters")
	ErrTooFewShards  = errors.New("erasure: fewer than k shards present")
	ErrShardSize     = errors.New("erasure: shards have mismatched or zero size")
	ErrCorruptData   = errors.New("erasure: reconstructed length header is corrupt")
	ErrShardCount    = errors.New("erasure: shard count does not equal k+m")
)

// --- GF(256) arithmetic, polynomial x^8+x^4+x^3+x^2+1 (0x11d) ---

var (
	gfExp [512]byte
	gfLog [256]byte
	// gfMul is a full multiplication table: gfMul[a][b] = a*b in GF(256).
	// 64 KiB, fits in L2, makes the inner encode loop a single lookup.
	gfMul [256][256]byte
	gfInv [256]byte
)

func init() {
	x := 1
	for i := 0; i < 255; i++ {
		gfExp[i] = byte(x)
		gfLog[byte(x)] = byte(i)
		x <<= 1
		if x&0x100 != 0 {
			x ^= 0x11d
		}
	}
	for i := 255; i < 512; i++ {
		gfExp[i] = gfExp[i-255]
	}
	for a := 0; a < 256; a++ {
		for b := 0; b < 256; b++ {
			if a == 0 || b == 0 {
				gfMul[a][b] = 0
			} else {
				gfMul[a][b] = gfExp[int(gfLog[a])+int(gfLog[b])]
			}
		}
	}
	gfInv[0] = 0
	for a := 1; a < 256; a++ {
		gfInv[a] = gfExp[255-int(gfLog[a])]
	}
}

func gfDiv(a, b byte) byte {
	if a == 0 {
		return 0
	}
	if b == 0 {
		panic("erasure: division by zero in GF(256)")
	}
	return gfExp[int(gfLog[a])-int(gfLog[b])+255]
}

func gfPow(a byte, p int) byte {
	if p == 0 {
		return 1
	}
	if a == 0 {
		return 0
	}
	return gfExp[(int(gfLog[a])*p)%255]
}

// --- Matrix machinery ---

type matrixKey struct{ k, m int }

var matrixCache sync.Map  // matrixKey -> [][]byte encoding matrix (k+m rows x k cols)
var inverseCache sync.Map // string -> [][]byte inverse of selected rows

// encodingMatrix returns the systematic (k+m)xk encoding matrix: the top
// k rows are the identity, the bottom m rows produce parity.
func encodingMatrix(k, m int) [][]byte {
	key := matrixKey{k, m}
	if v, ok := matrixCache.Load(key); ok {
		return v.([][]byte)
	}
	n := k + m
	// Vandermonde: row r = [1, r, r^2, ..., r^(k-1)] with distinct r.
	vand := make([][]byte, n)
	for r := 0; r < n; r++ {
		vand[r] = make([]byte, k)
		for c := 0; c < k; c++ {
			vand[r][c] = gfPow(byte(r), c)
		}
	}
	// Systematic form: multiply by inverse of the top kxk block.
	topInv := invertMatrix(vand[:k], k)
	enc := make([][]byte, n)
	for r := 0; r < n; r++ {
		enc[r] = make([]byte, k)
		for c := 0; c < k; c++ {
			var acc byte
			for j := 0; j < k; j++ {
				acc ^= gfMul[vand[r][j]][topInv[j][c]]
			}
			enc[r][c] = acc
		}
	}
	actual, _ := matrixCache.LoadOrStore(key, enc)
	return actual.([][]byte)
}

// invertMatrix inverts a kxk matrix over GF(256) via Gauss-Jordan.
// The input is not modified.
func invertMatrix(mat [][]byte, k int) [][]byte {
	// Augment with identity.
	aug := make([][]byte, k)
	for i := 0; i < k; i++ {
		aug[i] = make([]byte, 2*k)
		copy(aug[i], mat[i])
		aug[i][k+i] = 1
	}
	for col := 0; col < k; col++ {
		// Pivot: find a row at or below col with a nonzero entry.
		pivot := -1
		for r := col; r < k; r++ {
			if aug[r][col] != 0 {
				pivot = r
				break
			}
		}
		if pivot < 0 {
			panic("erasure: singular matrix (bug: Vandermonde rows must be invertible)")
		}
		aug[col], aug[pivot] = aug[pivot], aug[col]
		// Normalize pivot row.
		if v := aug[col][col]; v != 1 {
			inv := gfInv[v]
			row := aug[col]
			mulRow := &gfMul[inv]
			for j := col; j < 2*k; j++ {
				row[j] = mulRow[row[j]]
			}
		}
		// Eliminate other rows.
		for r := 0; r < k; r++ {
			if r == col {
				continue
			}
			factor := aug[r][col]
			if factor == 0 {
				continue
			}
			mulRow := &gfMul[factor]
			dst, src := aug[r], aug[col]
			for j := col; j < 2*k; j++ {
				dst[j] ^= mulRow[src[j]]
			}
		}
	}
	inv := make([][]byte, k)
	for i := 0; i < k; i++ {
		inv[i] = aug[i][k:]
	}
	return inv
}

// inverseFor returns the inverse of the encoding-matrix rows at idx
// (len(idx) must be k), cached by (k, m, idx).
func inverseFor(enc [][]byte, idx []int, k, m int) [][]byte {
	keyBytes := make([]byte, 0, 4+len(idx))
	keyBytes = append(keyBytes, byte(k), byte(m))
	for _, i := range idx {
		keyBytes = append(keyBytes, byte(i))
	}
	key := string(keyBytes)
	if v, ok := inverseCache.Load(key); ok {
		return v.([][]byte)
	}
	rows := make([][]byte, k)
	for i, r := range idx {
		rows[i] = enc[r]
	}
	inv := invertMatrix(rows, k)
	actual, _ := inverseCache.LoadOrStore(key, inv)
	return actual.([][]byte)
}

func validateParams(k, m int) error {
	if k < 1 || m < 0 || k+m > 255 {
		return fmt.Errorf("%w: k=%d m=%d (need k>=1, m>=0, k+m<=255)", ErrInvalidParams, k, m)
	}
	return nil
}

// Encode splits data into k data shards and m parity shards, all the same
// size. The returned shards are freshly allocated and do not alias data.
func Encode(data []byte, k, m int) ([][]byte, error) {
	if err := validateParams(k, m); err != nil {
		return nil, err
	}
	total := 8 + len(data)
	shardSize := (total + k - 1) / k
	shards := make([][]byte, k+m)
	for i := range shards {
		shards[i] = make([]byte, shardSize)
	}
	// Lay out [8-byte length][data][zero pad] across the k data shards.
	var hdr [8]byte
	binary.BigEndian.PutUint64(hdr[:], uint64(len(data)))
	pos := 0
	write := func(b []byte) {
		for len(b) > 0 {
			shard := pos / shardSize
			off := pos % shardSize
			n := copy(shards[shard][off:], b)
			b = b[n:]
			pos += n
		}
	}
	write(hdr[:])
	write(data)

	if m > 0 {
		enc := encodingMatrix(k, m)
		computeParity(shards, enc, k, m, shardSize)
	}
	return shards, nil
}

// computeParity fills shards[k:k+m] from shards[:k] using enc rows k..k+m-1.
func computeParity(shards [][]byte, enc [][]byte, k, m, shardSize int) {
	parallelRanges(shardSize, func(start, end int) {
		for p := 0; p < m; p++ {
			row := enc[k+p]
			dst := shards[k+p][start:end]
			for d := 0; d < k; d++ {
				coeff := row[d]
				if coeff == 0 {
					continue
				}
				src := shards[d][start:end]
				if coeff == 1 {
					xorInto(dst, src)
				} else {
					mulAddInto(dst, src, coeff)
				}
			}
		}
	})
}

// Reconstruct recovers the original data from shards, where nil entries
// are missing. Any k of the k+m shards suffice. Input shards are not
// modified.
func Reconstruct(shards [][]byte, k, m int) ([]byte, error) {
	if err := validateParams(k, m); err != nil {
		return nil, err
	}
	if len(shards) != k+m {
		return nil, fmt.Errorf("%w: got %d, want %d", ErrShardCount, len(shards), k+m)
	}
	shardSize := -1
	present := make([]int, 0, k+m)
	for i, s := range shards {
		if s == nil {
			continue
		}
		if shardSize < 0 {
			shardSize = len(s)
		} else if len(s) != shardSize {
			return nil, ErrShardSize
		}
		present = append(present, i)
	}
	if len(present) < k {
		return nil, fmt.Errorf("%w: %d present, need %d", ErrTooFewShards, len(present), k)
	}
	if shardSize <= 0 {
		return nil, ErrShardSize
	}

	// Recover the k data shards.
	dataShards := make([][]byte, k)
	missing := []int{}
	for i := 0; i < k; i++ {
		if shards[i] != nil {
			dataShards[i] = shards[i]
		} else {
			missing = append(missing, i)
		}
	}
	if len(missing) > 0 {
		enc := encodingMatrix(k, m)
		idx := present[:k]
		inv := inverseFor(enc, idx, k, m)
		for _, mi := range missing {
			dataShards[mi] = make([]byte, shardSize)
		}
		parallelRanges(shardSize, func(start, end int) {
			for _, mi := range missing {
				row := inv[mi]
				dst := dataShards[mi][start:end]
				for j := 0; j < k; j++ {
					coeff := row[j]
					if coeff == 0 {
						continue
					}
					src := shards[idx[j]][start:end]
					if coeff == 1 {
						xorInto(dst, src)
					} else {
						mulAddInto(dst, src, coeff)
					}
				}
			}
		})
	}

	// Read the embedded length header (it may span shards when
	// shardSize < 8) and copy the payload out directly, with no
	// intermediate joined buffer.
	if k*shardSize < 8 {
		return nil, ErrCorruptData
	}
	var hdr [8]byte
	for i := 0; i < 8; i++ {
		hdr[i] = dataShards[i/shardSize][i%shardSize]
	}
	origLen := binary.BigEndian.Uint64(hdr[:])
	if origLen > uint64(k*shardSize-8) {
		return nil, ErrCorruptData
	}
	out := make([]byte, origLen)
	pos := 8
	written := 0
	for written < int(origLen) {
		shard := dataShards[pos/shardSize]
		n := copy(out[written:], shard[pos%shardSize:])
		written += n
		pos += n
	}
	return out, nil
}

// Verify reports whether all present shards are consistent with each
// other. It returns false if fewer than k shards are present, sizes
// mismatch, or any present shard disagrees with the data reconstructed
// from the others. Note Verify cannot detect corruption when exactly k
// shards are present and one of them is corrupt in a way that still
// yields a plausible length header — with redundancy present (more than
// k shards) corruption is detected.
func Verify(shards [][]byte, k, m int) bool {
	if validateParams(k, m) != nil || len(shards) != k+m {
		return false
	}
	present := 0
	shardSize := -1
	for _, s := range shards {
		if s == nil {
			continue
		}
		if shardSize < 0 {
			shardSize = len(s)
		} else if len(s) != shardSize {
			return false
		}
		present++
	}
	if present < k || shardSize <= 0 {
		return false
	}
	// Fast path: all data shards present — recompute parity into scratch
	// and compare, without reconstructing/re-encoding the whole object.
	allData := true
	for i := 0; i < k; i++ {
		if shards[i] == nil {
			allData = false
			break
		}
	}
	if allData && m > 0 {
		scratch := make([][]byte, k+m)
		copy(scratch, shards[:k])
		anyParity := false
		for p := 0; p < m; p++ {
			scratch[k+p] = make([]byte, shardSize)
			if shards[k+p] != nil {
				anyParity = true
			}
		}
		if anyParity {
			computeParity(scratch, encodingMatrix(k, m), k, m, shardSize)
			for p := 0; p < m; p++ {
				if shards[k+p] == nil {
					continue
				}
				for j := range shards[k+p] {
					if shards[k+p][j] != scratch[k+p][j] {
						return false
					}
				}
			}
			return true
		}
	}
	data, err := Reconstruct(shards, k, m)
	if err != nil {
		return false
	}
	reEncoded, err := Encode(data, k, m)
	if err != nil || len(reEncoded[0]) != shardSize {
		return false
	}
	for i, s := range shards {
		if s == nil {
			continue
		}
		want := reEncoded[i]
		for j := range s {
			if s[j] != want[j] {
				return false
			}
		}
	}
	return true
}

// --- Hot loops ---

func xorInto(dst, src []byte) {
	n := len(dst)
	i := 0
	for ; i+8 <= n; i += 8 {
		v := binary.LittleEndian.Uint64(dst[i:]) ^ binary.LittleEndian.Uint64(src[i:])
		binary.LittleEndian.PutUint64(dst[i:], v)
	}
	for ; i < n; i++ {
		dst[i] ^= src[i]
	}
}

func mulAddInto(dst, src []byte, coeff byte) {
	table := &gfMul[coeff]
	// Bounds-check hint: dst and src have equal length.
	_ = dst[len(src)-1]
	for i, b := range src {
		dst[i] ^= table[b]
	}
}

// parallelRanges runs fn over disjoint [start,end) ranges of [0,n),
// using multiple goroutines for large shards.
func parallelRanges(n int, fn func(start, end int)) {
	const minParallel = 64 << 10 // 64 KiB per shard
	workers := runtime.GOMAXPROCS(0)
	if n < minParallel || workers <= 1 {
		fn(0, n)
		return
	}
	if workers > 16 {
		workers = 16
	}
	chunk := (n + workers - 1) / workers
	var wg sync.WaitGroup
	for start := 0; start < n; start += chunk {
		end := start + chunk
		if end > n {
			end = n
		}
		wg.Add(1)
		go func(s, e int) {
			defer wg.Done()
			fn(s, e)
		}(start, end)
	}
	wg.Wait()
}
