package vector

//go:noescape
func dotBlocks(a, b *float32, blocks int, sums *[16]float32)

// dot32 returns the inner product of a and b, which have equal length.
func dot32(a, b []float32) float32 {
	b = b[:len(a)]
	var s float32
	i := 0
	if blocks := len(a) / 16; blocks > 0 {
		var sums [16]float32
		dotBlocks(&a[0], &b[0], blocks, &sums)
		for j := 0; j < 16; j += 4 {
			s += (sums[j] + sums[j+1]) + (sums[j+2] + sums[j+3])
		}
		i = blocks * 16
	}
	for ; i < len(a); i++ {
		s += a[i] * b[i]
	}
	return s
}
