package btree

import (
	"fmt"
	"slices"
	"testing"
)

func TestViewScanReverseMirrorsViewScan(t *testing.T) {
	tr := NewWithOrder(8)
	key := func(i int) []byte { return fmt.Appendf(nil, "k%05d", i) }
	for i := range 3000 {
		tr.Put(key(i*2), key(i))
	}
	for i := 500; i < 900; i++ {
		tr.Delete(key(i * 2))
	}
	bounds := [][]byte{nil, key(0), key(1), key(998), key(1000), key(1801), key(5998), key(9999)}
	for _, lo := range bounds {
		for _, hi := range bounds {
			var up, down []string
			tr.ViewScan(lo, hi, func(k, _ []byte) bool { up = append(up, string(k)); return true })
			tr.ViewScanReverse(lo, hi, func(k, _ []byte) bool { down = append(down, string(k)); return true })
			slices.Reverse(down)
			if !slices.Equal(up, down) {
				t.Fatalf("[%q,%q): %d forward, %d reverse", lo, hi, len(up), len(down))
			}
		}
	}
}
