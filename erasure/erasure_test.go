package erasure

import (
	"bytes"
	"math/rand"
	"testing"
)

func randBytes(rng *rand.Rand, n int) []byte {
	b := make([]byte, n)
	rng.Read(b)
	return b
}

// Every combination of m losses (and fewer) for small k/m must reconstruct.
func TestEveryLossCombination(t *testing.T) {
	rng := rand.New(rand.NewSource(42))
	for _, tc := range []struct{ k, m, size int }{
		{1, 1, 100}, {2, 2, 333}, {4, 3, 1000}, {5, 2, 17}, {3, 3, 0}, {4, 0, 999}, {6, 4, 4096},
	} {
		data := randBytes(rng, tc.size)
		shards, err := Encode(data, tc.k, tc.m)
		if err != nil {
			t.Fatalf("k=%d m=%d encode: %v", tc.k, tc.m, err)
		}
		if len(shards) != tc.k+tc.m {
			t.Fatalf("k=%d m=%d: %d shards", tc.k, tc.m, len(shards))
		}
		for i, s := range shards {
			if len(s) != len(shards[0]) {
				t.Fatalf("shard %d size %d != %d", i, len(s), len(shards[0]))
			}
		}
		if !Verify(shards, tc.k, tc.m) {
			t.Fatalf("k=%d m=%d: Verify false on fresh shards", tc.k, tc.m)
		}
		n := tc.k + tc.m
		// Enumerate every subset to drop of size up to m.
		for mask := 0; mask < (1 << n); mask++ {
			dropped := 0
			for i := 0; i < n; i++ {
				if mask&(1<<i) != 0 {
					dropped++
				}
			}
			if dropped > tc.m {
				continue
			}
			partial := make([][]byte, n)
			for i := 0; i < n; i++ {
				if mask&(1<<i) == 0 {
					partial[i] = shards[i]
				}
			}
			got, err := Reconstruct(partial, tc.k, tc.m)
			if err != nil {
				t.Fatalf("k=%d m=%d mask=%b: %v", tc.k, tc.m, mask, err)
			}
			if !bytes.Equal(got, data) {
				t.Fatalf("k=%d m=%d mask=%b: mismatch (%d vs %d bytes)", tc.k, tc.m, mask, len(got), len(data))
			}
			if !Verify(partial, tc.k, tc.m) {
				t.Fatalf("k=%d m=%d mask=%b: Verify false on partial", tc.k, tc.m, mask)
			}
		}
	}
}

func TestRandomLosses8Plus4_1MB(t *testing.T) {
	rng := rand.New(rand.NewSource(7))
	data := randBytes(rng, 1<<20)
	shards, err := Encode(data, 8, 4)
	if err != nil {
		t.Fatal(err)
	}
	for trial := 0; trial < 50; trial++ {
		perm := rng.Perm(12)
		partial := make([][]byte, 12)
		copy(partial, shards)
		for _, idx := range perm[:4] {
			partial[idx] = nil
		}
		got, err := Reconstruct(partial, 8, 4)
		if err != nil {
			t.Fatalf("trial %d: %v", trial, err)
		}
		if !bytes.Equal(got, data) {
			t.Fatalf("trial %d: mismatch", trial)
		}
	}
}

func TestVerifyDetectsCorruption(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	data := randBytes(rng, 10000)
	shards, _ := Encode(data, 8, 4)
	if !Verify(shards, 8, 4) {
		t.Fatal("fresh shards must verify")
	}
	// Corrupt a parity shard.
	bad := make([][]byte, 12)
	copy(bad, shards)
	bad[10] = append([]byte(nil), shards[10]...)
	bad[10][123] ^= 0xff
	if Verify(bad, 8, 4) {
		t.Fatal("corrupt parity shard not detected")
	}
	// Corrupt a data shard (redundancy present, so detectable).
	bad2 := make([][]byte, 12)
	copy(bad2, shards)
	bad2[2] = append([]byte(nil), shards[2]...)
	bad2[2][999] ^= 0x01
	if Verify(bad2, 8, 4) {
		t.Fatal("corrupt data shard not detected")
	}
	// Too few shards.
	partial := make([][]byte, 12)
	copy(partial, shards)
	for i := 0; i < 5; i++ {
		partial[i] = nil
	}
	if Verify(partial, 8, 4) {
		t.Fatal("Verify true with only 7 of 12 shards")
	}
	if _, err := Reconstruct(partial, 8, 4); err == nil {
		t.Fatal("Reconstruct with 7 shards must error")
	}
}

func TestErrorsAndAliasing(t *testing.T) {
	if _, err := Encode([]byte("x"), 0, 1); err == nil {
		t.Fatal("k=0 must error")
	}
	if _, err := Encode([]byte("x"), 200, 100); err == nil {
		t.Fatal("k+m>255 must error")
	}
	data := []byte("hello erasure world, hello")
	shards, err := Encode(data, 4, 2)
	if err != nil {
		t.Fatal(err)
	}
	// Mutating input after Encode must not change shards.
	orig := append([]byte(nil), shards[0]...)
	data[0] = 'X'
	if !bytes.Equal(shards[0], orig) {
		t.Fatal("shards alias input data")
	}
	// Mismatched shard sizes.
	bad := make([][]byte, 6)
	copy(bad, shards)
	bad[5] = bad[5][:len(bad[5])-1]
	if _, err := Reconstruct(bad, 4, 2); err == nil {
		t.Fatal("mismatched shard size must error")
	}
	if Verify(bad, 4, 2) {
		t.Fatal("Verify true with mismatched sizes")
	}
	// Wrong shard count.
	if _, err := Reconstruct(shards[:5], 4, 2); err == nil {
		t.Fatal("wrong shard count must error")
	}
	// Empty and 1-byte data.
	for _, d := range [][]byte{{}, {0xAB}} {
		s, err := Encode(d, 4, 2)
		if err != nil {
			t.Fatal(err)
		}
		s[0], s[5] = nil, nil
		got, err := Reconstruct(s, 4, 2)
		if err != nil || !bytes.Equal(got, d) {
			t.Fatalf("small data %v: got %v err %v", d, got, err)
		}
	}
}

func BenchmarkEncode1MB8Plus4(b *testing.B) {
	rng := rand.New(rand.NewSource(3))
	data := randBytes(rng, 1<<20)
	b.SetBytes(int64(len(data)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		shards, err := Encode(data, 8, 4)
		if err != nil {
			b.Fatal(err)
		}
		_ = shards
	}
}

func BenchmarkReconstruct1MB8Plus4(b *testing.B) {
	rng := rand.New(rand.NewSource(3))
	data := randBytes(rng, 1<<20)
	shards, err := Encode(data, 8, 4)
	if err != nil {
		b.Fatal(err)
	}
	// Lose 2 data + 2 parity shards.
	partial := make([][]byte, 12)
	copy(partial, shards)
	partial[1], partial[5], partial[9], partial[11] = nil, nil, nil, nil
	b.SetBytes(int64(len(data)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		got, err := Reconstruct(partial, 8, 4)
		if err != nil {
			b.Fatal(err)
		}
		_ = got
	}
}

func BenchmarkVerify1MB8Plus4(b *testing.B) {
	rng := rand.New(rand.NewSource(3))
	data := randBytes(rng, 1<<20)
	shards, _ := Encode(data, 8, 4)
	b.SetBytes(int64(len(data)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if !Verify(shards, 8, 4) {
			b.Fatal("verify failed")
		}
	}
}
