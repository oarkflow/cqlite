package objectstore

import (
	"bytes"
	"context"
	"math/rand"
	"testing"
)

func TestGetObjectBytes(t *testing.T) {
	ctx := context.Background()
	s, err := Open(t.TempDir(), Options{CacheBytes: -1})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err := s.CreateBucket(ctx, "b"); err != nil {
		t.Fatal(err)
	}
	rng := rand.New(rand.NewSource(1))
	for _, n := range []int{0, 10, 1 << 16, 3<<20 + 17} {
		data := make([]byte, n)
		rng.Read(data)
		if _, err := s.PutObject(ctx, "b", "k", bytes.NewReader(data), int64(n), PutOptions{}); err != nil {
			t.Fatal(err)
		}
		obj, got, err := s.GetObjectBytes(ctx, "b", "k", "")
		if err != nil || obj.Size != int64(n) || !bytes.Equal(got, data) {
			t.Fatalf("size %d: %d bytes, %v", n, len(got), err)
		}
	}
	if _, _, err := s.GetObjectBytes(ctx, "b", "none", ""); err != ErrNoSuchKey {
		t.Fatal(err)
	}
}
