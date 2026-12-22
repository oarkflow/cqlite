package sambandha

import (
	"bytes"
	"math/rand"
	"testing"
)

// The hand-written record encoder must match json.Marshal byte for byte:
// recovery re-encodes records and compares their hashes.
func TestRecordEncoderMatchesJSON(t *testing.T) {
	rng := rand.New(rand.NewSource(3))
	text := func() string {
		const alphabet = "ab Z9\"\\\n\r\t{}[],:'=_-."
		if rng.Intn(12) == 0 { // text the encoder must decline
			return []string{"<x>", "a&b", "né", "\x01", "\x7f", "\u2028", "\xff"}[rng.Intn(7)]
		}
		out := make([]byte, rng.Intn(12))
		for i := range out {
			out[i] = alphabet[rng.Intn(len(alphabet))]
		}
		return string(out)
	}
	values := func() any {
		switch rng.Intn(8) {
		case 0:
			return nil
		case 1:
			return rng.Intn(2) == 0
		case 2:
			return rng.Int63() - rng.Int63()
		case 3:
			return rng.Intn(100)
		case 4:
			return Decimal("12.50")
		case 5:
			if rng.Intn(6) == 0 {
				return 1.5e21 // declined
			}
			return text()
		default:
			return text()
		}
	}
	fast := 0
	for i := 0; i < 5000; i++ {
		d := &delta{NextID: rng.Int63n(1000), Nodes: map[int64]*Node{}}
		for n := rng.Intn(6); n > 0; n-- {
			node := &Node{ID: rng.Int63n(200) - 5, Kind: text(), Gen: rng.Int63n(9), Deleted: rng.Intn(5) == 0}
			if rng.Intn(3) > 0 {
				node.Fields = map[string]any{}
				for f := rng.Intn(11); f > 0; f-- {
					node.Fields[text()] = values()
				}
			}
			if rng.Intn(3) > 0 {
				node.Links = map[string][]int64{}
				for f := rng.Intn(3); f > 0; f-- {
					var ids []int64
					if rng.Intn(4) > 0 {
						ids = make([]int64, rng.Intn(3))
					}
					node.Links[text()] = ids
				}
			}
			d.Nodes[node.ID] = node
		}
		if rng.Intn(5) == 0 {
			d.Purged = []int64{rng.Int63n(50)}
		}
		if rng.Intn(20) == 0 {
			d.Nodes, d.Purged = nil, []int64{}
		}
		stmt := text()
		want := marshalRecordPayload(stmt, d)
		got, ok := appendRecordPayload(nil, stmt, d)
		if !ok {
			continue
		}
		fast++
		if !bytes.Equal(got, want) {
			t.Fatalf("encoder differs:\n got %q\nwant %q", got, want)
		}
	}
	if fast < 1000 {
		t.Fatalf("encoder declined too often: %d fast", fast)
	}
}
