package auditlog

import (
	"encoding/json"
	"errors"
	"fmt"
	"testing"
)

func TestChainQueryAndProofs(t *testing.T) {
	dir := t.TempDir()
	key := []byte("a secret kept elsewhere")
	l, err := Open(dir, Options{Key: key})
	if err != nil {
		t.Fatal(err)
	}
	for i := range 13 {
		actor := []string{"ann", "bob"}[i%2]
		if _, err := l.Append(Event{Actor: actor, Action: "kv:get", Resource: fmt.Sprintf("kv/%d", i), Outcome: Allowed}); err != nil {
			t.Fatal(err)
		}
	}
	seq, head := l.Head()
	l.Close()
	if l, err = Open(dir, Options{Key: key}); err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	if err := l.Verify(seq, head); err != nil {
		t.Fatal(err)
	}
	got, err := l.Query(Filter{Actor: "bob", Limit: 2})
	if err != nil || len(got) != 2 || got[0].Resource != "kv/11" {
		t.Fatal(got, err)
	}
	for size := 1; size <= 13; size++ {
		root, err := l.Root(1, uint64(size))
		if err != nil {
			t.Fatal(err)
		}
		for i := 1; i <= size; i++ {
			e, _ := l.Get(uint64(i))
			p, err := l.Prove(uint64(i), 1, uint64(size))
			if err != nil || !VerifyProof(e.Hash, p, root) {
				t.Fatalf("size %d event %d: %v", size, i, err)
			}
			other, _ := l.Get(uint64(i%13 + 1))
			if VerifyProof(other.Hash, p, root) {
				t.Fatalf("size %d event %d: another event verified", size, i)
			}
		}
	}

	// A rewritten event breaks the chain, and so does a cut tail.
	e, _ := l.Get(5)
	e.Actor = "eve"
	raw, _ := json.Marshal(e)
	original, _ := l.db.Get(eventKey(5))
	l.db.Set(eventKey(5), raw)
	if err := l.Verify(0, nil); !errors.Is(err, ErrTampered) {
		t.Fatal("edit not noticed", err)
	}
	l.db.Set(eventKey(5), original)
	if err := l.Verify(seq+1, head); !errors.Is(err, ErrTampered) {
		t.Fatal("missing tail not noticed", err)
	}
	l.db.Delete(eventKey(13))
	if err := l.Verify(0, nil); !errors.Is(err, ErrTampered) {
		t.Fatal("removed event not noticed", err)
	}
}
