package envelope

import (
	"bytes"
	"crypto/ed25519"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/oarkflow/cqlite/keys"
)

func TestCustodyAndTamper(t *testing.T) {
	ring, err := keys.Open(filepath.Join(t.TempDir(), "ring"), make([]byte, 32))
	if err != nil {
		t.Fatal(err)
	}
	ring.Rotate("evidence")
	e, err := Seal(ring, "evidence", "officer-1", "photo", []byte("payload"), time.Time{})
	if err != nil {
		t.Fatal(err)
	}
	e.Record("officer-1", "transferred", "to the lab")
	pub, private, _ := ed25519.GenerateKey(nil)
	bundle, err := Export(private, e)
	if err != nil {
		t.Fatal(err)
	}
	in, err := Import(pub, bundle)
	if err != nil {
		t.Fatal(err)
	}
	got, err := in[0].Open(ring, "evidence", "analyst", "examination")
	if err != nil || string(got) != "payload" || len(in[0].Ledger) != 3 {
		t.Fatal(string(got), err, in[0].Ledger)
	}
	// Every single-byte change to the bundle is refused or changes nothing
	// that was signed.
	for i := range bundle {
		bad := bytes.Clone(bundle)
		bad[i] ^= 1
		if out, err := Import(pub, bad); err == nil {
			again, _ := Export(private, out...)
			if !bytes.Equal(again, bundle) {
				t.Fatalf("byte %d: an altered bundle was accepted", i)
			}
		}
	}
	other, _, _ := ed25519.GenerateKey(nil)
	if _, err := Import(other, bundle); !errors.Is(err, ErrTampered) {
		t.Fatal(err)
	}
	e.Ledger[0].Actor = "someone else"
	if err := e.Verify(); !errors.Is(err, ErrTampered) {
		t.Fatal(err)
	}
	later, _ := Seal(ring, "evidence", "a", "sealed bid", []byte("x"), time.Now().Add(time.Hour))
	if _, err := later.Open(ring, "evidence", "a", ""); !errors.Is(err, ErrLocked) {
		t.Fatal(err)
	}
	later.UnlockAfter = time.Time{}
	if _, err := later.Open(ring, "evidence", "a", ""); !errors.Is(err, ErrTampered) {
		t.Fatal("time lock removed", err)
	}
}
