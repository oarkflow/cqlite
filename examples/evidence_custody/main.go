// Command evidence_custody follows one piece of evidence: sealed by an officer,
// exported to a lab as a signed bundle, opened there with the reason recorded,
// and rejected when a single byte of the bundle is altered. The master key is
// split so that three of five custodians are needed to rebuild it.
//
// Run: go run ./examples/evidence_custody
//
// Expect: the custody ledger, a tamper refusal and the key rebuilt from three
// shares.
package main

import (
	"bytes"
	"crypto/ed25519"
	"crypto/rand"
	"fmt"
	"log"
	"os"
	"time"

	"github.com/oarkflow/cqlite/envelope"
	"github.com/oarkflow/cqlite/keys"
)

func check(err error) {
	if err != nil {
		log.Fatal(err)
	}
}

func main() {
	dir, err := os.MkdirTemp("", "custody")
	check(err)
	defer os.RemoveAll(dir)

	master := make([]byte, 32)
	_, err = rand.Read(master)
	check(err)
	shares, err := keys.Split(master, 3, 5)
	check(err)
	rebuilt, err := keys.Combine([][]byte{shares[4], shares[0], shares[2]})
	check(err)
	fmt.Println("master rebuilt from 3 of 5 shares:", bytes.Equal(rebuilt, master))

	ring, err := keys.Open(dir+"/ring", rebuilt)
	check(err)
	_, err = ring.Rotate("evidence")
	check(err)
	item, err := envelope.Seal(ring, "evidence", "officer-rai", "case 17, photograph", []byte("image bytes"), time.Time{})
	check(err)
	check(item.Record("officer-rai", "transferred", "to the forensic lab"))

	public, private, err := ed25519.GenerateKey(rand.Reader)
	check(err)
	bundle, err := envelope.Export(private, item)
	check(err)

	altered := bytes.Replace(bundle, []byte("officer-rai"), []byte("officer-roy"), 1)
	_, err = envelope.Import(public, altered)
	fmt.Println("altered bundle:", err)

	received, err := envelope.Import(public, bundle)
	check(err)
	_, err = received[0].Open(ring, "evidence", "analyst-kc", "image analysis")
	check(err)
	for _, e := range received[0].Ledger {
		fmt.Printf("  %-12s %-12s %s\n", e.Actor, e.Action, e.Note)
	}
}
