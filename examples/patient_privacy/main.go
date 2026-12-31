// Command patient_privacy is a clinic's record handling: columns are classified,
// only clinical staff may read them, consent is checked before use, and when a
// patient asks to be forgotten their key is destroyed, so no copy anywhere can
// be read again.
//
// Run: go run ./examples/patient_privacy
//
// Expect: a clerk refused, a nurse allowed, then an erasure certificate and a
// value that can no longer be decrypted.
package main

import (
	"context"
	"crypto/rand"
	"fmt"
	"log"
	"os"
	"time"

	cqlite "github.com/oarkflow/cqlite"
	"github.com/oarkflow/cqlite/auth"
	"github.com/oarkflow/cqlite/governance"
	"github.com/oarkflow/cqlite/keys"
	"github.com/oarkflow/cqlite/kv"
)

func check(err error) {
	if err != nil {
		log.Fatal(err)
	}
}

func main() {
	ctx := context.Background()
	dir, err := os.MkdirTemp("", "clinic")
	check(err)
	defer os.RemoveAll(dir)

	store, err := kv.Open(dir+"/governance", kv.Options{})
	check(err)
	defer store.Close()
	gov, err := governance.New(store)
	check(err)
	check(gov.ImportPack("hipaa"))
	check(gov.Label("sql/patients/diagnosis", governance.Labels{Level: governance.Confidential, Tags: []string{"health"}, Regions: []string{"eu"}}))
	labels, err := gov.Classify("sql/patients/contact", "asha@example.org, +977 98 4123 4567")
	check(err)
	fmt.Println("contact column classified:", labels.Level, labels.Tags)

	for _, who := range []auth.Principal{{ID: "carl", Roles: []string{"clerk"}}, {ID: "nia", Roles: []string{"clinician"}}} {
		fmt.Printf("%s reads diagnosis: %v\n", who.ID, gov.Check(ctx, who, "sql:query", "sql/patients/diagnosis"))
	}
	fmt.Println("copy to a US region:", gov.CheckResidency("sql/patients/diagnosis", "us"))

	check(gov.Grant("asha", "research", "signed form", time.Now().AddDate(1, 0, 0)))
	fmt.Println("consent for research:", gov.Require("asha", "research"))
	fmt.Println("consent for marketing:", gov.Require("asha", "marketing"))

	master := make([]byte, 32)
	_, err = rand.Read(master) // in production: keys.FromFile or a KMS
	check(err)
	ring, err := keys.Open(dir+"/ring", master)
	check(err)
	vault := &governance.Vault{Ring: ring}
	db, err := cqlite.Open(dir+"/db", cqlite.Options{})
	check(err)
	defer db.Close()
	sealed, err := vault.Seal("asha", "diagnosis", []byte("asthma"))
	check(err)
	_, err = db.Exec(ctx, "CREATE TABLE patients (id INTEGER PRIMARY KEY, subject TEXT, diagnosis BLOB)")
	check(err)
	_, err = db.Exec(ctx, "INSERT INTO patients (subject, diagnosis) VALUES ('asha', ?)", sealed)
	check(err)

	cert, err := gov.Erase(ctx, "asha", vault, governance.Eraser{Name: "patients", Erase: func(ctx context.Context, subject string) (int, error) {
		res, err := db.Exec(ctx, "DELETE FROM patients WHERE subject = ?", subject)
		return int(res.RowsAffected), err
	}})
	check(err)
	fmt.Println("erased:", cert.Removed, "key destroyed:", cert.KeyDestroyed)
	_, err = vault.Open("asha", "diagnosis", sealed)
	fmt.Println("an old copy of the value:", err)
}
