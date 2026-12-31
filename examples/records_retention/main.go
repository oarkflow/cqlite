// Command records_retention keeps a firm's signed contracts: every upload is
// retained for seven years, one is put on legal hold, and a scheduled clean-up
// of old drafts leaves held files alone.
//
// Run: go run ./examples/records_retention
//
// Expect: overwrite, delete and expiry of locked records are refused; the draft
// is removed by the schedule.
package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"strings"
	"time"

	"github.com/oarkflow/cqlite/governance"
	"github.com/oarkflow/cqlite/objectstore"
)

func check(err error) {
	if err != nil {
		log.Fatal(err)
	}
}

func main() {
	ctx := context.Background()
	dir, err := os.MkdirTemp("", "records")
	check(err)
	defer os.RemoveAll(dir)
	store, err := objectstore.Open(dir, objectstore.Options{})
	check(err)
	defer store.Close()

	put := func(bucket, key, body string) error {
		_, err := store.PutObject(ctx, bucket, key, strings.NewReader(body), int64(len(body)), objectstore.PutOptions{})
		return err
	}
	check(store.CreateBucket(ctx, "contracts"))
	check(store.SetDefaultRetention(ctx, "contracts", objectstore.Compliance, 7*365*24*time.Hour))
	check(put("contracts", "acme.txt", "signed contract"))
	check(store.SetLegalHold(ctx, "contracts", "acme.txt", "", true))

	fmt.Println("overwrite:", put("contracts", "acme.txt", "a better contract"))
	fmt.Println("delete:   ", store.DeleteObject(ctx, "contracts", "acme.txt", ""))
	time.Sleep(5 * time.Millisecond)
	expired, _, err := store.RunLifecycle(ctx, "contracts", time.Millisecond, 0)
	check(err)
	fmt.Println("expired by lifecycle:", expired)

	check(store.CreateBucket(ctx, "drafts"))
	check(put("drafts", "v0.txt", "draft"))
	gov, closeGov := openGovernance(dir + "/governance")
	defer closeGov()
	check(gov.PutSchedule(governance.Schedule{Name: "drafts", Prefix: "drafts", After: time.Millisecond}))
	time.Sleep(5 * time.Millisecond)
	done, err := gov.Run(ctx, bucketSource{store})
	check(err)
	fmt.Println("schedule removed:", done.Removed)
}
