package main

import (
	"context"
	"log"
	"strings"

	"github.com/oarkflow/cqlite/governance"
	"github.com/oarkflow/cqlite/kv"
	"github.com/oarkflow/cqlite/objectstore"
)

// bucketSource lets schedules act on objects; a resource is "bucket/key".
type bucketSource struct{ store *objectstore.Store }

func (b bucketSource) Items(ctx context.Context, bucket string) ([]governance.Item, error) {
	list, err := b.store.ListObjects(ctx, bucket, objectstore.ListOptions{})
	if err != nil {
		return nil, err
	}
	var items []governance.Item
	for _, o := range list.Objects {
		items = append(items, governance.Item{Resource: bucket + "/" + o.Key, Created: o.ModifiedAt})
	}
	return items, nil
}

func (b bucketSource) Dispose(ctx context.Context, it governance.Item, _ bool) error {
	bucket, key, _ := strings.Cut(it.Resource, "/")
	return b.store.DeleteObject(ctx, bucket, key, "")
}

func openGovernance(dir string) (*governance.Store, func()) {
	db, err := kv.Open(dir, kv.Options{})
	if err != nil {
		log.Fatal(err)
	}
	gov, err := governance.New(db)
	if err != nil {
		log.Fatal(err)
	}
	return gov, func() { db.Close() }
}
