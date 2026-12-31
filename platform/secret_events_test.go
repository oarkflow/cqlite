package platform

import (
	"context"
	"testing"

	"github.com/oarkflow/cqlite/auth"
)

func TestSecretAccessEvents(t *testing.T) {
	p, err := Open(t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	var got []SecretEvent
	p.OnSecretAccess(func(e SecretEvent) { got = append(got, e) })
	ctx := auth.WithPrincipal(context.Background(), auth.Principal{ID: "ann"})
	p.SecretSet(ctx, "db", []byte("v"))
	p.SecretGet(ctx, "db", 0)
	p.SecretGet(ctx, "missing", 0)
	p.SecretDelete(ctx, "db")
	if len(got) != 4 || got[0].Version != 1 || got[1].Actor != "ann" || got[1].Failed || !got[2].Failed || got[3].Action != "delete" {
		t.Fatalf("%+v", got)
	}
}
