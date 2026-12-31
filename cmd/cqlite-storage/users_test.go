package main

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/oarkflow/cqlite/auth"
)

func TestAdminCommandsAndStorageAuthorizer(t *testing.T) {
	dir := t.TempDir()
	s, err := auth.OpenService(dir, auth.ServiceOptions{Users: auth.UserOptions{Iterations: 10}})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	policy := filepath.Join(dir, "p.json")
	os.WriteFile(policy, []byte(`{"name":"media","statements":[{"effect":"allow","actions":["s3:*"],"resources":["arn:aws:s3:::media*"]}]}`), 0o600)
	cmd := adminCommand{addUser: "AKIA1", roles: "up", policyFile: policy, attach: "role:up=media"}
	if err := cmd.run(s, strings.NewReader("password-1234\n")); err != nil {
		t.Fatal(err)
	}
	a := storageAuthorizer{s}
	ctx := context.Background()
	key := auth.Principal{ID: "AKIA1"}
	if err := a.Authorize(ctx, key, "s3:PutObject", "arn:aws:s3:::media/x"); err != nil {
		t.Fatal(err)
	}
	if err := a.Authorize(ctx, key, "s3:PutObject", "arn:aws:s3:::other/x"); !errors.Is(err, auth.ErrDenied) {
		t.Fatal(err)
	}
	s.Users.SetDisabled("AKIA1", true)
	if err := a.Authorize(ctx, key, "s3:PutObject", "arn:aws:s3:::media/x"); !errors.Is(err, auth.ErrDenied) {
		t.Fatal("disabled user allowed", err)
	}
}
