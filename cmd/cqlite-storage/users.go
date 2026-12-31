package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"strings"

	"github.com/oarkflow/cqlite/auditlog"
	"github.com/oarkflow/cqlite/auth"
)

// storageAuthorizer asks the policies about an S3 access key, with the roles of
// the user of that name if there is one.
type storageAuthorizer struct{ s *auth.Service }

func (a storageAuthorizer) Authorize(ctx context.Context, p auth.Principal, action, resource string) error {
	u, err := a.s.Users.Get(p.ID)
	switch {
	case errors.Is(err, auth.ErrNotFound):
	case err != nil || u.Disabled:
		return auth.ErrDenied
	default:
		p.Roles = u.Roles
	}
	return a.s.Users.Authorize(ctx, p, action, resource)
}

func s3Audit(s *auth.Service) func(actor, action, resource string, allowed bool) {
	return func(actor, action, resource string, allowed bool) {
		outcome := auditlog.Allowed
		if !allowed {
			outcome = auditlog.Denied
		}
		if err := s.Record(actor, action, resource, outcome, nil); err != nil {
			log.Printf("audit: %v", err)
		}
	}
}

type adminCommand struct {
	addUser, roles, policyFile, attach string
}

func (c adminCommand) given() bool { return c.addUser != "" || c.policyFile != "" || c.attach != "" }

// run changes users and policies and records that it did. The server must be
// stopped: the directory belongs to one process at a time.
func (c adminCommand) run(s *auth.Service, stdin io.Reader) error {
	record := func(action, resource string) error {
		return s.Record("local-admin", action, resource, auditlog.Allowed, nil)
	}
	if c.addUser != "" {
		password, err := bufio.NewReader(stdin).ReadString('\n')
		if err != nil && err != io.EOF {
			return err
		}
		var roles []string
		if c.roles != "" {
			roles = strings.Split(c.roles, ",")
		}
		if err := s.Users.Create(c.addUser, strings.TrimRight(password, "\r\n"), roles...); err != nil {
			return err
		}
		if err := record("auth:create-user", "user/"+c.addUser); err != nil {
			return err
		}
	}
	if c.policyFile != "" {
		raw, err := os.ReadFile(c.policyFile)
		if err != nil {
			return err
		}
		var p auth.Policy
		if err := json.Unmarshal(raw, &p); err != nil {
			return fmt.Errorf("%s: %w", c.policyFile, err)
		}
		if err := s.Users.PutPolicy(p); err != nil {
			return err
		}
		if err := record("auth:put-policy", "policy/"+p.Name); err != nil {
			return err
		}
	}
	if c.attach != "" {
		subject, policy, ok := strings.Cut(c.attach, "=")
		if !ok || !strings.HasPrefix(subject, "user:") && !strings.HasPrefix(subject, "role:") {
			return errors.New("-attach wants user:NAME=POLICY or role:NAME=POLICY")
		}
		if err := s.Users.Attach(subject, policy); err != nil {
			return err
		}
		return record("auth:attach", subject+"="+policy)
	}
	return nil
}
