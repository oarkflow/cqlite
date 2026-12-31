package redisapi

import (
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/oarkflow/cqlite/auditlog"
	"github.com/oarkflow/cqlite/auth"
	"github.com/oarkflow/cqlite/kv"
)

func TestPoliciesAndAudit(t *testing.T) {
	db, err := kv.Open(t.TempDir(), kv.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	users, err := auth.NewStore(db, auth.UserOptions{Iterations: 10})
	if err != nil {
		t.Fatal(err)
	}
	for _, step := range []error{
		users.Create("ann", "password-ann"),
		users.PutPolicy(auth.Policy{Name: "app", Statements: []auth.Statement{
			{Effect: auth.Allow, Actions: []string{"kv:read", "kv:write"}, Resources: []string{"kv/app:*"}},
			{Effect: auth.Allow, Actions: []string{"kv:write"}, Resources: []string{"kv/inbox:*"}},
		}}),
		users.Attach(auth.UserSubject("ann"), "app"),
	} {
		if step != nil {
			t.Fatal(step)
		}
	}
	var mu sync.Mutex
	var events []auditlog.Event
	dial := start(t, Options{
		Authenticate: func(u, p string) (auth.Principal, error) { return users.Authenticate(u, p, "") },
		Authorizer:   users,
		Audit: func(e auditlog.Event) {
			mu.Lock()
			defer mu.Unlock()
			events = append(events, e)
		},
	})
	c := dial()
	refused := func(args ...string) {
		t.Helper()
		c.send(args...)
		if got := c.read(); !strings.HasPrefix(got, "-NOPERM") {
			t.Errorf("%v = %q, want a refusal", args, got)
		}
	}
	c.want("-NOAUTH Authentication required.", "GET", "app:x")
	c.want("-WRONGPASS invalid username-password pair or user is disabled.", "AUTH", "ann", "nope")
	c.want("OK", "AUTH", "ann", "password-ann")
	c.want("OK", "SET", "app:x", "1")
	c.want("1", "GET", "app:x")
	refused("SET", "other", "1")
	refused("MGET", "app:x", "other")
	refused("MSET", "app:y", "1", "other", "2")
	c.want("nil", "GET", "app:y")
	// Write-only keys: nothing that reveals the old value.
	c.want("OK", "SET", "inbox:1", "secret")
	refused("GET", "inbox:1")
	refused("GETSET", "inbox:1", "x")
	refused("SET", "inbox:1", "x", "GET")
	refused("APPEND", "inbox:1", "x")
	refused("KEYS", "*")
	refused("FLUSHDB")
	refused("PSUBSCRIBE", "*")
	refused("WATCH", "other")
	c.want("OK", "MULTI")
	refused("SET", "other", "1")
	c.want("-EXECABORT Transaction discarded because of previous errors.", "EXEC")

	mu.Lock()
	defer mu.Unlock()
	has := func(actor, action, resource, outcome string) bool {
		return slices.ContainsFunc(events, func(e auditlog.Event) bool {
			return e.Actor == actor && e.Action == action && e.Resource == resource && e.Outcome == outcome
		})
	}
	for _, w := range [][4]string{
		{"ann", "auth:login", "redis", auditlog.Denied},
		{"ann", "auth:login", "redis", auditlog.Allowed},
		{"ann", "kv:write", "kv/app:x", auditlog.Allowed},
		{"ann", "kv:write", "kv/other", auditlog.Denied},
		{"ann", "kv:admin", "kv/*", auditlog.Denied},
	} {
		if !has(w[0], w[1], w[2], w[3]) {
			t.Errorf("no audit event %v", w)
		}
	}
}

// Every command the server has must be classified deliberately: administration
// is the fallback, and only these belong there.
func TestEveryCommandHasAccessRule(t *testing.T) {
	for name := range commands {
		if harmless[name] {
			continue
		}
		need, _ := access(name, [][]byte{[]byte("k"), []byte("v"), []byte("1")})
		if need.actions[0] == "kv:admin" && name != "FLUSHDB" && name != "FLUSHALL" {
			t.Errorf("%s falls back to kv:admin", name)
		}
	}
}
