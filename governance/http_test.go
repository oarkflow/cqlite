package governance

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/oarkflow/cqlite/auth"
	"github.com/oarkflow/cqlite/kv"
)

type byName map[string]string // user -> allowed action

func (a byName) Authorize(_ context.Context, p auth.Principal, action, _ string) error {
	if a[p.ID] == action {
		return nil
	}
	return auth.ErrDenied
}

func TestHandler(t *testing.T) {
	db, err := kv.Open(t.TempDir(), kv.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	s, err := New(db)
	if err != nil {
		t.Fatal(err)
	}
	h := s.Handler(func(r *http.Request) (auth.Principal, error) {
		if u := r.Header.Get("User"); u != "" {
			return auth.Principal{ID: u}, nil
		}
		return auth.Principal{}, errors.New("who")
	}, byName{"reader": "compliance:read", "officer": "compliance:write"})
	call := func(method, path, user, contentType, body string) int {
		r := httptest.NewRequest(method, path, strings.NewReader(body))
		r.Header.Set("User", user)
		r.Header.Set("Content-Type", contentType)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		return w.Code
	}
	const js = "application/json"
	hold := `{"resource":"sql/a","reason":"case 1"}`
	for i, c := range []struct{ got, want int }{
		{call("GET", "/report", "", "", ""), 401},
		{call("GET", "/report", "officer", "", ""), 403},
		{call("GET", "/report", "reader", "", ""), 200},
		{call("POST", "/holds", "reader", js, hold), 403},
		{call("POST", "/holds", "officer", "text/plain", hold), 400},
		{call("POST", "/holds", "officer", js, hold), 200},
		{call("DELETE", "/holds?resource=sql/a", "officer", "", ""), 200},
	} {
		if c.got != c.want {
			t.Error(i, c.got, c.want)
		}
	}
}
