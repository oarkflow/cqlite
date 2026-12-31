package auth

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/oarkflow/cqlite/auditlog"
)

func TestServiceLoginAndAudit(t *testing.T) {
	s, err := OpenService(t.TempDir(), ServiceOptions{Users: UserOptions{Iterations: 10}})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err := s.Users.Create("ann", "password-ann"); err != nil {
		t.Fatal(err)
	}
	login := func(body string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		s.LoginHandler().ServeHTTP(w, httptest.NewRequest("POST", "/login", strings.NewReader(body)))
		return w
	}
	if w := login(`{"user":"ann","password":"no"}`); w.Code != http.StatusUnauthorized {
		t.Fatal(w.Code)
	}
	w := login(`{"user":"ann","password":"password-ann"}`)
	token := strings.Split(w.Body.String(), `"token":"`)
	if w.Code != 200 || len(token) != 2 {
		t.Fatal(w.Code, w.Body)
	}
	r := httptest.NewRequest("GET", "/", nil)
	r.Header.Set("Authorization", "Bearer "+strings.SplitN(token[1], `"`, 2)[0])
	p, err := s.Request(r)
	if err != nil || p.ID != "ann" {
		t.Fatal(p, err)
	}
	if err := s.Authorize(context.Background(), p, "sql:query", "sql/db"); !errors.Is(err, ErrDenied) {
		t.Fatal(err)
	}
	s.Users.SetDisabled("ann", true)
	if _, err := s.Request(r); !errors.Is(err, ErrUnauthenticated) {
		t.Fatal("token of a disabled user accepted", err)
	}
	events, err := s.Log.Query(auditlog.Filter{Outcome: auditlog.Denied})
	if err != nil || len(events) != 2 || events[0].Action != "sql:query" || events[1].Action != "auth:login" {
		t.Fatal(events, err)
	}
	if err := s.Log.Verify(0, nil); err != nil {
		t.Fatal(err)
	}
}
