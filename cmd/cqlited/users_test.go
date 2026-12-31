package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	db "github.com/oarkflow/cqlite"
	"github.com/oarkflow/cqlite/auth"
	"github.com/oarkflow/cqlite/server/httpapi"
)

func TestUsersGateSQL(t *testing.T) {
	database, err := db.Open(t.TempDir(), db.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()
	if _, err := database.Exec(context.Background(), "CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT)"); err != nil {
		t.Fatal(err)
	}
	identity, err := auth.OpenService(t.TempDir(), auth.ServiceOptions{Users: auth.UserOptions{Iterations: 10}})
	if err != nil {
		t.Fatal(err)
	}
	defer identity.Close()
	for _, step := range []error{
		identity.Users.Create("ann", "password-ann"),
		identity.Users.PutPolicy(auth.Policy{Name: "read", Statements: []auth.Statement{
			{Effect: auth.Allow, Actions: []string{"sql:query"}, Resources: []string{"sql/db"}}}}),
		identity.Users.Attach(auth.UserSubject("ann"), "read"),
	} {
		if step != nil {
			t.Fatal(step)
		}
	}
	h := usersHandler(&httpapi.Server{DB: database}, identity)
	call := func(path, token, body string) *httptest.ResponseRecorder {
		r := httptest.NewRequest("POST", path, strings.NewReader(body))
		r.Header.Set("Content-Type", "application/json")
		if token != "" {
			r.Header.Set("Authorization", "Bearer "+token)
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		return w
	}
	var login struct{ Token string }
	w := call("/login", "", `{"user":"ann","password":"password-ann"}`)
	if err := json.Unmarshal(w.Body.Bytes(), &login); err != nil || login.Token == "" {
		t.Fatal(w.Code, w.Body)
	}
	query := `{"sql":"SELECT id FROM notes"}`
	if w := call("/query", "", query); w.Code != http.StatusUnauthorized {
		t.Fatal("no token:", w.Code)
	}
	if w := call("/query", "forged", query); w.Code != http.StatusUnauthorized {
		t.Fatal("forged token:", w.Code)
	}
	if w := call("/query", login.Token, query); w.Code != http.StatusOK {
		t.Fatal(w.Code, w.Body)
	}
	if w := call("/exec", login.Token, `{"sql":"INSERT INTO notes (body) VALUES ('x')"}`); w.Code < 400 {
		t.Fatal("write allowed:", w.Code)
	}
	for _, path := range []string{"/stats", "/metrics"} {
		if w := call(path, login.Token, ""); w.Code < 400 {
			t.Fatal(path, "open:", w.Code)
		}
	}
	if err := identity.Log.Verify(0, nil); err != nil {
		t.Fatal(err)
	}
}
