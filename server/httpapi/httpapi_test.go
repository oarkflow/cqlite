package httpapi

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	cqlite "github.com/oarkflow/cqlite"
)

func startAPI(t *testing.T, token string, maxBody int64) *httptest.Server {
	t.Helper()
	db, err := cqlite.Open(t.TempDir(), cqlite.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	srv := &Server{DB: db, Token: token, MaxBodyBytes: maxBody}
	ts := httptest.NewServer(srv.Handler())
	t.Cleanup(ts.Close)
	return ts
}

func post(t *testing.T, ts *httptest.Server, path, token, body string) (int, map[string]any) {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, ts.URL+path, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var out map[string]any
	json.NewDecoder(resp.Body).Decode(&out)
	return resp.StatusCode, out
}

func TestHTTPAPIEndToEnd(t *testing.T) {
	ts := startAPI(t, "tok", 0)

	// Health is public; everything else needs the token.
	resp, err := http.Get(ts.URL + "/health")
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("health = %v %v", resp, err)
	}
	resp.Body.Close()
	if code, _ := post(t, ts, "/query", "", `{"sql":"SELECT 1"}`); code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated query code = %d", code)
	}
	if code, _ := post(t, ts, "/query", "bad", `{"sql":"SELECT 1"}`); code != http.StatusUnauthorized {
		t.Fatalf("wrong-token code = %d", code)
	}

	code, out := post(t, ts, "/exec", "tok", `{"sql":"CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT, score REAL)"}`)
	if code != http.StatusOK {
		t.Fatalf("create code=%d out=%v", code, out)
	}
	code, out = post(t, ts, "/exec", "tok", `{"sql":"INSERT INTO t VALUES (?, ?, ?)","args":[1,"alice",9.5]}`)
	if code != http.StatusOK || out["rows_affected"] != float64(1) {
		t.Fatalf("insert code=%d out=%v", code, out)
	}
	code, out = post(t, ts, "/query", "tok", `{"sql":"SELECT id, name, score FROM t WHERE id = ?","args":[1]}`)
	if code != http.StatusOK {
		t.Fatalf("query code=%d out=%v", code, out)
	}
	cols := out["columns"].([]any)
	rows := out["rows"].([]any)
	if len(cols) != 3 || len(rows) != 1 {
		t.Fatalf("cols=%v rows=%v", cols, rows)
	}
	row := rows[0].([]any)
	if row[0] != float64(1) || row[1] != "alice" || row[2] != 9.5 {
		t.Fatalf("row = %v", row)
	}

	// SQL error shape.
	code, out = post(t, ts, "/query", "tok", `{"sql":"SELECT * FROM missing_table"}`)
	if code != http.StatusBadRequest {
		t.Fatalf("sql error code = %d", code)
	}
	errObj, ok := out["error"].(map[string]any)
	if !ok || errObj["code"] != "sql_error" || errObj["message"] == "" {
		t.Fatalf("error shape = %v", out)
	}

	// Stats with token.
	req, _ := http.NewRequest(http.MethodGet, ts.URL+"/stats", nil)
	req.Header.Set("Authorization", "Bearer tok")
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var stats map[string]any
	json.NewDecoder(resp.Body).Decode(&stats)
	if stats["tables"] != float64(1) {
		t.Fatalf("stats = %v", stats)
	}
}

func TestHTTPAPILimitsAndValidation(t *testing.T) {
	ts := startAPI(t, "", 64)

	big := `{"sql":"SELECT '` + strings.Repeat("x", 200) + `'"}`
	if code, out := post(t, ts, "/query", "", big); code != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversized body code=%d out=%v", code, out)
	}
	if code, _ := post(t, ts, "/query", "", `{"sql":""}`); code != http.StatusBadRequest {
		t.Fatalf("empty sql code = %d", code)
	}
	if code, _ := post(t, ts, "/query", "", `not json`); code != http.StatusBadRequest {
		t.Fatalf("bad json code = %d", code)
	}
	// Wrong method.
	resp, err := http.Get(ts.URL + "/query")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusMethodNotAllowed {
		t.Fatalf("GET /query code = %d", resp.StatusCode)
	}
	// Blob argument round-trip (base64 in, base64 out).
	var buf bytes.Buffer
	buf.WriteString(`{"sql":"SELECT ?","args":[{"$blob":"aGk="}]}`)
	code, out := post(t, ts, "/query", "", buf.String())
	if code != http.StatusOK {
		t.Fatalf("blob query code=%d out=%v", code, out)
	}
}

func TestSubscribeStreamsLiveQuery(t *testing.T) {
	ts := startAPI(t, "tok", 0)
	post(t, ts, "/exec", "tok", `{"sql":"CREATE TABLE orders (id INTEGER PRIMARY KEY, status TEXT)"}`)
	post(t, ts, "/exec", "tok", `{"sql":"INSERT INTO orders VALUES (1, 'pending')"}`)

	if code, _ := post(t, ts, "/subscribe", "", `{"sql":"SELECT id FROM orders"}`); code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated subscribe = %d", code)
	}
	if code, _ := post(t, ts, "/subscribe", "tok", `{"sql":"DELETE FROM orders"}`); code != http.StatusBadRequest {
		t.Fatalf("non-SELECT subscribe = %d", code)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, ts.URL+"/subscribe",
		strings.NewReader(`{"sql":"SELECT id, status FROM orders WHERE status = ?","args":["pending"]}`))
	req.Header.Set("Authorization", "Bearer tok")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if ct := resp.Header.Get("Content-Type"); ct != "text/event-stream" {
		t.Fatalf("content type %q", ct)
	}
	sc := bufio.NewScanner(resp.Body)
	next := func() (event string, data map[string]any) {
		for sc.Scan() {
			line := sc.Text()
			switch {
			case strings.HasPrefix(line, "event: "):
				event = strings.TrimPrefix(line, "event: ")
			case strings.HasPrefix(line, "data: "):
				json.Unmarshal([]byte(strings.TrimPrefix(line, "data: ")), &data)
			case line == "" && event != "":
				return event, data
			}
		}
		t.Fatalf("stream ended: %v", sc.Err())
		return "", nil
	}
	if ev, data := next(); ev != "snapshot" || len(data["rows"].([]any)) != 1 {
		t.Fatalf("snapshot = %s %v", ev, data)
	}
	post(t, ts, "/exec", "tok", `{"sql":"INSERT INTO orders VALUES (2, 'pending')"}`)
	if ev, data := next(); ev != "added" || data["key"] != "2" {
		t.Fatalf("added = %s %v", ev, data)
	}
	post(t, ts, "/exec", "tok", `{"sql":"UPDATE orders SET status = 'done' WHERE id = 1"}`)
	if ev, data := next(); ev != "removed" || data["key"] != "1" {
		t.Fatalf("removed = %s %v", ev, data)
	}
}
