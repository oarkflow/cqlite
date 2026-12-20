package httpapi

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	cqlite "github.com/oarkflow/cqlite"
)

func benchServer(b *testing.B, resolver func(*http.Request) (*cqlite.SessionConfig, error)) (*httptest.Server, *cqlite.DB) {
	b.Helper()
	db, err := cqlite.Open(":memory:", cqlite.Options{})
	if err != nil {
		b.Fatal(err)
	}
	srv := &Server{DB: db, Token: "t", AdminToken: "a", SessionResolver: resolver}
	ts := httptest.NewServer(srv.Handler())
	b.Cleanup(func() { ts.Close(); db.Close() })
	return ts, db
}

func bpost(b *testing.B, ts *httptest.Server, path, token string, body any) int {
	raw, _ := json.Marshal(body)
	req, _ := http.NewRequest("POST", ts.URL+path, bytes.NewReader(raw))
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		b.Fatal(err)
	}
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	return resp.StatusCode
}

func seed(b *testing.B, ts *httptest.Server, n int) {
	bpost(b, ts, "/exec", "a", map[string]any{"sql": "CREATE TABLE t (id INTEGER PRIMARY KEY, grp INTEGER, v INTEGER)"})
	for i := 1; i <= n; i++ {
		bpost(b, ts, "/exec", "a", map[string]any{"sql": "INSERT INTO t VALUES (?, ?, ?)", "args": []any{i, i % 10, i}})
	}
}

func BenchmarkHTTPQueryPoint(b *testing.B) {
	ts, _ := benchServer(b, nil)
	seed(b, ts, 500)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if bpost(b, ts, "/query", "t", map[string]any{"sql": "SELECT v FROM t WHERE id = ?", "args": []any{i%500 + 1}}) != 200 {
			b.Fatal("bad status")
		}
	}
}

func BenchmarkHTTPQueryPointViaSession(b *testing.B) {
	ts, db := benchServer(b, func(*http.Request) (*cqlite.SessionConfig, error) {
		return &cqlite.SessionConfig{Values: map[string]any{"g": 3}}, nil
	})
	seed(b, ts, 500)
	db.CreatePolicy(cqlite.Trusted(b.Context()), cqlite.Policy{Name: "p", Table: "t", Using: "grp = session.g"})
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if bpost(b, ts, "/query", "t", map[string]any{"sql": "SELECT v FROM t WHERE id = ?", "args": []any{i%500 + 1}}) != 200 {
			b.Fatal("bad status")
		}
	}
}

func BenchmarkHTTPEventsEmit(b *testing.B) {
	ts, _ := benchServer(b, nil)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if bpost(b, ts, "/events/emit", "t", map[string]any{"topic": "x", "payload": map[string]any{"i": i}}) != 200 {
			b.Fatal("bad status")
		}
	}
}

func BenchmarkHTTPEventsPollAck(b *testing.B) {
	ts, db := benchServer(b, nil)
	for i := 0; i < b.N; i++ {
		db.Emit(b.Context(), "x", map[string]any{"i": i})
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		raw, _ := json.Marshal(map[string]any{"topic": "x", "group": "g"})
		req, _ := http.NewRequest("POST", ts.URL+"/events/poll", bytes.NewReader(raw))
		req.Header.Set("Authorization", "Bearer t")
		resp, err := http.DefaultClient.Do(req)
		if err != nil || resp.StatusCode != 200 {
			b.Fatal(err)
		}
		var m map[string]any
		json.NewDecoder(resp.Body).Decode(&m)
		resp.Body.Close()
		bpost(b, ts, "/events/ack", "t", map[string]any{"group": "g", "id": m["id"]})
	}
}

func BenchmarkHTTPSyncPush100Entries(b *testing.B) {
	ts, db := benchServer(b, nil)
	ctx := cqlite.Trusted(b.Context())
	db.Exec(ctx, "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)")
	db.EnableChangeLog(ctx, "t")
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		entries := make([]map[string]any, 100)
		for k := range entries {
			entries[k] = map[string]any{"cursor": i*100 + k + 1, "ts_us": time.Now().UnixMicro(), "table": "t", "op": "insert",
				"after": map[string]any{"id": i*100 + k + 1, "v": k}}
		}
		if bpost(b, ts, "/sync/push", "t", map[string]any{"self": "srv", "peer": "p", "up_to": i*100 + 100, "entries": entries}) != 200 {
			b.Fatal("bad status")
		}
	}
	b.ReportMetric(float64(b.N)*100/b.Elapsed().Seconds(), "entries/s")
}

func BenchmarkHTTPAsOf(b *testing.B) {
	ts, db := benchServer(b, nil)
	ctx := cqlite.Trusted(b.Context())
	db.Exec(ctx, "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)")
	db.EnableHistory(ctx, "t")
	for i := 1; i <= 200; i++ {
		db.Exec(ctx, "INSERT INTO t VALUES (?, ?)", i, i)
	}
	at := time.Now().UTC().Format(time.RFC3339Nano)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if bpost(b, ts, "/asof", "a", map[string]any{"sql": fmt.Sprint("SELECT v FROM t WHERE id = ", i%200+1), "at": at}) != 200 {
			b.Fatal("bad status")
		}
	}
}
