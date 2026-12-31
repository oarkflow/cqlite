package observe

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestMetricsTraceAndHealth(t *testing.T) {
	r := NewRegistry()
	var seen Request
	h := r.Middleware(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusTeapot)
	}), func(q Request) { seen = q })
	req := httptest.NewRequest("BREW", "/", nil)
	req.Header.Set("traceparent", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if seen.Status != 418 || seen.Trace.TraceID != "4bf92f3577b34da6a3ce929d0e0e4736" || seen.Trace.ParentID != "00f067aa0ba902b7" {
		t.Fatalf("%+v", seen.Trace)
	}
	if !strings.HasPrefix(rec.Header().Get("traceparent"), "00-4bf92f") {
		t.Fatal(rec.Header())
	}
	var b strings.Builder
	r.Write(&b)
	for _, want := range []string{
		`http_requests_total{method="OTHER",code="418"} 1`,
		`http_request_duration_seconds_bucket{method="OTHER",le="+Inf"} 1`,
		`http_request_duration_seconds_count{method="OTHER"} 1`,
		"http_requests_in_flight 0",
	} {
		if !strings.Contains(b.String(), want) {
			t.Errorf("missing %s in\n%s", want, b.String())
		}
	}
	if c := Continue("garbage"); len(c.TraceID) != 32 || c.ParentID != "" {
		t.Fatal(c)
	}

	var health Health
	health.Check("a", func(context.Context) error { return nil })
	health.Check("b", func(context.Context) error { return errors.New("secret detail") })
	rec = httptest.NewRecorder()
	health.ServeHTTP(rec, httptest.NewRequest("GET", "/readyz", nil))
	if rec.Code != 503 || strings.Contains(rec.Body.String(), "secret") {
		t.Fatal(rec.Code, rec.Body)
	}
}

func TestLimiter(t *testing.T) {
	l := NewLimiter(1, 2, 2)
	now := time.Unix(0, 0)
	l.now = func() time.Time { return now }
	for _, want := range []bool{true, true, false} {
		if ok, _ := l.Allow("a"); ok != want {
			t.Fatal(ok, want)
		}
	}
	now = now.Add(time.Second)
	if ok, _ := l.Allow("a"); !ok {
		t.Fatal("did not refill")
	}
	l.Allow("b")
	l.Allow("c")
	if len(l.clients) > 2 {
		t.Fatal("tracks too many", len(l.clients))
	}
}
