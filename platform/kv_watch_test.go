package platform

import (
	"bufio"
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestKVWatchStreamsOwnNamespace(t *testing.T) {
	p, err := Open(t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	srv := httptest.NewServer(http.HandlerFunc(p.handleKV))
	defer srv.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, "GET", srv.URL+"/kv/a*?watch=user:*", nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	// "ab" matches the glob "a*" but is another namespace.
	for _, w := range [][2]string{{"ab", "user:1"}, {"a*", "other"}, {"a*", "user:2"}} {
		if err := p.KVSet(ctx, w[0], w[1], []byte("v"), 0); err != nil {
			t.Fatal(err)
		}
	}
	line, err := bufio.NewReader(resp.Body).ReadString('\n')
	if want := `data: {"key":"user:2","op":"set"}` + "\n"; err != nil || line != want {
		t.Fatalf("event %q %v, want %q", line, err, want)
	}
}
