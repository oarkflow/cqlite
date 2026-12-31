package objectstore

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestWebhookSignsAndRetries(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var calls atomic.Int32
	got := make(chan string, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) == 1 {
			w.WriteHeader(500)
			return
		}
		body, _ := io.ReadAll(r.Body)
		mac := hmac.New(sha256.New, []byte("k"))
		mac.Write(body)
		if r.Header.Get("X-Cqlite-Signature") != "sha256="+hex.EncodeToString(mac.Sum(nil)) {
			w.WriteHeader(403)
			return
		}
		got <- string(body)
	}))
	defer srv.Close()
	s, err := Open(t.TempDir(), Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	s.CreateBucket(ctx, "bbb")
	s.Notify(ctx, Webhook{URL: srv.URL, Secret: []byte("k"), Prefix: "in/"})
	s.PutObject(ctx, "bbb", "out/skip", strings.NewReader("x"), 1, PutOptions{})
	s.PutObject(ctx, "bbb", "in/take", strings.NewReader("x"), 1, PutOptions{})
	select {
	case body := <-got:
		if !strings.Contains(body, "in/take") {
			t.Fatal(body)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("not delivered")
	}
}
