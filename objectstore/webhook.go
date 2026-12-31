package objectstore

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"strings"
	"time"
)

// Webhook posts object events to a URL.
type Webhook struct {
	URL    string
	Secret []byte // signs each body: header X-Cqlite-Signature: sha256=<hex HMAC>
	Bucket string // empty = all
	Prefix string
	Client *http.Client
	Tries  int                      // default 5, with growing pauses
	Failed func(e Event, err error) // told of events given up on
}

// Notify delivers events until ctx ends. Delivery is best effort and in
// memory: events are lost if the process stops, or if the receiver is so slow
// that the queue of 1024 fills. It is not a durable queue.
func (s *Store) Notify(ctx context.Context, w Webhook) {
	events, stop := s.Subscribe(1024)
	if w.Client == nil {
		w.Client = &http.Client{Timeout: 10 * time.Second}
	}
	if w.Tries <= 0 {
		w.Tries = 5
	}
	go func() {
		defer stop()
		for {
			select {
			case <-ctx.Done():
				return
			case e, ok := <-events:
				if !ok {
					return
				}
				if (w.Bucket == "" || e.Bucket == w.Bucket) && strings.HasPrefix(e.Key, w.Prefix) {
					w.deliver(ctx, e)
				}
			}
		}
	}()
}

func (w Webhook) deliver(ctx context.Context, e Event) {
	body, err := json.Marshal(e)
	if err != nil {
		return
	}
	mac := hmac.New(sha256.New, w.Secret)
	mac.Write(body)
	for try := range w.Tries {
		var req *http.Request
		if req, err = http.NewRequestWithContext(ctx, http.MethodPost, w.URL, bytes.NewReader(body)); err != nil {
			break
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Cqlite-Signature", "sha256="+hex.EncodeToString(mac.Sum(nil)))
		var res *http.Response
		if res, err = w.Client.Do(req); err == nil {
			res.Body.Close()
			if res.StatusCode < 300 {
				return
			}
			err = &webhookStatus{res.Status}
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(100 * time.Millisecond << try):
		}
	}
	if w.Failed != nil {
		w.Failed(e, err)
	}
}

type webhookStatus struct{ status string }

func (e *webhookStatus) Error() string { return "objectstore: webhook answered " + e.status }
