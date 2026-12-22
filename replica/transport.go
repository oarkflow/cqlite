package replica

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"sync"
	"time"
)

// HTTPTransport sends Push/Status RPCs as JSON over HTTP. Peers maps member
// IDs to base URLs ("http://10.0.0.2:7600"); Token, when set, is sent as a
// bearer token and checked by HTTPHandler.
type HTTPTransport struct {
	Peers  map[string]string
	Token  string
	Client *http.Client
}

func (t *HTTPTransport) post(ctx context.Context, to, path string, in, out any) error {
	base, ok := t.Peers[to]
	if !ok {
		return fmt.Errorf("replica: unknown member %q", to)
	}
	body, err := json.Marshal(in)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, base+path, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if t.Token != "" {
		req.Header.Set("Authorization", "Bearer "+t.Token)
	}
	c := t.Client
	if c == nil {
		c = &http.Client{Timeout: 5 * time.Second}
	}
	resp, err := c.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		io.Copy(io.Discard, io.LimitReader(resp.Body, 1<<16))
		return fmt.Errorf("replica: %s returned %s", to, resp.Status)
	}
	return json.NewDecoder(resp.Body).Decode(out)
}

func (t *HTTPTransport) Push(ctx context.Context, to string, req PushRequest) (resp PushResponse, err error) {
	err = t.post(ctx, to, "/replica/push", req, &resp)
	return
}

func (t *HTTPTransport) Status(ctx context.Context, to string) (resp StatusResponse, err error) {
	err = t.post(ctx, to, "/replica/status", struct{}{}, &resp)
	return
}

// HTTPHandler serves a Handler's RPCs (usually Set itself) under /replica/.
// Mount it on a listener the set's other members can reach.
func HTTPHandler(h Handler, token string) http.Handler {
	mux := http.NewServeMux()
	guard := func(next func(http.ResponseWriter, *http.Request)) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			if token != "" && r.Header.Get("Authorization") != "Bearer "+token {
				http.Error(w, "unauthorized", http.StatusUnauthorized)
				return
			}
			r.Body = http.MaxBytesReader(w, r.Body, 256<<20)
			next(w, r)
		}
	}
	mux.HandleFunc("POST /replica/push", guard(func(w http.ResponseWriter, r *http.Request) {
		var req PushRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(h.HandlePush(req))
	}))
	mux.HandleFunc("POST /replica/status", guard(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(h.HandleStatus())
	}))
	return mux
}

// Network is an in-process Transport for tests and examples: members Join
// it instead of dialling real addresses. Leave simulates a member going
// dark (its calls start failing) without closing its Set.
type Network struct {
	mu      sync.Mutex
	members map[string]Handler
}

// NewNetwork returns an empty in-process network.
func NewNetwork() *Network { return &Network{members: make(map[string]Handler)} }

// Join registers h under id and returns a Transport that reaches every
// member joined to this network (including ones that join later).
func (n *Network) Join(id string, h Handler) Transport {
	n.mu.Lock()
	n.members[id] = h
	n.mu.Unlock()
	return &netTransport{net: n}
}

// Leave removes id: calls to or from it now fail as unreachable.
func (n *Network) Leave(id string) {
	n.mu.Lock()
	delete(n.members, id)
	n.mu.Unlock()
}

func (n *Network) handler(id string) (Handler, bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	h, ok := n.members[id]
	return h, ok
}

type netTransport struct{ net *Network }

func (t *netTransport) Push(ctx context.Context, to string, req PushRequest) (PushResponse, error) {
	h, ok := t.net.handler(to)
	if !ok {
		return PushResponse{}, fmt.Errorf("replica: %q is unreachable", to)
	}
	return h.HandlePush(req), nil
}

func (t *netTransport) Status(ctx context.Context, to string) (StatusResponse, error) {
	h, ok := t.net.handler(to)
	if !ok {
		return StatusResponse{}, fmt.Errorf("replica: %q is unreachable", to)
	}
	return h.HandleStatus(), nil
}
