package cluster

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/oarkflow/cqlite/cluster/raft"
)

// HTTPTransport sends Raft RPCs as JSON over HTTP. Peers maps node IDs to base
// URLs ("http://10.0.0.2:7500"); Token, when set, is sent as a bearer token and
// checked by RaftHandler.
type HTTPTransport struct {
	Peers  map[string]string
	Token  string
	Client *http.Client
}

func (t *HTTPTransport) post(ctx context.Context, to, path string, in, out any) error {
	base, ok := t.Peers[to]
	if !ok {
		return fmt.Errorf("cluster: unknown peer %q", to)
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
		return fmt.Errorf("cluster: %s returned %s", to, resp.Status)
	}
	return json.NewDecoder(resp.Body).Decode(out)
}

func (t *HTTPTransport) RequestVote(ctx context.Context, to string, req raft.VoteRequest) (resp raft.VoteResponse, err error) {
	err = t.post(ctx, to, "/raft/vote", req, &resp)
	return
}

func (t *HTTPTransport) AppendEntries(ctx context.Context, to string, req raft.AppendRequest) (resp raft.AppendResponse, err error) {
	err = t.post(ctx, to, "/raft/append", req, &resp)
	return
}

func (t *HTTPTransport) InstallSnapshot(ctx context.Context, to string, req raft.SnapshotRequest) (resp raft.SnapshotResponse, err error) {
	err = t.post(ctx, to, "/raft/snapshot", req, &resp)
	return
}

// RaftHandler serves the Raft RPCs of h (usually Node.RaftHandler()) under
// /raft/. Mount it on a listener that only the cluster's nodes can reach.
func RaftHandler(h raft.Handler, token string) http.Handler {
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
	rpc := func(path string, decode func(*json.Decoder) (any, error)) {
		mux.HandleFunc("POST "+path, guard(func(w http.ResponseWriter, r *http.Request) {
			out, err := decode(json.NewDecoder(r.Body))
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			json.NewEncoder(w).Encode(out)
		}))
	}
	rpc("/raft/vote", func(d *json.Decoder) (any, error) {
		var req raft.VoteRequest
		if err := d.Decode(&req); err != nil {
			return nil, err
		}
		return h.HandleVote(req), nil
	})
	rpc("/raft/append", func(d *json.Decoder) (any, error) {
		var req raft.AppendRequest
		if err := d.Decode(&req); err != nil {
			return nil, err
		}
		return h.HandleAppend(req), nil
	})
	rpc("/raft/snapshot", func(d *json.Decoder) (any, error) {
		var req raft.SnapshotRequest
		if err := d.Decode(&req); err != nil {
			return nil, err
		}
		return h.HandleSnapshot(req), nil
	})
	return mux
}
