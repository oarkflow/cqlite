package client

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"

	cqlite "github.com/oarkflow/cqlite"
	"github.com/oarkflow/cqlite/sambandha"
)

type httpConn struct {
	base   string
	token  string
	hc     *http.Client
	target string
}

func (h *httpConn) Transport() string { return "http" }
func (h *httpConn) Target() string    { return h.target }
func (h *httpConn) Close() error {
	h.hc.CloseIdleConnections()
	return nil
}

func (h *httpConn) ping(ctx context.Context) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, h.base+"/health", nil)
	if err != nil {
		return err
	}
	resp, err := h.hc.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("health check: HTTP %d", resp.StatusCode)
	}
	return nil
}

// post sends a JSON body and decodes the JSON answer (numbers kept exact).
func (h *httpConn) post(ctx context.Context, path string, body any, out any) error {
	data, err := json.Marshal(body)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, h.base+path, bytes.NewReader(data))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if h.token != "" {
		req.Header.Set("Authorization", "Bearer "+h.token)
	}
	resp, err := h.hc.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 1<<30))
	if err != nil {
		return err
	}
	if resp.StatusCode != http.StatusOK {
		var e struct {
			Error struct {
				Code    string `json:"code"`
				Message string `json:"message"`
			} `json:"error"`
		}
		if json.Unmarshal(raw, &e) == nil && e.Error.Message != "" {
			return errors.New(e.Error.Message)
		}
		return fmt.Errorf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	if out == nil {
		return nil
	}
	return sambandha.DecodeJSON(raw, out)
}

// wireArg turns a bound value into its JSON form for /query and /exec.
func wireArg(a any) any {
	switch x := a.(type) {
	case cqlite.NamedArg:
		return map[string]any{"$named": x.Name, "value": wireArg(x.Value)}
	case sql.NamedArg:
		return map[string]any{"$named": x.Name, "value": wireArg(x.Value)}
	case []byte:
		if x == nil {
			return nil
		}
		return map[string]any{"$blob": base64.StdEncoding.EncodeToString(x)}
	}
	return a
}

func wireArgs(sql string, args []any) []any {
	args = bindingArgs(sql, args)
	out := make([]any, len(args))
	for i, a := range args {
		out[i] = wireArg(a)
	}
	return out
}

// plain turns a decoded JSON number into int64 or float64.
func plain(v any) any {
	if n, ok := v.(json.Number); ok {
		if i, err := n.Int64(); err == nil {
			return i
		}
		f, _ := n.Float64()
		return f
	}
	return v
}

func (h *httpConn) Query(ctx context.Context, sqlText string, args ...any) (*Rows, error) {
	var out struct {
		Columns []string `json:"columns"`
		Rows    [][]any  `json:"rows"`
	}
	if err := h.post(ctx, "/query", map[string]any{"sql": sqlText, "args": wireArgs(sqlText, args)}, &out); err != nil {
		return nil, err
	}
	for _, row := range out.Rows {
		for i, v := range row {
			row[i] = plain(v)
		}
	}
	return &Rows{Columns: out.Columns, Data: out.Rows}, nil
}

func (h *httpConn) Exec(ctx context.Context, sqlText string, args ...any) (ExecResult, error) {
	var out struct {
		RowsAffected int64 `json:"rows_affected"`
		LastInsertID int64 `json:"last_insert_id"`
	}
	if err := h.post(ctx, "/exec", map[string]any{"sql": sqlText, "args": wireArgs(sqlText, args)}, &out); err != nil {
		return ExecResult{}, err
	}
	return ExecResult{RowsAffected: out.RowsAffected, LastInsertID: out.LastInsertID}, nil
}

func (h *httpConn) Sambandha(ctx context.Context, req sambandha.Request) (*sambandha.Result, error) {
	data, err := json.Marshal(req)
	if err != nil {
		return nil, err
	}
	hreq, err := http.NewRequestWithContext(ctx, http.MethodPost, h.base+"/sambandha", bytes.NewReader(data))
	if err != nil {
		return nil, err
	}
	hreq.Header.Set("Content-Type", "application/json")
	if h.token != "" {
		hreq.Header.Set("Authorization", "Bearer "+h.token)
	}
	resp, err := h.hc.Do(hreq)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 1<<30))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		var e struct {
			Error struct {
				Message string `json:"message"`
			} `json:"error"`
		}
		if json.Unmarshal(raw, &e) == nil && e.Error.Message != "" {
			return nil, errors.New(e.Error.Message)
		}
		return nil, fmt.Errorf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	return sambandha.ResultFromJSON(raw)
}
