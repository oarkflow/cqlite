package httpapi

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"

	"github.com/oarkflow/cqlite/sambandha"
)

// handleSambandha runs one sambandha.Request:
//
//	POST /sambandha {"statement":"WITH ... SELECT ...","params":{"min":10}}
//
// Whole numbers in params become int64 and other numbers exact decimals. The
// reply is the sambandha.Result as JSON: rows (objects), columns in select-list
// order, plan and affected.
func (s *Server) handleSambandha(w http.ResponseWriter, r *http.Request) {
	if s.Sambandha == nil {
		writeError(w, http.StatusNotFound, "sambandha_disabled", "this server has no Sambandha database")
		return
	}
	if r.Method != http.MethodPost {
		writeError(w, http.StatusMethodNotAllowed, "method_not_allowed", "POST required")
		return
	}
	// Sambandha has no row policies: a request restricted by policy must not reach it.
	if s.SessionResolver != nil && !s.isAdmin(r) {
		writeError(w, http.StatusForbidden, "forbidden", "Sambandha is only available to requests carrying the admin token when row policies are in force")
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, s.maxBody())
	dec := json.NewDecoder(r.Body)
	dec.UseNumber()
	dec.DisallowUnknownFields()
	var req sambandha.Request
	if err := dec.Decode(&req); err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			writeError(w, http.StatusRequestEntityTooLarge, "body_too_large", fmt.Sprintf("request body exceeds %d bytes", s.maxBody()))
			return
		}
		writeError(w, http.StatusBadRequest, "bad_request", "invalid JSON: "+err.Error())
		return
	}
	if req.Statement == "" && req.Command == "" {
		writeError(w, http.StatusBadRequest, "bad_request", "statement or command is required")
		return
	}
	res, err := s.Sambandha.Do(req)
	if err != nil {
		writeError(w, http.StatusBadRequest, "sambandha_error", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, res)
}
