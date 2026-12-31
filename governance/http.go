package governance

import (
	"encoding/json"
	"errors"
	"net/http"
	"time"

	"github.com/oarkflow/cqlite/auth"
)

// Handler serves the management API. authenticate names the caller; authorizer
// then decides "compliance:read" or "compliance:write" on "compliance/<area>".
// Both are required.
//
//	GET  report | violations | breaches | holds | schedules | rules
//	POST holds {resource,reason} · DELETE holds?resource=
//	POST breaches {description,subjects,discovered}
//	POST breakglass {resource,reason,minutes} · POST breakglass/approve {id}
func (s *Store) Handler(authenticate func(*http.Request) (auth.Principal, error), authorizer auth.Authorizer) http.Handler {
	mux := http.NewServeMux()
	handle := func(pattern, action, area string, fn func(p auth.Principal, r *http.Request) (any, error)) {
		mux.HandleFunc(pattern, func(w http.ResponseWriter, r *http.Request) {
			fail := func(code int) { http.Error(w, http.StatusText(code), code) }
			if authenticate == nil || authorizer == nil {
				fail(http.StatusServiceUnavailable)
				return
			}
			p, err := authenticate(r)
			if err != nil {
				fail(http.StatusUnauthorized)
				return
			}
			if authorizer.Authorize(r.Context(), p, action, "compliance/"+area) != nil {
				fail(http.StatusForbidden)
				return
			}
			r.Body = http.MaxBytesReader(w, r.Body, 1<<20)
			out, err := fn(p, r)
			switch {
			case errors.Is(err, ErrNotFound):
				fail(http.StatusNotFound)
			case errors.Is(err, ErrBlocked):
				fail(http.StatusForbidden)
			case err != nil:
				http.Error(w, err.Error(), http.StatusBadRequest)
			default:
				w.Header().Set("Content-Type", "application/json")
				w.Header().Set("Cache-Control", "no-store")
				json.NewEncoder(w).Encode(out)
			}
		})
	}
	read := func(area string, fn func() (any, error)) {
		handle("GET /"+area, "compliance:read", area, func(auth.Principal, *http.Request) (any, error) { return fn() })
	}
	read("report", func() (any, error) { return s.Report() })
	read("violations", func() (any, error) { return s.Violations(time.Time{}) })
	read("breaches", func() (any, error) { return s.Breaches() })
	read("holds", func() (any, error) { return s.Holds() })
	read("schedules", func() (any, error) { return s.Schedules() })
	read("rules", func() (any, error) { return s.Rules(), nil })

	type body struct {
		Resource, Reason, Description, ID string
		Subjects, Minutes                 int
		Discovered                        time.Time
	}
	write := func(pattern, area string, fn func(p auth.Principal, in body) (any, error)) {
		handle(pattern, "compliance:write", area, func(p auth.Principal, r *http.Request) (any, error) {
			in := body{Resource: r.URL.Query().Get("resource")}
			if r.Method == http.MethodPost {
				// Requiring the type keeps other sites' forms out.
				if r.Header.Get("Content-Type") != "application/json" {
					return nil, errors.New("governance: send application/json")
				}
				if err := json.NewDecoder(r.Body).Decode(&in); err != nil {
					return nil, err
				}
			}
			return fn(p, in)
		})
	}
	write("POST /holds", "holds", func(_ auth.Principal, in body) (any, error) {
		return true, s.PlaceHold(in.Resource, in.Reason)
	})
	write("DELETE /holds", "holds", func(_ auth.Principal, in body) (any, error) {
		return true, s.ReleaseHold(in.Resource)
	})
	write("POST /breaches", "breaches", func(_ auth.Principal, in body) (any, error) {
		return s.ReportBreach(in.Description, in.Subjects, in.Discovered)
	})
	write("POST /breakglass", "breakglass", func(p auth.Principal, in body) (any, error) {
		return s.RequestBreakGlass(p.ID, in.Resource, in.Reason, time.Duration(in.Minutes)*time.Minute)
	})
	write("POST /breakglass/approve", "breakglass-approval", func(p auth.Principal, in body) (any, error) {
		return s.ApproveBreakGlass(in.ID, p.ID)
	})
	return mux
}
