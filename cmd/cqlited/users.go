package main

import (
	"context"
	"errors"
	"log"
	"net"
	"net/http"
	"time"

	db "github.com/oarkflow/cqlite"
	"github.com/oarkflow/cqlite/auditlog"
	"github.com/oarkflow/cqlite/auth"
	"github.com/oarkflow/cqlite/observe"
	"github.com/oarkflow/cqlite/server/httpapi"
)

// sqlAudit puts executed statements on the audit chain: the statement text as
// sent, so literals in it are recorded; bound parameter values are not.
type sqlAudit struct{ s *auth.Service }

func (a sqlAudit) LogAudit(e db.AuditEvent) {
	outcome := auditlog.Allowed
	if e.Err != "" {
		outcome = auditlog.Failed
	}
	if err := a.s.Record("database", "sql:"+e.Action, "sql/db", outcome, map[string]string{"sql": e.SQL}); err != nil {
		log.Printf("audit: %v", err)
	}
}

// usersHandler serves the SQL API to users who logged in. /query needs the
// sql:query permission on sql/db and /exec needs sql:exec; row policies then
// apply to the user's roles, with session.user set to the user's name.
func usersHandler(srv *httpapi.Server, identity *auth.Service) http.Handler {
	srv.VerifyToken = func(token string) bool {
		_, err := identity.Token(token)
		return err == nil
	}
	srv.SessionResolver = func(r *http.Request) (*db.SessionConfig, error) {
		p, err := identity.Request(r)
		if err != nil {
			return nil, err
		}
		action := "sql:query"
		if r.URL.Path != "/query" {
			action = "sql:exec"
		}
		if err := identity.Authorize(r.Context(), p, action, "sql/db"); err != nil {
			return nil, err
		}
		return &db.SessionConfig{Roles: append([]string(nil), p.Roles...), Values: map[string]any{"user": p.ID}}, nil
	}

	metrics := observe.NewRegistry()
	limit := observe.NewLimiter(1, 10, 0) // logins per client
	mux := http.NewServeMux()
	mux.Handle("/", srv.Handler())
	mux.Handle("/login", limit.Middleware(identity.LoginHandler(), nil))
	mux.HandleFunc("/metrics", func(w http.ResponseWriter, r *http.Request) {
		p, err := identity.Request(r)
		if err == nil {
			err = identity.Users.Authorize(r.Context(), p, "ops:metrics", "ops/metrics")
		}
		if err != nil {
			status := http.StatusForbidden
			if errors.Is(err, auth.ErrUnauthenticated) || errors.Is(err, auth.ErrToken) {
				status = http.StatusUnauthorized
			}
			http.Error(w, http.StatusText(status), status)
			return
		}
		metrics.Handler().ServeHTTP(w, r)
	})
	var health observe.Health
	health.Check("audit", func(context.Context) error { identity.Log.Head(); return nil })
	mux.Handle("/readyz", &health)
	return metrics.Middleware(mux, nil)
}

// serveWithUsers runs usersHandler on the server's address until ctx ends.
func serveWithUsers(srv *httpapi.Server, identity *auth.Service) func(context.Context) error {
	return func(ctx context.Context) error {
		ln, err := net.Listen("tcp", srv.Addr)
		if err != nil {
			return err
		}
		hs := &http.Server{Handler: usersHandler(srv, identity), TLSConfig: srv.TLSConfig, ReadHeaderTimeout: 10 * time.Second}
		go func() {
			<-ctx.Done()
			shutdown, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			_ = hs.Shutdown(shutdown)
		}()
		if srv.TLSConfig != nil {
			err = hs.ServeTLS(ln, "", "")
		} else {
			err = hs.Serve(ln)
		}
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	}
}
