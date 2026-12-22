package replica

import (
	"encoding/json"
	"net/http"
)

// AdminHandler serves operator endpoints for a Set, separate from
// HTTPHandler's member-to-member data plane (which a Set's own peers call,
// not an operator): a status dashboard can read, and a human or a script
// can trigger a manual promotion, under whatever path and auth this
// process already uses for admin access.
//
//	GET  /status   this member's full Status (including, on the primary,
//	               every replica's cursor, lag and reachability)
//	POST /promote  calls Set.Promote and returns the Status afterwards;
//	               only meaningful when Config.Epoch is nil (manual
//	               failover) — see Set.Promote's doc for the caveat
//
// Mount it under a prefix of your choosing, e.g.
// http.Handle("/replica/admin/", http.StripPrefix("/replica/admin", replica.AdminHandler(set))).
func AdminHandler(s *Set) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /status", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(s.Status())
	})
	mux.HandleFunc("POST /promote", func(w http.ResponseWriter, r *http.Request) {
		s.Promote()
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(s.Status())
	})
	return mux
}
