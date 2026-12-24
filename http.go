package querywatch

import (
	"encoding/json"
	"net/http"
)

// SnapshotHandler serves the detector's JSON Snapshot (GET/HEAD only).
// Wrap it with your own auth middleware before exposing it on a server.
func (d *Detector) SnapshotHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			w.Header().Set("Allow", "GET, HEAD")
			http.Error(w, http.StatusText(http.StatusMethodNotAllowed), http.StatusMethodNotAllowed)
			return
		}
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.Header().Set("Cache-Control", "no-store")
		_ = json.NewEncoder(w).Encode(d.Snapshot())
	}
}

// ResetHandler clears the detector's alerts and dedup state (POST/DELETE only).
// Wrap it with your own auth middleware before exposing it on a server.
func (d *Detector) ResetHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost && r.Method != http.MethodDelete {
			w.Header().Set("Allow", "POST, DELETE")
			http.Error(w, http.StatusText(http.StatusMethodNotAllowed), http.StatusMethodNotAllowed)
			return
		}
		d.Reset()
		w.WriteHeader(http.StatusNoContent)
	}
}
