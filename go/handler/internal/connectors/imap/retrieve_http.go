package imap

import (
	"encoding/json"
	"net/http"
)

// RegisterRetrieveRoute exposes a read-only fetch for a known ingress envelope ID.
// Register only on the worker-facing loopback server, never the public UI.
func RegisterRetrieveRoute(mux *http.ServeMux, connector *Connector) {
	mux.HandleFunc("/api/imap/retrieve", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		var input struct {
			ID string `json:"id"`
		}
		decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096))
		decoder.DisallowUnknownFields()
		if err := decoder.Decode(&input); err != nil {
			http.Error(w, "invalid request", http.StatusBadRequest)
			return
		}
		envelope, err := connector.Retrieve(r.Context(), input.ID)
		if err != nil {
			http.Error(w, "message retrieval failed", http.StatusBadGateway)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "no-store")
		_ = json.NewEncoder(w).Encode(envelope)
	})
}
