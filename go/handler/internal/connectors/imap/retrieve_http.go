package imap

import (
	"context"
	"encoding/json"
	"mime"
	"net/http"
	"time"

	"github.com/EdwardSalkeld/chatting/go/handler/internal/contracts"
)

func isLocalJSONRequest(r *http.Request) bool {
	mediaType, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	return err == nil && mediaType == "application/json" && r.Header.Get("Origin") == ""
}

// RegisterRetrieveRoute exposes a read-only fetch for a known ingress envelope ID.
// It returns attachments as references stored with putFile.
// Register only on the worker-facing loopback server, never the public UI.
func RegisterRetrieveRoute(mux *http.ServeMux, connector *Connector, putFile func(context.Context, []byte) (string, error)) {
	mux.HandleFunc("/api/imap/list", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		if !isLocalJSONRequest(r) {
			http.Error(w, "JSON required", http.StatusUnsupportedMediaType)
			return
		}
		var input struct {
			Start string `json:"start"`
			End   string `json:"end"`
			After string `json:"after"`
			Limit int    `json:"limit"`
		}
		decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096))
		decoder.DisallowUnknownFields()
		if err := decoder.Decode(&input); err != nil {
			http.Error(w, "invalid request", 400)
			return
		}
		start, err := time.Parse("2006-01-02", input.Start)
		if err != nil {
			http.Error(w, "invalid start date", 400)
			return
		}
		end, err := time.Parse("2006-01-02", input.End)
		if err != nil || end.Before(start) || end.Year() >= 9999 {
			http.Error(w, "invalid end date", 400)
			return
		}
		if input.Limit == 0 {
			input.Limit = 50
		}
		if input.Limit < 1 || input.Limit > 100 {
			http.Error(w, "invalid limit", 400)
			return
		}
		items, next, err := connector.List(r.Context(), start, end, input.After, input.Limit)
		if err != nil {
			http.Error(w, "message listing failed", 502)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "no-store")
		_ = json.NewEncoder(w).Encode(map[string]any{"messages": items, "next": next})
	})
	mux.HandleFunc("/api/imap/retrieve", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		if !isLocalJSONRequest(r) {
			http.Error(w, "JSON required", http.StatusUnsupportedMediaType)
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
		envelope, err = contracts.StoreAttachments(r.Context(), envelope, putFile)
		if err != nil {
			http.Error(w, "attachment storage failed", http.StatusBadGateway)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "no-store")
		_ = json.NewEncoder(w).Encode(envelope)
	})
}
