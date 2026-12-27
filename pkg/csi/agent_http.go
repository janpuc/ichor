package csi

import (
	"encoding/json"
	"io"
	"net/http"

	"github.com/janpuc/ichor/pkg/engineclient"
)

// NewNodeAgentHandler exposes a tiny JSON-RPC HTTP bridge on the node DaemonSet
// so the cluster controller and ichorctl can invoke operations on the local
// Blood ichor-engine daemon over the pod network.
func NewNodeAgentHandler(eng *engineclient.Client) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		if _, err := eng.Ping(r.Context()); err != nil {
			http.Error(w, err.Error(), http.StatusServiceUnavailable)
			return
		}
		_, _ = w.Write([]byte("ok\n"))
	})
	mux.HandleFunc("/v1/rpc", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		body, err := io.ReadAll(io.LimitReader(r.Body, 4<<20))
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		var req map[string]any
		if err := json.Unmarshal(body, &req); err != nil {
			http.Error(w, "invalid json", http.StatusBadRequest)
			return
		}
		var data json.RawMessage
		if err := eng.Call(r.Context(), req, &data); err != nil {
			code := "error"
			if ee, ok := err.(*engineclient.EngineError); ok {
				code = ee.Code
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"ok":    false,
				"code":  code,
				"error": err.Error(),
			})
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"ok":   true,
			"data": data,
		})
	})
	return mux
}
