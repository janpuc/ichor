package csi

import (
	"encoding/json"
	"io"
	"net/http"

	"github.com/janpuc/ichor/pkg/engineclient"
)

// NewNodeAgentHandler exposes a tiny JSON-RPC HTTP bridge on the node DaemonSet
// with named-pool routing so the cluster controller and ichorctl can manage
// multiple isolated storage tiers (for example fast NVMe and slow HDD) per node.
func NewNodeAgentHandler(pools map[string]*engineclient.Client) http.Handler {
	resolvePool := func(name string) *engineclient.Client {
		if name != "" {
			if c, ok := pools[name]; ok {
				return c
			}
		}
		if c, ok := pools["default"]; ok {
			return c
		}
		for _, c := range pools {
			return c
		}
		return nil
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		eng := resolvePool("")
		if eng == nil {
			http.Error(w, "no pools configured", http.StatusServiceUnavailable)
			return
		}
		if _, err := eng.Ping(r.Context()); err != nil {
			http.Error(w, err.Error(), http.StatusServiceUnavailable)
			return
		}
		_, _ = w.Write([]byte("ok\n"))
	})
	mux.HandleFunc("/v1/pools", func(w http.ResponseWriter, r *http.Request) {
		out := make(map[string]engineclient.PoolInfo, len(pools))
		for name, cli := range pools {
			if info, err := cli.PoolInfo(r.Context()); err == nil {
				info.Pool = name
				out[name] = info
			}
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(out)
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
		poolName, _ := req["pool"].(string)
		eng := resolvePool(poolName)
		if eng == nil {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"ok":    false,
				"code":  "not_found",
				"error": "storage pool not found on node",
			})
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
