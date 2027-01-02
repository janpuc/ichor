package csi

import (
	"fmt"
	"net/http"
	"sync"
)

// Metrics exports lightweight Prometheus metrics for the CSI controller and node shim.
type Metrics struct {
	mu               sync.Mutex
	csiCalls         map[string]uint64
	csiErrors        map[string]uint64
	volumes          int
	snapshots        int
	corruptPrimaries int
	statusWrites     func() uint64
}

func NewMetrics(statusWritesFn func() uint64) *Metrics {
	return &Metrics{
		csiCalls:     make(map[string]uint64),
		csiErrors:    make(map[string]uint64),
		statusWrites: statusWritesFn,
	}
}

func (m *Metrics) Observe(rpc string, err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.csiCalls[rpc]++
	if err != nil {
		m.csiErrors[rpc]++
	}
}

func (m *Metrics) SetCounts(volumes, snapshots int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.volumes = volumes
	m.snapshots = snapshots
}

func (m *Metrics) SetCorruptPrimaries(n int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.corruptPrimaries = n
}

func (m *Metrics) ServeHTTP(w http.ResponseWriter, _ *http.Request) {
	m.mu.Lock()
	defer m.mu.Unlock()
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	fmt.Fprintf(w, "# HELP ichor_csi_volumes_total Active CSI volumes tracked by controller\n")
	fmt.Fprintf(w, "# TYPE ichor_csi_volumes_total gauge\n")
	fmt.Fprintf(w, "ichor_csi_volumes_total %d\n", m.volumes)
	fmt.Fprintf(w, "# HELP ichor_csi_snapshots_total Active CSI snapshots tracked by controller\n")
	fmt.Fprintf(w, "# TYPE ichor_csi_snapshots_total gauge\n")
	fmt.Fprintf(w, "ichor_csi_snapshots_total %d\n", m.snapshots)
	fmt.Fprintf(w, "# HELP ichor_witness_corrupt_primaries Volumes whose primary hit corrupt/bitrot during drift resync and is quarantined\n")
	fmt.Fprintf(w, "# TYPE ichor_witness_corrupt_primaries gauge\n")
	fmt.Fprintf(w, "ichor_witness_corrupt_primaries %d\n", m.corruptPrimaries)
	if m.statusWrites != nil {
		fmt.Fprintf(w, "# HELP ichor_controller_crd_status_patches_total Total zero-churn CRD status patches\n")
		fmt.Fprintf(w, "# TYPE ichor_controller_crd_status_patches_total counter\n")
		fmt.Fprintf(w, "ichor_controller_crd_status_patches_total %d\n", m.statusWrites())
	}
	fmt.Fprintf(w, "# HELP ichor_csi_requests_total Total CSI RPC invocations\n")
	fmt.Fprintf(w, "# TYPE ichor_csi_requests_total counter\n")
	for rpc, cnt := range m.csiCalls {
		fmt.Fprintf(w, "ichor_csi_requests_total{method=%q} %d\n", rpc, cnt)
	}
	fmt.Fprintf(w, "# HELP ichor_csi_errors_total Total CSI RPC errors\n")
	fmt.Fprintf(w, "# TYPE ichor_csi_errors_total counter\n")
	for rpc, cnt := range m.csiErrors {
		fmt.Fprintf(w, "ichor_csi_errors_total{method=%q} %d\n", rpc, cnt)
	}
}
