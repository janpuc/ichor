package csi

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/janpuc/ichor/pkg/engineclient"
)

type mockNodeAgent struct {
	mu          sync.Mutex
	vols        []engineclient.VolumeInfo
	peersSet    []string
	peersSetCnt int
	epochSet    uint64
	resyncPeers []string
}

func (m *mockNodeAgent) handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req map[string]any
		_ = json.NewDecoder(r.Body).Decode(&req)
		op, _ := req["op"].(string)

		m.mu.Lock()
		defer m.mu.Unlock()

		w.Header().Set("Content-Type", "application/json")
		switch op {
		case "list_volumes":
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "data": m.vols})
		case "set_epoch":
			if ep, ok := req["epoch"].(float64); ok {
				m.epochSet = uint64(ep)
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "data": map[string]any{"epoch": m.epochSet}})
		case "set_degraded":
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "data": map[string]any{"degraded": req["degraded"]}})
		case "set_peers":
			pstr, _ := req["peers"].(string)
			m.peersSetCnt++
			if pstr == "" {
				m.peersSet = nil
			} else {
				m.peersSet = []string{pstr}
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "data": map[string]any{"volume_id": req["volume_id"]}})
		case "resync_peer":
			pstr, _ := req["peer"].(string)
			m.resyncPeers = append(m.resyncPeers, pstr)
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "data": map[string]any{"extents_rebuilt": 42, "bytes_sent": 102400}})
		default:
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "data": map[string]any{}})
		}
	})
}

func TestWitnessAlignsPrimaryToLiveMountedReplica(t *testing.T) {
	// k8s-0 holds the active ublk mount while k8s-2 is standby,
	// yet the stale CRD still lists PrimaryNode=k8s-2.
	agent0 := &mockNodeAgent{
		vols: []engineclient.VolumeInfo{
			{ID: "vol-grafana", SizeBytes: 1 << 30, Epoch: 2, ReplMode: "async", DevicePath: "/dev/ublkb2"},
		},
	}
	agent2 := &mockNodeAgent{
		vols: []engineclient.VolumeInfo{
			{ID: "vol-grafana", SizeBytes: 1 << 30, Epoch: 1, ReplMode: "async", DevicePath: ""},
		},
	}
	srv0 := httptest.NewServer(agent0.handler())
	defer srv0.Close()
	srv2 := httptest.NewServer(agent2.handler())
	defer srv2.Close()

	drv := NewDriver(Config{
		Mode: "controller",
		StaticPeers: []NodePeer{
			{NodeName: "k8s-0", AgentAddress: srv0.URL, ReplHost: "192.168.69.20", ReplPort: 7420, Client: engineclient.NewHTTP(srv0.URL)},
			{NodeName: "k8s-2", AgentAddress: srv2.URL, ReplHost: "192.168.69.22", ReplPort: 7420, Client: engineclient.NewHTTP(srv2.URL)},
		},
	})
	drv.volumes["vol-grafana"] = &volumeRecord{
		ID:           "vol-grafana",
		Name:         "vol-grafana",
		Pool:         DefaultPoolName,
		SizeBytes:    1 << 30,
		ReplMode:     "async",
		Replicas:     2,
		Compression:  true,
		AccessMode:   "RWO",
		QuorumPolicy: "strict",
		PrimaryNode:  "k8s-2",
		ReplicaNodes: []string{"k8s-0"},
		Epoch:        1,
		PublishedTo:  map[string]bool{"k8s-0": true},
	}

	drv.reconcileWitnessOnce(context.Background())

	rec := drv.volumes["vol-grafana"]
	if rec.PrimaryNode != "k8s-0" {
		t.Fatalf("expected PrimaryNode aligned to k8s-0, got %s", rec.PrimaryNode)
	}
	if len(rec.ReplicaNodes) != 1 || rec.ReplicaNodes[0] != "k8s-2" {
		t.Fatalf("expected ReplicaNodes=[k8s-2], got %v", rec.ReplicaNodes)
	}
	// Must bump above max on-disk engine epoch (2) -> epoch 3
	if rec.Epoch != 3 || agent0.epochSet != 3 {
		t.Fatalf("expected epoch 3, got rec=%d engine=%d", rec.Epoch, agent0.epochSet)
	}
	if len(agent0.peersSet) != 1 || agent0.peersSet[0] != "192.168.69.22:7420" {
		t.Fatalf("expected k8s-0 peers=[192.168.69.22:7420], got %v", agent0.peersSet)
	}
	if agent2.peersSetCnt == 0 || len(agent2.peersSet) != 0 {
		t.Fatalf("expected standby k8s-2 peers cleared, got cnt=%d peers=%v", agent2.peersSetCnt, agent2.peersSet)
	}
	if len(agent0.resyncPeers) != 1 || agent0.resyncPeers[0] != "192.168.69.22:7420" {
		t.Fatalf("expected delta resync triggered to 192.168.69.22:7420, got %v", agent0.resyncPeers)
	}

	// Second cycle must be a complete no-op (zero extra promotions or resyncs)
	drv.reconcileWitnessOnce(context.Background())
	if rec.Epoch != 3 || len(agent0.resyncPeers) != 1 {
		t.Fatalf("expected second witness cycle to be a no-op, got epoch=%d resyncs=%d", rec.Epoch, len(agent0.resyncPeers))
	}
}
