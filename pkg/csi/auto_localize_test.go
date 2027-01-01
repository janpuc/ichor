package csi

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/janpuc/ichor/pkg/engineclient"
)

type autoLocMockAgent struct {
	mu                 sync.Mutex
	vols               []engineclient.VolumeInfo
	poolCap            uint64
	poolAvail          uint64
	created            []string
	deleted            []string
	resyncPeers        []string
	peersSet           []string
	localizeAttempts   int
	failFirstLocalize  bool
	localizedEpoch     uint64
	localizedPeers     string
}

func (m *autoLocMockAgent) handler() http.Handler {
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
		case "pool_info":
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "data": map[string]any{
				"capacity_bytes":  m.poolCap,
				"available_bytes": m.poolAvail,
			}})
		case "create_volume":
			vid, _ := req["volume_id"].(string)
			m.created = append(m.created, vid)
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "data": map[string]any{"volume_id": vid}})
		case "delete_volume":
			vid, _ := req["volume_id"].(string)
			m.deleted = append(m.deleted, vid)
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "data": map[string]any{"deleted": true}})
		case "resync_peer":
			peer, _ := req["peer"].(string)
			m.resyncPeers = append(m.resyncPeers, peer)
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "data": map[string]any{"extents_rebuilt": 100, "bytes_sent": 409600}})
		case "drain_volume":
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "data": map[string]any{"drained_extents": 2}})
		case "set_peers":
			pstr, _ := req["peers"].(string)
			m.peersSet = append(m.peersSet, pstr)
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "data": map[string]any{}})
		case "localize_remote":
			m.localizeAttempts++
			if m.failFirstLocalize && m.localizeAttempts == 1 {
				_ = json.NewEncoder(w).Encode(map[string]any{"ok": false, "code": "retry", "error": "delta exceeds budget"})
				return
			}
			if ep, ok := req["epoch"].(float64); ok {
				m.localizedEpoch = uint64(ep)
			}
			m.localizedPeers, _ = req["peers"].(string)
			// Flip the mock volume on this node from remote to local ublk device!
			vid, _ := req["volume_id"].(string)
			for i := range m.vols {
				if m.vols[i].ID == vid {
					m.vols[i].RemoteHost = ""
					m.vols[i].RemotePort = 0
					m.vols[i].ReplMode = "async"
					m.vols[i].Epoch = m.localizedEpoch
					m.vols[i].LogicalBytes = 50 << 30
					m.vols[i].PhysicalBytes = 40 << 30
				}
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "data": map[string]any{
				"volume_id":     vid,
				"localized":     true,
				"already_local": false,
				"delta_extents": 3,
			}})
		default:
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "data": map[string]any{}})
		}
	})
}

func TestAutoLocalizeDwellHydrateLiveCutoverAndTrim(t *testing.T) {
	// Plex (40 GiB phys) has replicas on k8s-0 (20% full) and k8s-2 (50% full),
	// and is actively remote-attached on GPU node k8s-4 (120 GiB cap, 115 GiB free).
	agent0 := &autoLocMockAgent{
		poolCap:   200 << 30,
		poolAvail: 160 << 30, // 20% used
		vols: []engineclient.VolumeInfo{
			{ID: "vol-plex", SizeBytes: 80 << 30, Epoch: 2, ReplMode: "async", LogicalBytes: 50 << 30, PhysicalBytes: 40 << 30},
		},
	}
	agent2 := &autoLocMockAgent{
		poolCap:   200 << 30,
		poolAvail: 100 << 30, // 50% used (fuller -> should be trimmed first!)
		vols: []engineclient.VolumeInfo{
			{ID: "vol-plex", SizeBytes: 80 << 30, Epoch: 2, ReplMode: "async", LogicalBytes: 50 << 30, PhysicalBytes: 40 << 30},
		},
	}
	agent4 := &autoLocMockAgent{
		poolCap:           120 << 30,
		poolAvail:         115 << 30, // 4% used -> projected ~37.5% <= 75%
		failFirstLocalize: true,      // verify retry on code="retry"
		vols: []engineclient.VolumeInfo{
			{ID: "vol-plex", SizeBytes: 80 << 30, Epoch: 0, ReplMode: "remote", DevicePath: "/dev/ublkb2", RemoteHost: "192.168.69.20", RemotePort: 7424},
		},
	}

	srv0 := httptest.NewServer(agent0.handler())
	defer srv0.Close()
	srv2 := httptest.NewServer(agent2.handler())
	defer srv2.Close()
	srv4 := httptest.NewServer(agent4.handler())
	defer srv4.Close()

	now := time.Date(2027, 1, 1, 20, 0, 0, 0, time.UTC)
	drv := NewDriver(Config{
		Mode: "controller",
		AutoLocalize: AutoLocalizeConfig{
			Enabled:         true,
			DwellAfter:      10 * time.Minute,
			TrimEnabled:     true,
			TrimAfter:       1 * time.Hour,
			MaxPoolUsage:    0.75,
			MaxConcurrent:   1,
			MaxDeltaExtents: 512,
		},
		StaticPeers: []NodePeer{
			{NodeName: "k8s-0", AgentAddress: srv0.URL, ReplHost: "192.168.69.20", ReplPort: 7424, Client: engineclient.NewHTTP(srv0.URL)},
			{NodeName: "k8s-2", AgentAddress: srv2.URL, ReplHost: "192.168.69.22", ReplPort: 7424, Client: engineclient.NewHTTP(srv2.URL)},
			{NodeName: "k8s-4", AgentAddress: srv4.URL, ReplHost: "192.168.69.24", ReplPort: 7424, Client: engineclient.NewHTTP(srv4.URL)},
		},
	})
	drv.nowFunc = func() time.Time { return now }
	drv.volumes["vol-plex"] = &volumeRecord{
		ID:                 "vol-plex",
		Name:               "vol-plex",
		Pool:               DefaultPoolName,
		SizeBytes:          80 << 30,
		ReplMode:           "async",
		Replicas:           2,
		DesiredReplicas:    2,
		Compression:        true,
		AccessMode:         "RWO",
		TopologyMode:       "any",
		RemoteAttachPolicy: "auto-localize",
		PrimaryNode:        "k8s-0",
		ReplicaNodes:       []string{"k8s-2"},
		Epoch:              2,
		PublishedTo:        map[string]bool{"k8s-4": true},
	}

	// Tick 1 (t=0) & Tick 2 (t=5m): within 10m dwell window -> must NOT localize yet.
	drv.reconcileWitnessOnce(context.Background())
	now = now.Add(5 * time.Minute)
	drv.reconcileWitnessOnce(context.Background())
	time.Sleep(30 * time.Millisecond)
	agent4.mu.Lock()
	createdEarly := len(agent4.created)
	agent4.mu.Unlock()
	if createdEarly != 0 {
		t.Fatalf("must not start localization before 10m dwell window, created=%d", createdEarly)
	}

	// Tick 3 (t=11m): past 10m dwell -> hydrates k8s-4, retries localize_remote once, and flips local!
	now = now.Add(6 * time.Minute)
	drv.reconcileWitnessOnce(context.Background())

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		drv.mu.RLock()
		prim := drv.volumes["vol-plex"].PrimaryNode
		busy := drv.localizeInFlight["vol-plex"]
		drv.mu.RUnlock()
		if prim == "k8s-4" && !busy {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}

	drv.mu.RLock()
	rec := *drv.volumes["vol-plex"]
	drv.mu.RUnlock()
	if rec.PrimaryNode != "k8s-4" || rec.Epoch != 3 || rec.Replicas != 3 {
		t.Fatalf("expected live cutover onto k8s-4 at epoch 3 with 3 replicas, got prim=%s ep=%d reps=%d",
			rec.PrimaryNode, rec.Epoch, rec.Replicas)
	}
	agent4.mu.Lock()
	attempts := agent4.localizeAttempts
	agent4.mu.Unlock()
	if attempts != 2 {
		t.Fatalf("expected 2 localize_remote attempts (1 retry + 1 success), got %d", attempts)
	}

	// Tick 4 (t=+30m after cutover): within 1h TrimAfter cooldown -> must NOT trim yet.
	now = now.Add(30 * time.Minute)
	drv.reconcileWitnessOnce(context.Background())
	if drv.volumes["vol-plex"].Replicas != 3 {
		t.Fatalf("must not trim excess replica before 1h TrimAfter cooldown")
	}

	// Tick 5 (t=+65m after cutover): past 1h TrimAfter -> must trim fuller standby k8s-2 and keep k8s-0!
	now = now.Add(35 * time.Minute)
	drv.reconcileWitnessOnce(context.Background())
	drv.mu.RLock()
	finalRec := *drv.volumes["vol-plex"]
	drv.mu.RUnlock()
	if finalRec.PrimaryNode != "k8s-4" || finalRec.Replicas != 2 || len(finalRec.ReplicaNodes) != 1 || finalRec.ReplicaNodes[0] != "k8s-0" {
		t.Fatalf("expected excess replica k8s-2 trimmed leaving [k8s-4, k8s-0], got prim=%s reps=%v",
			finalRec.PrimaryNode, finalRec.ReplicaNodes)
	}
	agent2.mu.Lock()
	del2 := append([]string(nil), agent2.deleted...)
	agent2.mu.Unlock()
	if len(del2) != 1 || del2[0] != "vol-plex" {
		t.Fatalf("expected DeleteVolume called on trimmed victim k8s-2, got %v", del2)
	}
}

func TestAutoLocalizeRespectsNodeOptOutAndHeadroomGuard(t *testing.T) {
	agent0 := &autoLocMockAgent{
		poolCap:   200 << 30,
		poolAvail: 150 << 30,
		vols: []engineclient.VolumeInfo{
			{ID: "vol-optout", SizeBytes: 20 << 30, Epoch: 1, ReplMode: "async", LogicalBytes: 10 << 30, PhysicalBytes: 10 << 30},
			{ID: "vol-full", SizeBytes: 60 << 30, Epoch: 1, ReplMode: "async", LogicalBytes: 40 << 30, PhysicalBytes: 40 << 30},
			{ID: "vol-fallback", SizeBytes: 10 << 30, Epoch: 1, ReplMode: "async", LogicalBytes: 2 << 30, PhysicalBytes: 2 << 30},
		},
	}
	// k8s-3 has localize disabled on pool "fast" (incomplete node awaiting NVMe)
	agent3 := &autoLocMockAgent{
		poolCap:   92 << 30,
		poolAvail: 90 << 30,
		vols: []engineclient.VolumeInfo{
			{ID: "vol-optout", SizeBytes: 20 << 30, Epoch: 0, ReplMode: "remote", DevicePath: "/dev/ublkb0", RemoteHost: "192.168.69.20", RemotePort: 7424},
		},
	}
	// k8s-4 is too full for vol-full (40 GiB onto 100 GiB pool with only 45 GiB free -> 95% > 75%),
	// and vol-fallback has policy="fallback" (must never auto-localize).
	agent4 := &autoLocMockAgent{
		poolCap:   100 << 30,
		poolAvail: 45 << 30,
		vols: []engineclient.VolumeInfo{
			{ID: "vol-full", SizeBytes: 60 << 30, Epoch: 0, ReplMode: "remote", DevicePath: "/dev/ublkb1", RemoteHost: "192.168.69.20", RemotePort: 7424},
			{ID: "vol-fallback", SizeBytes: 10 << 30, Epoch: 0, ReplMode: "remote", DevicePath: "/dev/ublkb2", RemoteHost: "192.168.69.20", RemotePort: 7424},
		},
	}

	srv0 := httptest.NewServer(agent0.handler())
	defer srv0.Close()
	srv3 := httptest.NewServer(agent3.handler())
	defer srv3.Close()
	srv4 := httptest.NewServer(agent4.handler())
	defer srv4.Close()

	now := time.Date(2027, 1, 1, 20, 0, 0, 0, time.UTC)
	drv := NewDriver(Config{
		Mode: "controller",
		AutoLocalize: AutoLocalizeConfig{
			Enabled:       true,
			DwellAfter:    5 * time.Minute,
			TrimEnabled:   true,
			TrimAfter:     1 * time.Hour,
			MaxPoolUsage:  0.75,
			MaxConcurrent: 2,
		},
		StaticPeers: []NodePeer{
			{NodeName: "k8s-0", AgentAddress: srv0.URL, ReplHost: "192.168.69.20", ReplPort: 7424, Client: engineclient.NewHTTP(srv0.URL)},
			{NodeName: "k8s-3", AgentAddress: srv3.URL, ReplHost: "192.168.69.23", ReplPort: 7424, LocalizeDisabledPools: []string{"fast"}, Client: engineclient.NewHTTP(srv3.URL)},
			{NodeName: "k8s-4", AgentAddress: srv4.URL, ReplHost: "192.168.69.24", ReplPort: 7424, Client: engineclient.NewHTTP(srv4.URL)},
		},
	})
	drv.nowFunc = func() time.Time { return now }
	drv.volumes["vol-optout"] = &volumeRecord{
		ID: "vol-optout", Name: "vol-optout", Pool: "fast", SizeBytes: 20 << 30,
		ReplMode: "async", Replicas: 2, DesiredReplicas: 2, AccessMode: "RWO",
		TopologyMode: "any", RemoteAttachPolicy: "auto-localize",
		PrimaryNode: "k8s-0", ReplicaNodes: []string{"k8s-4"}, Epoch: 1,
		PublishedTo: map[string]bool{"k8s-3": true},
	}
	drv.volumes["vol-full"] = &volumeRecord{
		ID: "vol-full", Name: "vol-full", Pool: "fast", SizeBytes: 60 << 30,
		ReplMode: "async", Replicas: 2, DesiredReplicas: 2, AccessMode: "RWO",
		TopologyMode: "any", RemoteAttachPolicy: "auto-localize",
		PrimaryNode: "k8s-0", ReplicaNodes: []string{"k8s-3"}, Epoch: 1,
		PublishedTo: map[string]bool{"k8s-4": true},
	}
	drv.volumes["vol-fallback"] = &volumeRecord{
		ID: "vol-fallback", Name: "vol-fallback", Pool: "fast", SizeBytes: 10 << 30,
		ReplMode: "async", Replicas: 2, DesiredReplicas: 2, AccessMode: "RWO",
		TopologyMode: "any", RemoteAttachPolicy: "fallback",
		PrimaryNode: "k8s-0", ReplicaNodes: []string{"k8s-3"}, Epoch: 1,
		PublishedTo: map[string]bool{"k8s-4": true},
	}

	// Tick 1 + advance past 5m dwell + Tick 2
	drv.reconcileWitnessOnce(context.Background())
	now = now.Add(10 * time.Minute)
	drv.reconcileWitnessOnce(context.Background())
	time.Sleep(40 * time.Millisecond)

	agent3.mu.Lock()
	c3 := len(agent3.created)
	agent3.mu.Unlock()
	agent4.mu.Lock()
	c4 := len(agent4.created)
	agent4.mu.Unlock()
	if c3 != 0 || c4 != 0 {
		t.Fatalf("expected all 3 guarded volumes skipped, got created k8s-3=%d k8s-4=%d", c3, c4)
	}
}
