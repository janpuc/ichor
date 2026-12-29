package csi

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	csipb "github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/janpuc/ichor/pkg/engineclient"
)

type mockNodeAgent struct {
	mu           sync.Mutex
	vols         []engineclient.VolumeInfo
	peersSet     []string
	peersSetCnt  int
	epochSet     uint64
	degradedSet  *bool
	retargetHost string
	retargetPort uint16
	drainCnt     int
	resyncPeers  []string
	failResync   bool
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
			if deg, ok := req["degraded"].(bool); ok {
				b := deg
				m.degradedSet = &b
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "data": map[string]any{"degraded": req["degraded"]}})
		case "retarget_remote":
			if h, ok := req["remote_host"].(string); ok {
				m.retargetHost = h
			}
			if p, ok := req["remote_port"].(float64); ok {
				m.retargetPort = uint16(p)
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "data": map[string]any{"retargeted": true}})
		case "set_peers":
			pstr, _ := req["peers"].(string)
			m.peersSetCnt++
			if pstr == "" {
				m.peersSet = nil
			} else {
				m.peersSet = []string{pstr}
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "data": map[string]any{"volume_id": req["volume_id"]}})
		case "drain_volume":
			m.drainCnt++
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "data": map[string]any{"extents_drained": 5}})
		case "resync_peer":
			if m.failResync {
				_ = json.NewEncoder(w).Encode(map[string]any{"ok": false, "code": "net", "error": "injected resync failure"})
				return
			}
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

func TestControllerPublishSyncsFromOldPrimaryBeforePromotingReplica(t *testing.T) {
	// Pod moves from oldPrimary k8s-1 to secondary replica k8s-2.
	// ControllerPublishVolume must drain + delta-resync k8s-1 -> k8s-2 BEFORE promoting k8s-2.
	agent1 := &mockNodeAgent{
		vols: []engineclient.VolumeInfo{
			{ID: "vol-slskd", SizeBytes: 5 << 30, Epoch: 1, ReplMode: "async"},
		},
	}
	agent2 := &mockNodeAgent{
		vols: []engineclient.VolumeInfo{
			{ID: "vol-slskd", SizeBytes: 5 << 30, Epoch: 1, ReplMode: "async"},
		},
	}
	srv1 := httptest.NewServer(agent1.handler())
	defer srv1.Close()
	srv2 := httptest.NewServer(agent2.handler())
	defer srv2.Close()

	drv := NewDriver(Config{
		Mode: "controller",
		StaticPeers: []NodePeer{
			{NodeName: "k8s-1", AgentAddress: srv1.URL, ReplHost: "192.168.69.21", ReplPort: 7420, Client: engineclient.NewHTTP(srv1.URL)},
			{NodeName: "k8s-2", AgentAddress: srv2.URL, ReplHost: "192.168.69.22", ReplPort: 7420, Client: engineclient.NewHTTP(srv2.URL)},
		},
	})
	drv.volumes["vol-slskd"] = &volumeRecord{
		ID:           "vol-slskd",
		Name:         "vol-slskd",
		Pool:         DefaultPoolName,
		SizeBytes:    5 << 30,
		ReplMode:     "async",
		Replicas:     2,
		Compression:  true,
		AccessMode:   "RWO",
		QuorumPolicy: "strict",
		PrimaryNode:  "k8s-1",
		ReplicaNodes: []string{"k8s-2"},
		Epoch:        1,
		PublishedTo:  map[string]bool{},
	}

	capReq := &csipb.VolumeCapability{
		AccessType: &csipb.VolumeCapability_Mount{Mount: &csipb.VolumeCapability_MountVolume{FsType: "ext4"}},
		AccessMode: &csipb.VolumeCapability_AccessMode{Mode: csipb.VolumeCapability_AccessMode_SINGLE_NODE_WRITER},
	}

	// 1. If alive oldPrimary fails resync, ControllerPublishVolume must return Unavailable
	//    and refuse to promote or publish the stale replica.
	agent1.failResync = true
	_, err := drv.ControllerPublishVolume(context.Background(), &csipb.ControllerPublishVolumeRequest{
		VolumeId:         "vol-slskd",
		NodeId:           "k8s-2",
		VolumeCapability: capReq,
	})
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("expected codes.Unavailable on pre-promote resync failure, got %v", err)
	}
	if drv.volumes["vol-slskd"].PrimaryNode != "k8s-1" || len(drv.volumes["vol-slskd"].PublishedTo) != 0 {
		t.Fatalf("expected primary unchanged and PublishedTo rolled back, got prim=%s pub=%v",
			drv.volumes["vol-slskd"].PrimaryNode, drv.volumes["vol-slskd"].PublishedTo)
	}

	// 2. Once resync succeeds, k8s-1 drains + resyncs to k8s-2, then k8s-2 is promoted to epoch 2.
	agent1.failResync = false
	resp, err := drv.ControllerPublishVolume(context.Background(), &csipb.ControllerPublishVolumeRequest{
		VolumeId:         "vol-slskd",
		NodeId:           "k8s-2",
		VolumeCapability: capReq,
	})
	if err != nil {
		t.Fatalf("unexpected error on publish: %v", err)
	}
	if agent1.drainCnt < 2 || len(agent1.resyncPeers) != 1 || agent1.resyncPeers[0] != "192.168.69.22:7420" {
		t.Fatalf("expected k8s-1 drain + resync to 192.168.69.22:7420, got drain=%d resync=%v", agent1.drainCnt, agent1.resyncPeers)
	}
	if drv.volumes["vol-slskd"].PrimaryNode != "k8s-2" || agent2.epochSet != 2 || resp.PublishContext["epoch"] != "2" {
		t.Fatalf("expected k8s-2 promoted at epoch 2, got prim=%s engineEp=%d ctx=%v",
			drv.volumes["vol-slskd"].PrimaryNode, agent2.epochSet, resp.PublishContext)
	}
}

func TestControllerPublishAndWitnessHealFencedPrimaryEpoch(t *testing.T) {
	// Standby k8s-0 is at epoch 2 while primary k8s-2 is at epoch 1.
	// Both ControllerPublishVolume and reconcileWitnessOnce must bump k8s-2 to epoch 3.
	agent0 := &mockNodeAgent{
		vols: []engineclient.VolumeInfo{
			{ID: "vol-qui", SizeBytes: 2 << 30, Epoch: 2, ReplMode: "sync"},
		},
	}
	agent2 := &mockNodeAgent{
		vols: []engineclient.VolumeInfo{
			{ID: "vol-qui", SizeBytes: 2 << 30, Epoch: 1, ReplMode: "sync", DevicePath: "/dev/ublkb3"},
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
	drv.volumes["vol-qui"] = &volumeRecord{
		ID:           "vol-qui",
		Name:         "vol-qui",
		Pool:         DefaultPoolName,
		SizeBytes:    2 << 30,
		ReplMode:     "sync",
		Replicas:     2,
		Compression:  true,
		AccessMode:   "RWO",
		QuorumPolicy: "strict",
		PrimaryNode:  "k8s-2",
		ReplicaNodes: []string{"k8s-0"},
		Epoch:        1,
		PublishedTo:  map[string]bool{},
	}

	capReq := &csipb.VolumeCapability{
		AccessType: &csipb.VolumeCapability_Mount{Mount: &csipb.VolumeCapability_MountVolume{FsType: "ext4"}},
		AccessMode: &csipb.VolumeCapability_AccessMode{Mode: csipb.VolumeCapability_AccessMode_SINGLE_NODE_WRITER},
	}
	resp, err := drv.ControllerPublishVolume(context.Background(), &csipb.ControllerPublishVolumeRequest{
		VolumeId:         "vol-qui",
		NodeId:           "k8s-2",
		VolumeCapability: capReq,
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if agent2.epochSet != 3 || drv.volumes["vol-qui"].Epoch != 3 || resp.PublishContext["epoch"] != "3" {
		t.Fatalf("expected k8s-2 healed to epoch 3, got engine=%d rec=%d ctx=%v",
			agent2.epochSet, drv.volumes["vol-qui"].Epoch, resp.PublishContext)
	}

	// Now simulate standby jumping ahead to epoch 4 while k8s-2 is mounted at epoch 3:
	// witness Case 0b must heal k8s-2 to epoch 5.
	agent0.vols[0].Epoch = 4
	agent2.vols[0].Epoch = 3
	drv.reconcileWitnessOnce(context.Background())
	if agent2.epochSet != 5 || drv.volumes["vol-qui"].Epoch != 5 {
		t.Fatalf("expected witness to heal fenced primary to epoch 5, got engine=%d rec=%d",
			agent2.epochSet, drv.volumes["vol-qui"].Epoch)
	}
}

func TestWitnessClearsStandbyPeersAfterOfflineRecovery(t *testing.T) {
	// Primary k8s-1 is online while standby k8s-2 is temporarily offline (returns 500).
	// Witness must NOT cache peersSynced until k8s-2 comes back and receives SetPeers(nil).
	agent1 := &mockNodeAgent{
		vols: []engineclient.VolumeInfo{
			{ID: "vol-atuin", SizeBytes: 1 << 30, Epoch: 4, ReplMode: "sync"},
		},
	}
	agent2 := &mockNodeAgent{
		vols: []engineclient.VolumeInfo{
			{ID: "vol-atuin", SizeBytes: 1 << 30, Epoch: 4, ReplMode: "sync"},
		},
		peersSet: []string{"192.168.69.21:7420"},
	}
	k8s2Down := true
	var downMu sync.Mutex
	srv1 := httptest.NewServer(agent1.handler())
	defer srv1.Close()
	srv2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		downMu.Lock()
		down := k8s2Down
		downMu.Unlock()
		if down {
			http.Error(w, "replaying wal", http.StatusServiceUnavailable)
			return
		}
		agent2.handler().ServeHTTP(w, r)
	}))
	defer srv2.Close()

	drv := NewDriver(Config{
		Mode: "controller",
		StaticPeers: []NodePeer{
			{NodeName: "k8s-1", AgentAddress: srv1.URL, ReplHost: "192.168.69.21", ReplPort: 7420, Client: engineclient.NewHTTP(srv1.URL)},
			{NodeName: "k8s-2", AgentAddress: srv2.URL, ReplHost: "192.168.69.22", ReplPort: 7420, Client: engineclient.NewHTTP(srv2.URL)},
		},
	})
	drv.volumes["vol-atuin"] = &volumeRecord{
		ID:           "vol-atuin",
		Name:         "vol-atuin",
		Pool:         DefaultPoolName,
		SizeBytes:    1 << 30,
		ReplMode:     "sync",
		Replicas:     2,
		Compression:  true,
		AccessMode:   "RWO",
		QuorumPolicy: "auto-failover",
		PrimaryNode:  "k8s-1",
		ReplicaNodes: []string{"k8s-2"},
		Epoch:        4,
		PublishedTo:  map[string]bool{},
	}

	// Tick 1: k8s-2 is down -> k8s-1 gets SetPeers, but peersSynced must NOT be cached yet
	drv.reconcileWitnessOnce(context.Background())
	if _, cached := drv.peersSynced["vol-atuin"]; cached {
		t.Fatalf("peersSynced must not be cached while replica k8s-2 is offline")
	}

	// Tick 2: k8s-2 recovers -> witness must clear k8s-2's stale peers and then cache peersSynced
	downMu.Lock()
	k8s2Down = false
	downMu.Unlock()
	drv.reconcileWitnessOnce(context.Background())
	if agent2.peersSetCnt == 0 || len(agent2.peersSet) != 0 {
		t.Fatalf("expected stale standby k8s-2 peers cleared on recovery, got cnt=%d peers=%v",
			agent2.peersSetCnt, agent2.peersSet)
	}
	if _, cached := drv.peersSynced["vol-atuin"]; !cached {
		t.Fatalf("expected peersSynced cached once all replicas cleared")
	}
}

func TestWitnessDegradesPrimaryWhenStandbyConfirmedDownAndRetargetsRemote(t *testing.T) {
	// 1. Primary k8s-0 is alive, standby k8s-1 goes down for 4 strikes -> Case 1b degrades k8s-0.
	//    When k8s-1 returns -> Case 2 delta-resyncs and restores degraded=false.
	agent0 := &mockNodeAgent{
		vols: []engineclient.VolumeInfo{
			{ID: "vol-sync", SizeBytes: 1 << 30, Epoch: 2, ReplMode: "sync", DevicePath: "/dev/ublkb1"},
		},
	}
	agent1 := &mockNodeAgent{
		vols: []engineclient.VolumeInfo{
			{ID: "vol-sync", SizeBytes: 1 << 30, Epoch: 2, ReplMode: "sync"},
		},
	}
	agent2 := &mockNodeAgent{vols: []engineclient.VolumeInfo{}}

	var downMu sync.Mutex
	k8s1Down := true
	k8s0Down := false

	srv0 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		downMu.Lock()
		d := k8s0Down
		downMu.Unlock()
		if d {
			http.Error(w, "down", http.StatusServiceUnavailable)
			return
		}
		agent0.handler().ServeHTTP(w, r)
	}))
	defer srv0.Close()
	srv1 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		downMu.Lock()
		d := k8s1Down
		downMu.Unlock()
		if d {
			http.Error(w, "rebooting", http.StatusServiceUnavailable)
			return
		}
		agent1.handler().ServeHTTP(w, r)
	}))
	defer srv1.Close()
	srv2 := httptest.NewServer(agent2.handler())
	defer srv2.Close()

	drv := NewDriver(Config{
		Mode: "controller",
		StaticPeers: []NodePeer{
			{NodeName: "k8s-0", AgentAddress: srv0.URL, ReplHost: "192.168.69.20", ReplPort: 7420, Client: engineclient.NewHTTP(srv0.URL)},
			{NodeName: "k8s-1", AgentAddress: srv1.URL, ReplHost: "192.168.69.21", ReplPort: 7420, Client: engineclient.NewHTTP(srv1.URL)},
			{NodeName: "k8s-2", AgentAddress: srv2.URL, ReplHost: "192.168.69.22", ReplPort: 7420, Client: engineclient.NewHTTP(srv2.URL)},
		},
	})
	drv.volumes["vol-sync"] = &volumeRecord{
		ID:           "vol-sync",
		Name:         "vol-sync",
		Pool:         DefaultPoolName,
		SizeBytes:    1 << 30,
		ReplMode:     "sync",
		Replicas:     2,
		Compression:  true,
		AccessMode:   "RWO",
		QuorumPolicy: "auto-failover",
		PrimaryNode:  "k8s-0",
		ReplicaNodes: []string{"k8s-1"},
		Epoch:        2,
		PublishedTo:  map[string]bool{"k8s-2": true},
	}

	// 3 ticks: not confirmed down yet (< 4 strikes)
	for i := 0; i < 3; i++ {
		drv.reconcileWitnessOnce(context.Background())
	}
	if drv.volumes["vol-sync"].Degraded {
		t.Fatalf("expected volume not degraded before 4 strikes")
	}

	// 4th tick: standby k8s-1 confirmed down -> Case 1b must enable degraded writes on k8s-0
	drv.reconcileWitnessOnce(context.Background())
	if !drv.volumes["vol-sync"].Degraded || agent0.degradedSet == nil || !*agent0.degradedSet {
		t.Fatalf("expected Case 1b to enable degraded mode on k8s-0")
	}

	// Standby k8s-1 returns -> Case 2 must delta-resync and clear degraded mode
	downMu.Lock()
	k8s1Down = false
	downMu.Unlock()
	drv.reconcileWitnessOnce(context.Background())
	if drv.volumes["vol-sync"].Degraded || agent0.degradedSet == nil || *agent0.degradedSet || len(agent0.resyncPeers) == 0 {
		t.Fatalf("expected Case 2 to resync k8s-1 and clear degraded mode, degraded=%v resync=%v",
			drv.volumes["vol-sync"].Degraded, agent0.resyncPeers)
	}

	// 2. Now primary k8s-0 goes down for 4 strikes -> Case 1 promotes k8s-1 AND retargets remote node k8s-2!
	downMu.Lock()
	k8s0Down = true
	downMu.Unlock()
	for i := 0; i < 4; i++ {
		drv.reconcileWitnessOnce(context.Background())
	}
	if drv.volumes["vol-sync"].PrimaryNode != "k8s-1" {
		t.Fatalf("expected failover to k8s-1, got %s", drv.volumes["vol-sync"].PrimaryNode)
	}
	if agent2.retargetHost != "192.168.69.21" || agent2.retargetPort != 7420 {
		t.Fatalf("expected remote node k8s-2 retargeted to 192.168.69.21:7420, got %s:%d",
			agent2.retargetHost, agent2.retargetPort)
	}
}
