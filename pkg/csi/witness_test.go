package csi

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	csipb "github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"

	"github.com/janpuc/ichor/pkg/api/v1alpha1"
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

	// 1st tick: standby k8s-1 unreachable -> Case 1b enables degraded writes immediately
	// (inside the engine's 20s sync retry window) while primary failover still requires 4 strikes.
	drv.reconcileWitnessOnce(context.Background())
	if !drv.volumes["vol-sync"].Degraded || agent0.degradedSet == nil || !*agent0.degradedSet {
		t.Fatalf("expected Case 1b to enable degraded mode on k8s-0 on strike 1")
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

	// 2. Now primary k8s-0 goes down: must NOT fail over on ticks 1..3, only on tick 4!
	downMu.Lock()
	k8s0Down = true
	downMu.Unlock()
	for i := 0; i < 3; i++ {
		drv.reconcileWitnessOnce(context.Background())
		if drv.volumes["vol-sync"].PrimaryNode != "k8s-0" {
			t.Fatalf("primary failover must wait for 4 strikes, promoted early on tick %d", i+1)
		}
	}
	drv.reconcileWitnessOnce(context.Background())
	if drv.volumes["vol-sync"].PrimaryNode != "k8s-1" {
		t.Fatalf("expected failover to k8s-1 on strike 4, got %s", drv.volumes["vol-sync"].PrimaryNode)
	}
	if agent2.retargetHost != "192.168.69.21" || agent2.retargetPort != 7420 {
		t.Fatalf("expected remote node k8s-2 retargeted to 192.168.69.21:7420, got %s:%d",
			agent2.retargetHost, agent2.retargetPort)
	}
}

func TestControllerPublishClearsStalePublishedToWhenOldNodeUnmounted(t *testing.T) {
	// Simulate post-reboot stale PublishedTo["k8s-0"] when k8s-0 no longer holds a ublk device.
	agent0 := &mockNodeAgent{
		vols: []engineclient.VolumeInfo{
			{ID: "vol-graf", SizeBytes: 1 << 30, Epoch: 2, ReplMode: "async", DevicePath: ""},
		},
	}
	agent2 := &mockNodeAgent{
		vols: []engineclient.VolumeInfo{
			{ID: "vol-graf", SizeBytes: 1 << 30, Epoch: 2, ReplMode: "async", DevicePath: ""},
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
	drv.volumes["vol-graf"] = &volumeRecord{
		ID:           "vol-graf",
		Name:         "vol-graf",
		Pool:         DefaultPoolName,
		SizeBytes:    1 << 30,
		ReplMode:     "async",
		Replicas:     2,
		Compression:  true,
		AccessMode:   "RWO",
		QuorumPolicy: "strict",
		PrimaryNode:  "k8s-0",
		ReplicaNodes: []string{"k8s-2"},
		Epoch:        2,
		PublishedTo:  map[string]bool{"k8s-0": true},
	}

	capReq := &csipb.VolumeCapability{
		AccessType: &csipb.VolumeCapability_Mount{Mount: &csipb.VolumeCapability_MountVolume{FsType: "ext4"}},
		AccessMode: &csipb.VolumeCapability_AccessMode{Mode: csipb.VolumeCapability_AccessMode_SINGLE_NODE_WRITER},
	}

	// 1. If k8s-0 genuinely has DevicePath live, RWO exclusivity must still return FailedPrecondition
	agent0.vols[0].DevicePath = "/dev/ublkb1"
	_, err := drv.ControllerPublishVolume(context.Background(), &csipb.ControllerPublishVolumeRequest{
		VolumeId:         "vol-graf",
		NodeId:           "k8s-2",
		VolumeCapability: capReq,
	})
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("expected FailedPrecondition while k8s-0 holds live mount, got %v", err)
	}

	// 2. Once k8s-0 reports DevicePath == "", stale PublishedTo must auto-clear and publish succeeds!
	agent0.vols[0].DevicePath = ""
	resp, err := drv.ControllerPublishVolume(context.Background(), &csipb.ControllerPublishVolumeRequest{
		VolumeId:         "vol-graf",
		NodeId:           "k8s-2",
		VolumeCapability: capReq,
	})
	if err != nil {
		t.Fatalf("expected stale PublishedTo cleared cleanly, got %v", err)
	}
	if resp.PublishContext["primaryNode"] != "k8s-2" || drv.volumes["vol-graf"].PublishedTo["k8s-0"] {
		t.Fatalf("expected k8s-2 published and stale k8s-0 cleared, ctx=%v pub=%v",
			resp.PublishContext, drv.volumes["vol-graf"].PublishedTo)
	}
}

func TestWitnessAlignsPrimaryToLiveRemoteAttachTarget(t *testing.T) {
	// Reproduces gatus-sidecar-data remote-attach drift:
	// CRD thinks PrimaryNode=k8s-0, ReplicaNodes=[k8s-1], while k8s-2 holds a
	// remote-attached ublk device actively writing to k8s-1 (192.168.69.21:7420).
	// Witness must promote k8s-1 to primary, restore k8s-1's peer list, clear
	// k8s-0's peers, and delta-resync k8s-1 -> k8s-0 with zero pod restarts.
	agent0 := &mockNodeAgent{
		vols: []engineclient.VolumeInfo{
			{ID: "vol-gatus", SizeBytes: 5 << 30, Epoch: 5, ReplMode: "sync"},
		},
	}
	agent1 := &mockNodeAgent{
		vols: []engineclient.VolumeInfo{
			{ID: "vol-gatus", SizeBytes: 5 << 30, Epoch: 5, ReplMode: "sync"},
		},
	}
	agent2 := &mockNodeAgent{
		vols: []engineclient.VolumeInfo{
			{ID: "vol-gatus", SizeBytes: 5 << 30, Epoch: 0, ReplMode: "remote", DevicePath: "/dev/ublkb9", RemoteHost: "192.168.69.21", RemotePort: 7420},
		},
	}
	srv0 := httptest.NewServer(agent0.handler())
	defer srv0.Close()
	srv1 := httptest.NewServer(agent1.handler())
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
	drv.volumes["vol-gatus"] = &volumeRecord{
		ID:           "vol-gatus",
		Name:         "vol-gatus",
		Pool:         DefaultPoolName,
		SizeBytes:    5 << 30,
		ReplMode:     "sync",
		Replicas:     2,
		Compression:  true,
		AccessMode:   "RWO",
		QuorumPolicy: "auto-failover",
		PrimaryNode:  "k8s-0",
		ReplicaNodes: []string{"k8s-1"},
		Epoch:        5,
		PublishedTo:  map[string]bool{"k8s-2": true},
	}

	drv.reconcileWitnessOnce(context.Background())

	rec := drv.volumes["vol-gatus"]
	if rec.PrimaryNode != "k8s-1" {
		t.Fatalf("expected witness to promote live remote-attach target k8s-1, got %s", rec.PrimaryNode)
	}
	if rec.Epoch != 6 || agent1.epochSet != 6 {
		t.Fatalf("expected epoch 6 on k8s-1, got rec=%d engine=%d", rec.Epoch, agent1.epochSet)
	}
	if len(agent1.peersSet) != 1 || agent1.peersSet[0] != "192.168.69.20:7420" {
		t.Fatalf("expected k8s-1 peers=[192.168.69.20:7420], got %v", agent1.peersSet)
	}
	if agent0.peersSetCnt == 0 || len(agent0.peersSet) != 0 {
		t.Fatalf("expected standby k8s-0 peers cleared, got cnt=%d peers=%v", agent0.peersSetCnt, agent0.peersSet)
	}
	if len(agent1.resyncPeers) != 1 || agent1.resyncPeers[0] != "192.168.69.20:7420" {
		t.Fatalf("expected delta resync triggered k8s-1 -> 192.168.69.20:7420, got %v", agent1.resyncPeers)
	}

	// Second cycle must be a no-op (no duplicate promotions or resyncs)
	drv.reconcileWitnessOnce(context.Background())
	if rec.Epoch != 6 || len(agent1.resyncPeers) != 1 {
		t.Fatalf("expected second witness cycle to be a no-op, got epoch=%d resyncs=%d", rec.Epoch, len(agent1.resyncPeers))
	}
}

func TestWitnessAutoHealsAsyncStandbyDriftAfterPrimaryRestart(t *testing.T) {
	// Simulates a primary engine restarting mid-async-flush (e.g. OOMKill):
	// both nodes stay healthy, primary has 12 GiB logical bytes, standby has 10 GiB.
	// Tick 1 records drift strike 1 without resyncing prematurely (normal async lag).
	// Tick 2 triggers delta-resync automatically and invalidates peersSynced.
	agent0 := &mockNodeAgent{
		vols: []engineclient.VolumeInfo{
			{ID: "vol-paseo", SizeBytes: 20 << 30, Epoch: 1, ReplMode: "async", LogicalBytes: 12 << 30},
		},
	}
	agent1 := &mockNodeAgent{
		vols: []engineclient.VolumeInfo{
			{ID: "vol-paseo", SizeBytes: 20 << 30, Epoch: 1, ReplMode: "async", LogicalBytes: 10 << 30},
		},
	}
	srv0 := httptest.NewServer(agent0.handler())
	defer srv0.Close()
	srv1 := httptest.NewServer(agent1.handler())
	defer srv1.Close()

	drv := NewDriver(Config{
		Mode: "controller",
		StaticPeers: []NodePeer{
			{NodeName: "k8s-0", AgentAddress: srv0.URL, ReplHost: "192.168.69.20", ReplPort: 7420, Client: engineclient.NewHTTP(srv0.URL)},
			{NodeName: "k8s-1", AgentAddress: srv1.URL, ReplHost: "192.168.69.21", ReplPort: 7420, Client: engineclient.NewHTTP(srv1.URL)},
		},
	})
	drv.volumes["vol-paseo"] = &volumeRecord{
		ID:           "vol-paseo",
		Name:         "vol-paseo",
		Pool:         DefaultPoolName,
		SizeBytes:    20 << 30,
		ReplMode:     "async",
		Replicas:     2,
		Compression:  true,
		AccessMode:   "RWO",
		QuorumPolicy: "strict",
		PrimaryNode:  "k8s-0",
		ReplicaNodes: []string{"k8s-1"},
		Epoch:        1,
	}

	// Tick 1: single strike must NOT fire resync yet
	drv.reconcileWitnessOnce(context.Background())
	time.Sleep(20 * time.Millisecond)
	agent0.mu.Lock()
	c1 := len(agent0.resyncPeers)
	agent0.mu.Unlock()
	if c1 != 0 {
		t.Fatalf("expected 0 resyncs on first drift tick, got %d", c1)
	}

	// Tick 2: sustained drift triggers async delta-resync goroutine
	drv.reconcileWitnessOnce(context.Background())
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		agent0.mu.Lock()
		n := len(agent0.resyncPeers)
		agent0.mu.Unlock()
		if n == 1 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	agent0.mu.Lock()
	got := append([]string(nil), agent0.resyncPeers...)
	agent0.mu.Unlock()
	if len(got) != 1 || got[0] != "192.168.69.21:7420" {
		t.Fatalf("expected drift auto-resync k8s-0 -> 192.168.69.21:7420, got %v", got)
	}
}

func TestControllerPublishRefusesWhenUnlistedReplicaStillMounted(t *testing.T) {
	// Reproduces Issue 4 trigger: PublishedTo is empty (e.g. after controller failover),
	// yet k8s-1 still holds an active local ublk mount. ControllerPublishVolume(k8s-2)
	// must return FailedPrecondition instead of promoting k8s-2 mid-detach.
	agent1 := &mockNodeAgent{
		vols: []engineclient.VolumeInfo{
			{ID: "vol-thelounge", SizeBytes: 1 << 30, Epoch: 3, ReplMode: "sync", DevicePath: "/dev/ublkb5"},
		},
	}
	agent2 := &mockNodeAgent{
		vols: []engineclient.VolumeInfo{
			{ID: "vol-thelounge", SizeBytes: 1 << 30, Epoch: 3, ReplMode: "sync", DevicePath: ""},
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
	drv.volumes["vol-thelounge"] = &volumeRecord{
		ID:           "vol-thelounge",
		Name:         "vol-thelounge",
		Pool:         DefaultPoolName,
		SizeBytes:    1 << 30,
		ReplMode:     "sync",
		Replicas:     2,
		Compression:  true,
		AccessMode:   "RWO",
		QuorumPolicy: "auto-failover",
		PrimaryNode:  "k8s-1",
		ReplicaNodes: []string{"k8s-2"},
		Epoch:        3,
		PublishedTo:  map[string]bool{},
	}

	capReq := &csipb.VolumeCapability{
		AccessType: &csipb.VolumeCapability_Mount{Mount: &csipb.VolumeCapability_MountVolume{FsType: "ext4"}},
		AccessMode: &csipb.VolumeCapability_AccessMode{Mode: csipb.VolumeCapability_AccessMode_SINGLE_NODE_WRITER},
	}

	_, err := drv.ControllerPublishVolume(context.Background(), &csipb.ControllerPublishVolumeRequest{
		VolumeId:         "vol-thelounge",
		NodeId:           "k8s-2",
		VolumeCapability: capReq,
	})
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("expected FailedPrecondition while k8s-1 still holds live ublk mount, got %v", err)
	}
	if drv.volumes["vol-thelounge"].PrimaryNode != "k8s-1" || drv.volumes["vol-thelounge"].Epoch != 3 {
		t.Fatalf("primary must stay k8s-1 at epoch 3, got %s epoch %d",
			drv.volumes["vol-thelounge"].PrimaryNode, drv.volumes["vol-thelounge"].Epoch)
	}

	// Once k8s-1 unmounts, publishing to k8s-2 succeeds cleanly.
	agent1.mu.Lock()
	agent1.vols[0].DevicePath = ""
	agent1.mu.Unlock()
	resp, err := drv.ControllerPublishVolume(context.Background(), &csipb.ControllerPublishVolumeRequest{
		VolumeId:         "vol-thelounge",
		NodeId:           "k8s-2",
		VolumeCapability: capReq,
	})
	if err != nil {
		t.Fatalf("expected publish to succeed after k8s-1 unmounted, got %v", err)
	}
	if resp.PublishContext["primaryNode"] != "k8s-2" || drv.volumes["vol-thelounge"].Epoch != 4 {
		t.Fatalf("expected k8s-2 promoted at epoch 4, got prim=%s ep=%d",
			resp.PublishContext["primaryNode"], drv.volumes["vol-thelounge"].Epoch)
	}
}

func TestWitnessRespectsStagingCooldownAndPreventsPromotionPingPong(t *testing.T) {
	// Reproduces the 08:02:31 -> 08:02:50 witness ping-pong:
	// ControllerPublishVolume promotes k8s-2 to epoch 4, then 19s later witness
	// runs before k8s-2 finishes NodeStageVolume while k8s-1 briefly still reports a device.
	// Witness must NOT flip primary back to k8s-1 during the staging cooldown.
	agent1 := &mockNodeAgent{
		vols: []engineclient.VolumeInfo{
			{ID: "vol-lounge", SizeBytes: 1 << 30, Epoch: 3, ReplMode: "sync", DevicePath: ""},
		},
	}
	agent2 := &mockNodeAgent{
		vols: []engineclient.VolumeInfo{
			{ID: "vol-lounge", SizeBytes: 1 << 30, Epoch: 3, ReplMode: "sync", DevicePath: ""},
		},
	}
	srv1 := httptest.NewServer(agent1.handler())
	defer srv1.Close()
	srv2 := httptest.NewServer(agent2.handler())
	defer srv2.Close()

	now := time.Date(2026, 12, 30, 8, 2, 31, 0, time.UTC)
	drv := NewDriver(Config{
		Mode: "controller",
		StaticPeers: []NodePeer{
			{NodeName: "k8s-1", AgentAddress: srv1.URL, ReplHost: "192.168.69.21", ReplPort: 7420, Client: engineclient.NewHTTP(srv1.URL)},
			{NodeName: "k8s-2", AgentAddress: srv2.URL, ReplHost: "192.168.69.22", ReplPort: 7420, Client: engineclient.NewHTTP(srv2.URL)},
		},
	})
	drv.nowFunc = func() time.Time { return now }
	drv.volumes["vol-lounge"] = &volumeRecord{
		ID:           "vol-lounge",
		Name:         "vol-lounge",
		Pool:         DefaultPoolName,
		SizeBytes:    1 << 30,
		ReplMode:     "sync",
		Replicas:     2,
		Compression:  true,
		AccessMode:   "RWO",
		QuorumPolicy: "auto-failover",
		PrimaryNode:  "k8s-1",
		ReplicaNodes: []string{"k8s-2"},
		Epoch:        3,
		PublishedTo:  map[string]bool{},
	}

	capReq := &csipb.VolumeCapability{
		AccessType: &csipb.VolumeCapability_Mount{Mount: &csipb.VolumeCapability_MountVolume{FsType: "ext4"}},
		AccessMode: &csipb.VolumeCapability_AccessMode{Mode: csipb.VolumeCapability_AccessMode_SINGLE_NODE_WRITER},
	}
	if _, err := drv.ControllerPublishVolume(context.Background(), &csipb.ControllerPublishVolumeRequest{
		VolumeId:         "vol-lounge",
		NodeId:           "k8s-2",
		VolumeCapability: capReq,
	}); err != nil {
		t.Fatalf("publish to k8s-2 failed: %v", err)
	}
	if drv.volumes["vol-lounge"].PrimaryNode != "k8s-2" || drv.volumes["vol-lounge"].Epoch != 4 {
		t.Fatalf("expected k8s-2 at epoch 4")
	}

	// Simulate k8s-1 briefly showing a device 19s later while k8s-2 is still staging
	agent1.mu.Lock()
	agent1.vols[0].DevicePath = "/dev/ublkb5"
	agent1.mu.Unlock()
	now = now.Add(19 * time.Second)

	drv.reconcileWitnessOnce(context.Background())
	if drv.volumes["vol-lounge"].PrimaryNode != "k8s-2" || drv.volumes["vol-lounge"].Epoch != 4 {
		t.Fatalf("witness ping-ponged primary back to %s at epoch %d during staging cooldown",
			drv.volumes["vol-lounge"].PrimaryNode, drv.volumes["vol-lounge"].Epoch)
	}

	// Once cooldown expires AND k8s-2 is no longer published, genuine live writer aligns cleanly.
	now = now.Add(60 * time.Second)
	drv.mu.Lock()
	delete(drv.volumes["vol-lounge"].PublishedTo, "k8s-2")
	drv.volumes["vol-lounge"].PublishedTo["k8s-1"] = true
	drv.mu.Unlock()

	drv.reconcileWitnessOnce(context.Background())
	if drv.volumes["vol-lounge"].PrimaryNode != "k8s-1" || drv.volumes["vol-lounge"].Epoch != 5 {
		t.Fatalf("expected alignment to k8s-1 at epoch 5 after cooldown, got %s ep=%d",
			drv.volumes["vol-lounge"].PrimaryNode, drv.volumes["vol-lounge"].Epoch)
	}
}

func TestCreateVolumeSkipsDeadPeerAndFallsBackToHealthyReplica(t *testing.T) {
	// Reproduces autobrr provisioning failure when an offline GPU worker (k8s-4)
	// remains registered in IchorNode CRDs: CreateVolume must skip unreachable k8s-4,
	// fall back to a healthy storage peer (k8s-0), and mark k8s-4 down for future calls.
	agent0 := &mockNodeAgent{}
	agent1 := &mockNodeAgent{}
	agent2 := &mockNodeAgent{}
	srv0 := httptest.NewServer(agent0.handler())
	defer srv0.Close()
	srv1 := httptest.NewServer(agent1.handler())
	defer srv1.Close()
	srv2 := httptest.NewServer(agent2.handler())
	defer srv2.Close()

	// Closed test server simulates dead/offline k8s-4
	srv4 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	deadURL := srv4.URL
	srv4.Close()

	drv := NewDriver(Config{
		Mode: "controller",
		StaticPeers: []NodePeer{
			{NodeName: "k8s-0", AgentAddress: srv0.URL, ReplHost: "192.168.69.20", ReplPort: 7424, Client: engineclient.NewHTTP(srv0.URL)},
			{NodeName: "k8s-1", AgentAddress: srv1.URL, ReplHost: "192.168.69.21", ReplPort: 7424, Client: engineclient.NewHTTP(srv1.URL)},
			{NodeName: "k8s-2", AgentAddress: srv2.URL, ReplHost: "192.168.69.22", ReplPort: 7424, Client: engineclient.NewHTTP(srv2.URL)},
			{NodeName: "k8s-4", AgentAddress: deadURL, ReplHost: "192.168.69.24", ReplPort: 7424, Client: engineclient.NewHTTP(deadURL)},
		},
	})

	req := &csipb.CreateVolumeRequest{
		Name: "pvc-autobrr-test",
		CapacityRange: &csipb.CapacityRange{
			RequiredBytes: 2 << 30,
		},
		VolumeCapabilities: []*csipb.VolumeCapability{
			{
				AccessType: &csipb.VolumeCapability_Mount{Mount: &csipb.VolumeCapability_MountVolume{FsType: "ext4"}},
				AccessMode: &csipb.VolumeCapability_AccessMode{Mode: csipb.VolumeCapability_AccessMode_SINGLE_NODE_WRITER},
			},
		},
		Parameters: map[string]string{
			ParamReplMode: "async",
			ParamReplicas: "2",
		},
		AccessibilityRequirements: &csipb.TopologyRequirement{
			Preferred: []*csipb.Topology{
				{Segments: map[string]string{TopologyNodeKey: "k8s-2"}},
				{Segments: map[string]string{TopologyNodeKey: "k8s-4"}},
			},
		},
	}

	resp, err := drv.CreateVolume(context.Background(), req)
	if err != nil {
		t.Fatalf("expected CreateVolume to skip dead k8s-4 and fall back, got %v", err)
	}
	rec := drv.volumes[resp.Volume.VolumeId]
	if rec.PrimaryNode != "k8s-2" {
		t.Fatalf("expected primary k8s-2, got %s", rec.PrimaryNode)
	}
	if len(rec.ReplicaNodes) != 1 || rec.ReplicaNodes[0] != "k8s-0" {
		t.Fatalf("expected fallback replica k8s-0, got %v", rec.ReplicaNodes)
	}
	if drv.downStrikes["k8s-4"] == 0 {
		t.Fatalf("expected k8s-4 marked down after failed dial")
	}

	// Second volume should rank k8s-4 last immediately without picking it
	req2 := &csipb.CreateVolumeRequest{
		Name:               "pvc-autobrr-test-2",
		CapacityRange:      req.CapacityRange,
		VolumeCapabilities: req.VolumeCapabilities,
		Parameters:         req.Parameters,
		AccessibilityRequirements: &csipb.TopologyRequirement{
			Preferred: []*csipb.Topology{
				{Segments: map[string]string{TopologyNodeKey: "k8s-4"}},
				{Segments: map[string]string{TopologyNodeKey: "k8s-1"}},
			},
		},
	}
	resp2, err := drv.CreateVolume(context.Background(), req2)
	if err != nil {
		t.Fatalf("second CreateVolume failed: %v", err)
	}
	rec2 := drv.volumes[resp2.Volume.VolumeId]
	if rec2.PrimaryNode != "k8s-1" || len(rec2.ReplicaNodes) != 1 || rec2.ReplicaNodes[0] == "k8s-4" {
		t.Fatalf("expected dead k8s-4 ranked below healthy peers, got prim=%s reps=%v", rec2.PrimaryNode, rec2.ReplicaNodes)
	}
}

func TestCreateVolumeTopologyModeAnyVsStrict(t *testing.T) {
	agent0 := &mockNodeAgent{}
	agent1 := &mockNodeAgent{}
	srv0 := httptest.NewServer(agent0.handler())
	defer srv0.Close()
	srv1 := httptest.NewServer(agent1.handler())
	defer srv1.Close()

	drv := NewDriver(Config{
		Mode: "controller",
		StaticPeers: []NodePeer{
			{NodeName: "k8s-0", AgentAddress: srv0.URL, ReplHost: "192.168.69.20", ReplPort: 7420, Client: engineclient.NewHTTP(srv0.URL)},
			{NodeName: "k8s-1", AgentAddress: srv1.URL, ReplHost: "192.168.69.21", ReplPort: 7420, Client: engineclient.NewHTTP(srv1.URL)},
		},
	})
	caps := []*csipb.VolumeCapability{
		{
			AccessType: &csipb.VolumeCapability_Mount{Mount: &csipb.VolumeCapability_MountVolume{FsType: "ext4"}},
			AccessMode: &csipb.VolumeCapability_AccessMode{Mode: csipb.VolumeCapability_AccessMode_SINGLE_NODE_WRITER},
		},
	}

	// 1. Replicated async defaults to topologyMode=any (omits immutable PV nodeAffinity)
	//    while still placing primary on preferred node k8s-1.
	respAsync, err := drv.CreateVolume(context.Background(), &csipb.CreateVolumeRequest{
		Name:               "pvc-async-default",
		VolumeCapabilities: caps,
		Parameters:         map[string]string{ParamReplMode: "async", ParamReplicas: "2"},
		AccessibilityRequirements: &csipb.TopologyRequirement{
			Preferred: []*csipb.Topology{{Segments: map[string]string{TopologyNodeKey: "k8s-1"}}},
		},
	})
	if err != nil {
		t.Fatalf("CreateVolume async default failed: %v", err)
	}
	if len(respAsync.Volume.AccessibleTopology) != 0 {
		t.Fatalf("expected empty AccessibleTopology for default replicated volume, got %v", respAsync.Volume.AccessibleTopology)
	}
	if respAsync.Volume.VolumeContext[ParamTopologyMode] != "any" || respAsync.Volume.VolumeContext["primaryNode"] != "k8s-1" {
		t.Fatalf("unexpected volume context: %v", respAsync.Volume.VolumeContext)
	}

	// 2. Local single-replica defaults to topologyMode=strict (pins PV to primary node).
	respLocal, err := drv.CreateVolume(context.Background(), &csipb.CreateVolumeRequest{
		Name:               "pvc-local-default",
		VolumeCapabilities: caps,
		Parameters:         map[string]string{ParamReplMode: "local", ParamReplicas: "1"},
		AccessibilityRequirements: &csipb.TopologyRequirement{
			Preferred: []*csipb.Topology{{Segments: map[string]string{TopologyNodeKey: "k8s-0"}}},
		},
	})
	if err != nil {
		t.Fatalf("CreateVolume local default failed: %v", err)
	}
	if len(respLocal.Volume.AccessibleTopology) != 1 || respLocal.Volume.AccessibleTopology[0].Segments[TopologyNodeKey] != "k8s-0" {
		t.Fatalf("expected strict AccessibleTopology=[k8s-0] for local volume, got %v", respLocal.Volume.AccessibleTopology)
	}

	// 3. Explicit topologyMode=strict on async pins to both replica nodes.
	respStrict, err := drv.CreateVolume(context.Background(), &csipb.CreateVolumeRequest{
		Name:               "pvc-async-strict",
		VolumeCapabilities: caps,
		Parameters:         map[string]string{ParamReplMode: "async", ParamReplicas: "2", ParamTopologyMode: "strict"},
	})
	if err != nil {
		t.Fatalf("CreateVolume async strict failed: %v", err)
	}
	if len(respStrict.Volume.AccessibleTopology) != 2 {
		t.Fatalf("expected 2 topology entries for explicit strict async, got %v", respStrict.Volume.AccessibleTopology)
	}

	// 4. Explicit topologyMode=any on local omits AccessibleTopology.
	respLocalAny, err := drv.CreateVolume(context.Background(), &csipb.CreateVolumeRequest{
		Name:               "pvc-local-any",
		VolumeCapabilities: caps,
		Parameters:         map[string]string{ParamReplMode: "local", ParamReplicas: "1", ParamTopologyMode: "any"},
	})
	if err != nil {
		t.Fatalf("CreateVolume local any failed: %v", err)
	}
	if len(respLocalAny.Volume.AccessibleTopology) != 0 {
		t.Fatalf("expected empty AccessibleTopology for explicit local any, got %v", respLocalAny.Volume.AccessibleTopology)
	}

	// 5. Invalid topologyMode returns InvalidArgument.
	_, err = drv.CreateVolume(context.Background(), &csipb.CreateVolumeRequest{
		Name:               "pvc-bad-topo",
		VolumeCapabilities: caps,
		Parameters:         map[string]string{ParamTopologyMode: "bogus"},
	})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("expected InvalidArgument for bogus topologyMode, got %v", err)
	}
}

func TestWitnessPrunesColdBootStalePublishedToAndPreservesActiveMounts(t *testing.T) {
	// k8s-1 and k8s-2 are both alive after a cold cluster boot:
	// - vol-local & vol-repl were hydrated from pre-reboot CRDs with stale AttachedNode=k8s-1
	//   and have no active ublk devices -> witness must prune PublishedTo on tick 1.
	// - vol-fresh was just published to k8s-2 (within 45s grace) -> witness must preserve PublishedTo.
	// - vol-remote has a live remote-attached ublk device on k8s-2 -> witness must preserve PublishedTo.
	agent1 := &mockNodeAgent{
		vols: []engineclient.VolumeInfo{
			{ID: "vol-local", SizeBytes: 1 << 30, Epoch: 1, ReplMode: "local", DevicePath: ""},
			{ID: "vol-repl", SizeBytes: 1 << 30, Epoch: 2, ReplMode: "async", DevicePath: ""},
			{ID: "vol-remote", SizeBytes: 1 << 30, Epoch: 2, ReplMode: "async", DevicePath: ""},
		},
	}
	agent2 := &mockNodeAgent{
		vols: []engineclient.VolumeInfo{
			{ID: "vol-repl", SizeBytes: 1 << 30, Epoch: 2, ReplMode: "async", DevicePath: ""},
			{ID: "vol-fresh", SizeBytes: 1 << 30, Epoch: 1, ReplMode: "local", DevicePath: ""},
			{ID: "vol-remote", SizeBytes: 1 << 30, Epoch: 0, ReplMode: "remote", DevicePath: "/dev/ublkb7", RemoteHost: "192.168.69.21", RemotePort: 7420},
		},
	}
	srv1 := httptest.NewServer(agent1.handler())
	defer srv1.Close()
	srv2 := httptest.NewServer(agent2.handler())
	defer srv2.Close()

	now := time.Date(2027, 1, 1, 17, 22, 0, 0, time.UTC)
	drv := NewDriver(Config{
		Mode: "controller",
		StaticPeers: []NodePeer{
			{NodeName: "k8s-1", AgentAddress: srv1.URL, ReplHost: "192.168.69.21", ReplPort: 7420, Client: engineclient.NewHTTP(srv1.URL)},
			{NodeName: "k8s-2", AgentAddress: srv2.URL, ReplHost: "192.168.69.22", ReplPort: 7420, Client: engineclient.NewHTTP(srv2.URL)},
		},
	})
	drv.nowFunc = func() time.Time { return now }

	// Hydrate cold-boot stale entries from CRD status (publishedAt stays zero)
	drv.mu.Lock()
	drv.applyVolumeEntryLocked(v1alpha1.VolumeEntry{
		Spec:   v1alpha1.IchorVolumeSpec{VolumeID: "vol-local", SizeBytes: 1 << 30, ReplMode: "local", Replicas: 1, PrimaryNode: "k8s-1", Epoch: 1},
		Status: v1alpha1.IchorVolumeStatus{Phase: "Attached", AttachedNode: "k8s-1"},
	})
	drv.applyVolumeEntryLocked(v1alpha1.VolumeEntry{
		Spec:   v1alpha1.IchorVolumeSpec{VolumeID: "vol-repl", SizeBytes: 1 << 30, ReplMode: "async", Replicas: 2, PrimaryNode: "k8s-1", ReplicaNodes: []string{"k8s-2"}, Epoch: 2},
		Status: v1alpha1.IchorVolumeStatus{Phase: "Attached", AttachedNode: "k8s-1"},
	})
	drv.applyVolumeEntryLocked(v1alpha1.VolumeEntry{
		Spec:   v1alpha1.IchorVolumeSpec{VolumeID: "vol-remote", SizeBytes: 1 << 30, ReplMode: "async", Replicas: 2, PrimaryNode: "k8s-1", ReplicaNodes: []string{"k8s-2"}, Epoch: 2},
		Status: v1alpha1.IchorVolumeStatus{Phase: "Attached", AttachedNode: "k8s-2"},
	})
	drv.volumes["vol-fresh"] = &volumeRecord{
		ID:          "vol-fresh",
		Name:        "vol-fresh",
		Pool:        DefaultPoolName,
		SizeBytes:   1 << 30,
		ReplMode:    "local",
		Replicas:    1,
		AccessMode:  "RWO",
		PrimaryNode: "k8s-2",
		Epoch:       1,
		PublishedTo: map[string]bool{"k8s-2": true},
	}
	drv.publishedAt["vol-fresh|k8s-2"] = now.Add(-10 * time.Second)
	drv.mu.Unlock()

	drv.reconcileWitnessOnce(context.Background())

	if len(drv.volumes["vol-local"].PublishedTo) != 0 {
		t.Fatalf("expected cold-boot stale PublishedTo pruned on 1-replica local volume, got %v", drv.volumes["vol-local"].PublishedTo)
	}
	if len(drv.volumes["vol-repl"].PublishedTo) != 0 {
		t.Fatalf("expected cold-boot stale PublishedTo pruned on replicated volume, got %v", drv.volumes["vol-repl"].PublishedTo)
	}
	if !drv.volumes["vol-fresh"].PublishedTo["k8s-2"] {
		t.Fatalf("expected freshly published volume to keep PublishedTo during 45s grace window")
	}
	if !drv.volumes["vol-remote"].PublishedTo["k8s-2"] {
		t.Fatalf("expected actively remote-attached volume to keep PublishedTo[k8s-2]")
	}
}

func TestControllerPublishRefreshesStalePeerIPOnColdBoot(t *testing.T) {
	// Reproduces the 3-node cold boot race:
	// - Controller cache still holds k8s-1's stale pre-reboot pod IP (closed server)
	//   with a fresh lastPeersRefresh timestamp.
	// - IchorNode CRD already has k8s-1's live post-reboot pod IP (srv1Live).
	// - vol-plex has stale PublishedTo["k8s-1"] hydrated from pre-reboot CRD.
	// ControllerPublishVolume(vol-plex, k8s-2) must refresh peers on first dial failure,
	// probe srv1Live, clear stale PublishedTo["k8s-1"], and succeed immediately.
	agent1Live := &mockNodeAgent{
		vols: []engineclient.VolumeInfo{
			{ID: "vol-plex", SizeBytes: 40 << 30, Epoch: 3, ReplMode: "async", DevicePath: ""},
		},
	}
	agent2Live := &mockNodeAgent{
		vols: []engineclient.VolumeInfo{
			{ID: "vol-plex", SizeBytes: 40 << 30, Epoch: 3, ReplMode: "async", DevicePath: ""},
		},
	}
	srv1Live := httptest.NewServer(agent1Live.handler())
	defer srv1Live.Close()
	srv2Live := httptest.NewServer(agent2Live.handler())
	defer srv2Live.Close()

	srv1Stale := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	staleURL := srv1Stale.URL
	srv1Stale.Close()

	scheme := runtime.NewScheme()
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, map[schema.GroupVersionResource]string{
		v1alpha1.IchorNodeGVR:     "IchorNodeList",
		v1alpha1.IchorVolumeGVR:   "IchorVolumeList",
		v1alpha1.IchorSnapshotGVR: "IchorSnapshotList",
	},
		&unstructured.Unstructured{
			Object: map[string]any{
				"apiVersion": v1alpha1.Group + "/" + v1alpha1.Version,
				"kind":       "IchorNode",
				"metadata":   map[string]any{"name": "k8s-1"},
				"spec": map[string]any{
					"nodeName":     "k8s-1",
					"agentAddress": srv1Live.URL,
					"replAddress":  "192.168.69.21:7420",
				},
			},
		},
		&unstructured.Unstructured{
			Object: map[string]any{
				"apiVersion": v1alpha1.Group + "/" + v1alpha1.Version,
				"kind":       "IchorNode",
				"metadata":   map[string]any{"name": "k8s-2"},
				"spec": map[string]any{
					"nodeName":     "k8s-2",
					"agentAddress": srv2Live.URL,
					"replAddress":  "192.168.69.22:7420",
				},
			},
		},
	)
	store := v1alpha1.NewStore(dyn, "ichor-system")

	drv := NewDriver(Config{
		Mode:     "controller",
		CRDStore: store,
		StaticPeers: []NodePeer{
			{NodeName: "k8s-1", AgentAddress: staleURL, ReplHost: "192.168.69.21", ReplPort: 7420, Client: engineclient.NewHTTP(staleURL)},
			{NodeName: "k8s-2", AgentAddress: srv2Live.URL, ReplHost: "192.168.69.22", ReplPort: 7420, Client: engineclient.NewHTTP(srv2Live.URL)},
		},
	})
	// Mark cache "fresh" so RefreshPeersFromCRDsIfStale(30s) does NOT mask the on-error refresh path
	drv.lastPeersRefresh = time.Now()
	drv.volumes["vol-plex"] = &volumeRecord{
		ID:           "vol-plex",
		Name:         "vol-plex",
		Pool:         DefaultPoolName,
		SizeBytes:    40 << 30,
		ReplMode:     "async",
		Replicas:     2,
		Compression:  true,
		AccessMode:   "RWO",
		QuorumPolicy: "strict",
		PrimaryNode:  "k8s-1",
		ReplicaNodes: []string{"k8s-2"},
		Epoch:        3,
		PublishedTo:  map[string]bool{"k8s-1": true},
	}

	capReq := &csipb.VolumeCapability{
		AccessType: &csipb.VolumeCapability_Mount{Mount: &csipb.VolumeCapability_MountVolume{FsType: "ext4"}},
		AccessMode: &csipb.VolumeCapability_AccessMode{Mode: csipb.VolumeCapability_AccessMode_SINGLE_NODE_WRITER},
	}
	resp, err := drv.ControllerPublishVolume(context.Background(), &csipb.ControllerPublishVolumeRequest{
		VolumeId:         "vol-plex",
		NodeId:           "k8s-2",
		VolumeCapability: capReq,
	})
	if err != nil {
		t.Fatalf("expected ControllerPublishVolume to refresh stale k8s-1 IP and succeed on first try, got %v", err)
	}
	if resp.PublishContext["primaryNode"] != "k8s-2" || drv.volumes["vol-plex"].PublishedTo["k8s-1"] {
		t.Fatalf("expected k8s-2 promoted and stale k8s-1 cleared, ctx=%v pub=%v",
			resp.PublishContext, drv.volumes["vol-plex"].PublishedTo)
	}
}

func TestDeleteVolumeHydratesAndSweepsAllNamedPoolsWhenUnknown(t *testing.T) {
	// Reproduces multi-pool orphan leak: standby/restarted controller receives
	// DeleteVolume for a volume not in its local cache. It must:
	// 1. Hydrate from IchorVolume CRD when present and delete from the exact named pool ("fast").
	// 2. When CRD is already absent, sweep every advertised named pool ("fast", "slow")
	//    instead of only "default" so non-default pools never leak extents.
	var mu sync.Mutex
	deletedPools := make(map[string][]string)

	srv0 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req map[string]any
		_ = json.NewDecoder(r.Body).Decode(&req)
		if req["op"] == "delete_volume" {
			pool, _ := req["pool"].(string)
			vid, _ := req["volume_id"].(string)
			mu.Lock()
			deletedPools[vid] = append(deletedPools[vid], pool)
			mu.Unlock()
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "data": map[string]any{"deleted": true}})
	}))
	defer srv0.Close()

	scheme := runtime.NewScheme()
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, map[schema.GroupVersionResource]string{
		v1alpha1.IchorNodeGVR:     "IchorNodeList",
		v1alpha1.IchorVolumeGVR:   "IchorVolumeList",
		v1alpha1.IchorSnapshotGVR: "IchorSnapshotList",
	},
		&unstructured.Unstructured{
			Object: map[string]any{
				"apiVersion": v1alpha1.Group + "/" + v1alpha1.Version,
				"kind":       "IchorVolume",
				"metadata":   map[string]any{"name": "vol-kopia-crd"},
				"spec": map[string]any{
					"volumeId":    "vol-kopia-crd",
					"pool":        "fast",
					"sizeBytes":   int64(10 << 30),
					"replMode":    "local",
					"replicas":    int64(1),
					"primaryNode": "k8s-0",
					"epoch":       int64(1),
				},
			},
		},
	)
	store := v1alpha1.NewStore(dyn, "ichor-system")

	drv := NewDriver(Config{
		Mode:     "controller",
		CRDStore: store,
		StaticPeers: []NodePeer{
			{
				NodeName:     "k8s-0",
				AgentAddress: srv0.URL,
				ReplHost:     "192.168.69.20",
				ReplPort:     7422,
				Pools: map[string]NodePoolPeer{
					"slow": {Name: "slow", ReplHost: "192.168.69.20", ReplPort: 7422},
					"fast": {Name: "fast", ReplHost: "192.168.69.20", ReplPort: 7424},
				},
				Client: engineclient.NewHTTP(srv0.URL),
			},
		},
	})

	// Case 1: Volume present in CRD (pool=fast) but not in controller memory.
	if _, err := drv.DeleteVolume(context.Background(), &csipb.DeleteVolumeRequest{VolumeId: "vol-kopia-crd"}); err != nil {
		t.Fatalf("DeleteVolume (hydrated) failed: %v", err)
	}
	// Case 2: Volume absent from both memory and CRD -> must sweep both fast and slow pools.
	if _, err := drv.DeleteVolume(context.Background(), &csipb.DeleteVolumeRequest{VolumeId: "vol-kopia-missing"}); err != nil {
		t.Fatalf("DeleteVolume (unknown) failed: %v", err)
	}

	mu.Lock()
	gotHydrated := append([]string(nil), deletedPools["vol-kopia-crd"]...)
	gotUnknown := append([]string(nil), deletedPools["vol-kopia-missing"]...)
	mu.Unlock()

	if len(gotHydrated) != 1 || gotHydrated[0] != "fast" {
		t.Fatalf("expected hydrated DeleteVolume to target pool=fast, got %v", gotHydrated)
	}
	seenFast, seenSlow := false, false
	for _, p := range gotUnknown {
		if p == "fast" {
			seenFast = true
		}
		if p == "slow" {
			seenSlow = true
		}
	}
	if !seenFast || !seenSlow {
		t.Fatalf("expected unknown DeleteVolume to sweep both fast and slow pools, got %v", gotUnknown)
	}
}

func TestWitnessFastPathEnablesDegradedInParallelAcrossSyncVolumes(t *testing.T) {
	// Reproduces 08:43:39Z multi-volume standby crash: 6 auto-failover sync volumes
	// on k8s-0 lose standby k8s-1. Witness must issue SetDegraded(true) in parallel
	// before sequential per-volume work so all 6 flip degraded in ~1 RPC RTT.
	var mu sync.Mutex
	degradedVols := make(map[string]bool)

	srv0 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req map[string]any
		_ = json.NewDecoder(r.Body).Decode(&req)
		op, _ := req["op"].(string)
		w.Header().Set("Content-Type", "application/json")
		switch op {
		case "list_volumes":
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "data": []engineclient.VolumeInfo{}})
		case "set_degraded":
			time.Sleep(100 * time.Millisecond)
			vid, _ := req["volume_id"].(string)
			deg, _ := req["degraded"].(bool)
			mu.Lock()
			degradedVols[vid] = deg
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "data": map[string]any{"degraded": deg}})
		default:
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "data": map[string]any{}})
		}
	}))
	defer srv0.Close()

	srv1 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	deadURL := srv1.URL
	srv1.Close()

	drv := NewDriver(Config{
		Mode: "controller",
		StaticPeers: []NodePeer{
			{NodeName: "k8s-0", AgentAddress: srv0.URL, ReplHost: "192.168.69.20", ReplPort: 7424, Client: engineclient.NewHTTP(srv0.URL)},
			{NodeName: "k8s-1", AgentAddress: deadURL, ReplHost: "192.168.69.21", ReplPort: 7424, Client: engineclient.NewHTTP(deadURL)},
		},
	})
	volIDs := []string{"vol-1", "vol-2", "vol-3", "vol-4", "vol-5", "vol-6"}
	for _, vid := range volIDs {
		drv.volumes[vid] = &volumeRecord{
			ID:           vid,
			Name:         vid,
			Pool:         DefaultPoolName,
			SizeBytes:    2 << 30,
			ReplMode:     "sync",
			Replicas:     2,
			AccessMode:   "RWO",
			QuorumPolicy: "auto-failover",
			PrimaryNode:  "k8s-0",
			ReplicaNodes: []string{"k8s-1"},
			Epoch:        3,
		}
	}

	start := time.Now()
	drv.reconcileWitnessOnce(context.Background())
	elapsed := time.Since(start)

	if elapsed > 450*time.Millisecond {
		t.Fatalf("expected 6 parallel SetDegraded calls (100ms each) to finish in <450ms, took %v", elapsed)
	}
	mu.Lock()
	defer mu.Unlock()
	for _, vid := range volIDs {
		if !degradedVols[vid] || !drv.volumes[vid].Degraded {
			t.Fatalf("expected %s degraded immediately on strike 1, engine=%v rec=%v", vid, degradedVols[vid], drv.volumes[vid].Degraded)
		}
	}
}

func TestWitnessQuarantinesCorruptPrimaryAndStopsDriftResyncLoop(t *testing.T) {
	var mu sync.Mutex
	resyncAttempts := 0

	// k8s-4 primary returns [corrupt] bad extent magic on resync_peer; k8s-0 standby is healthy with 0 checksum errors.
	srv4 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req map[string]any
		_ = json.NewDecoder(r.Body).Decode(&req)
		op, _ := req["op"].(string)
		w.Header().Set("Content-Type", "application/json")
		switch op {
		case "list_volumes":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"ok": true,
				"data": []engineclient.VolumeInfo{
					{ID: "vol-plex", SizeBytes: 80 << 30, Epoch: 3, ReplMode: "async", LogicalBytes: 56300994560},
				},
			})
		case "resync_peer":
			mu.Lock()
			resyncAttempts++
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{
				"ok":    false,
				"code":  "corrupt",
				"error": "ichor-engine [corrupt]: bad extent magic",
			})
		default:
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "data": map[string]any{}})
		}
	}))
	defer srv4.Close()

	srv0 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req map[string]any
		_ = json.NewDecoder(r.Body).Decode(&req)
		op, _ := req["op"].(string)
		w.Header().Set("Content-Type", "application/json")
		switch op {
		case "list_volumes":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"ok": true,
				"data": []engineclient.VolumeInfo{
					{ID: "vol-plex", SizeBytes: 80 << 30, Epoch: 3, ReplMode: "async", LogicalBytes: 56300404736},
				},
			})
		case "pool_info":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"ok":   true,
				"data": engineclient.PoolInfo{Node: "k8s-0", ChecksumErrors: 0, CapacityBytes: 200 << 30},
			})
		default:
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "data": map[string]any{}})
		}
	}))
	defer srv0.Close()

	drv := NewDriver(Config{
		Mode: "controller",
		StaticPeers: []NodePeer{
			{NodeName: "k8s-4", AgentAddress: srv4.URL, ReplHost: "192.168.69.24", ReplPort: 7424, Client: engineclient.NewHTTP(srv4.URL)},
			{NodeName: "k8s-0", AgentAddress: srv0.URL, ReplHost: "192.168.69.20", ReplPort: 7424, Client: engineclient.NewHTTP(srv0.URL)},
		},
	})
	drv.volumes["vol-plex"] = &volumeRecord{
		ID:           "vol-plex",
		Name:         "vol-plex",
		Pool:         DefaultPoolName,
		SizeBytes:    80 << 30,
		ReplMode:     "async",
		Replicas:     2,
		AccessMode:   "RWO",
		PrimaryNode:  "k8s-4",
		ReplicaNodes: []string{"k8s-0"},
		Epoch:        3,
	}

	// 2 consecutive ticks trigger drift auto-resync -> primary returns corrupt -> quarantined.
	drv.reconcileWitnessOnce(context.Background())
	drv.reconcileWitnessOnce(context.Background())

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		drv.mu.RLock()
		q := drv.corruptPrimary["vol-plex"]
		drv.mu.RUnlock()
		if q == "k8s-4" {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	drv.mu.RLock()
	if drv.corruptPrimary["vol-plex"] != "k8s-4" {
		drv.mu.RUnlock()
		t.Fatalf("expected vol-plex primary k8s-4 quarantined after corrupt resync")
	}
	drv.mu.RUnlock()

	// Additional witness ticks must NOT keep hammering ResyncPeer on corrupt primary.
	drv.reconcileWitnessOnce(context.Background())
	drv.reconcileWitnessOnce(context.Background())
	drv.reconcileWitnessOnce(context.Background())
	time.Sleep(50 * time.Millisecond)

	mu.Lock()
	gotAttempts := resyncAttempts
	mu.Unlock()
	if gotAttempts != 1 {
		t.Fatalf("expected exactly 1 ResyncPeer attempt before quarantine, got %d", gotAttempts)
	}

	// Metrics endpoint must report ichor_witness_corrupt_primaries 1.
	rec := httptest.NewRecorder()
	drv.metrics.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if body := rec.Body.String(); !containsStr(body, "ichor_witness_corrupt_primaries 1") {
		t.Fatalf("expected ichor_witness_corrupt_primaries 1 in metrics, got:\n%s", body)
	}

	// Once CRD primary flips to healthy k8s-0 (even if replicaNodes mistakenly included k8s-0),
	// quarantine must clear and primary must be stripped from ReplicaNodes.
	drv.mu.Lock()
	drv.applyVolumeEntryLocked(v1alpha1.VolumeEntry{
		Spec: v1alpha1.IchorVolumeSpec{
			VolumeID:     "vol-plex",
			Pool:         DefaultPoolName,
			SizeBytes:    80 << 30,
			ReplMode:     "async",
			Replicas:     2,
			PrimaryNode:  "k8s-0",
			ReplicaNodes: []string{"k8s-0"},
			Epoch:        3,
		},
	})
	qAfter := drv.corruptPrimary["vol-plex"]
	repsAfter := append([]string(nil), drv.volumes["vol-plex"].ReplicaNodes...)
	drv.mu.Unlock()
	if qAfter != "" {
		t.Fatalf("expected quarantine cleared after primary failover to k8s-0, got %q", qAfter)
	}
	if len(repsAfter) != 0 {
		t.Fatalf("expected PrimaryNode stripped from ReplicaNodes, got %v", repsAfter)
	}
}

func containsStr(s, sub string) bool {
	return len(sub) == 0 || (len(s) >= len(sub) && indexOf(s, sub) >= 0)
}

func indexOf(s, sub string) int {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return i
		}
	}
	return -1
}
