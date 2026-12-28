package csi

import (
	"context"
	"fmt"
	"log"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	csipb "github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/janpuc/ichor/pkg/api/v1alpha1"
	"github.com/janpuc/ichor/pkg/engineclient"
	"github.com/janpuc/ichor/pkg/rwx"
)

const (
	DriverName      = "ichor.janpuc.com"
	DriverVersion   = "0.2.0"
	TopologyNodeKey = "topology.ichor.janpuc.com/node"

	ParamReplMode     = "ichor.janpuc.com/replication"
	ParamReplicas     = "ichor.janpuc.com/replicas"
	ParamCompression  = "ichor.janpuc.com/compression"
	ParamEncrypted    = "ichor.janpuc.com/encrypted"
	ParamPool         = "ichor.janpuc.com/pool"
	ParamQuorumPolicy = "ichor.janpuc.com/quorumPolicy"

	DefaultPoolName   = "default"
	DefaultVolumeSize int64 = 1 << 30 // 1 GiB
)

type NodePoolPeer struct {
	Name     string
	ReplHost string
	ReplPort uint16
}

type NodePeer struct {
	NodeName     string
	AgentAddress string // http://ip:7421 (or empty for local unix socket)
	ReplHost     string
	ReplPort     uint16
	Pools        map[string]NodePoolPeer
	Client       *engineclient.Client
}

func (p NodePeer) PoolClient(pool string) *engineclient.Client {
	if p.Client == nil {
		return nil
	}
	if pool == "" || pool == DefaultPoolName {
		return p.Client
	}
	return p.Client.ForPool(pool)
}

func (p NodePeer) PoolReplEndpoint(pool string) (string, uint16) {
	if pool != "" && p.Pools != nil {
		if pp, ok := p.Pools[pool]; ok && pp.ReplHost != "" {
			return pp.ReplHost, pp.ReplPort
		}
	}
	return p.ReplHost, p.ReplPort
}

func (p NodePeer) HasPool(pool string) bool {
	if pool == "" || pool == DefaultPoolName {
		return true
	}
	if len(p.Pools) == 0 {
		return true
	}
	_, ok := p.Pools[pool]
	return ok
}

type Config struct {
	Endpoint      string
	NodeID        string
	Mode          string // "controller", "node", or "all"
	EngineSock    string
	PoolSockets   map[string]string // optional named pool -> unix socket path
	SimulateMount bool              // enables unprivileged csi-sanity against real Blood engine
	CRDStore      *v1alpha1.Store
	ShareManager  *rwx.ShareManager
	StaticPeers   []NodePeer
}

type Driver struct {
	csipb.UnimplementedIdentityServer
	csipb.UnimplementedControllerServer
	csipb.UnimplementedNodeServer

	cfg          Config
	engine       *engineclient.Client
	localPools   map[string]*engineclient.Client
	crds         *v1alpha1.Store
	shareManager *rwx.ShareManager
	metrics      *Metrics
	server       *grpc.Server

	mu          sync.RWMutex
	peers       map[string]NodePeer
	peersSynced map[string]string
	downStrikes map[string]int
	volumes     map[string]*volumeRecord
	volByName  map[string]string
	snapshots  map[string]*snapshotRecord
	snapByName map[string]string
	staged     map[string]stagedRecord
}

type volumeRecord struct {
	ID           string
	Name         string
	Pool         string
	SizeBytes    int64
	ReplMode     string
	Replicas     int
	Compression  bool
	Encrypted    bool
	AccessMode   string // "RWO" or "RWX"
	QuorumPolicy string // "strict" or "auto-failover"
	ShareService string
	PrimaryNode  string
	ReplicaNodes []string
	Epoch        uint64
	Degraded     bool
	PublishedTo  map[string]bool
	SourceSnapID string
}

type snapshotRecord struct {
	ID           string
	Name         string
	Pool         string
	SourceVolID  string
	Node         string
	SizeBytes    int64
	CreationUnix int64
}

type stagedRecord struct {
	DevicePath string
	TargetPath string
	Pool       string
	FSType     string
	IsBlock    bool
	IsRWX      bool
}

func NewDriver(cfg Config) *Driver {
	var eng *engineclient.Client
	localPools := make(map[string]*engineclient.Client)
	if cfg.EngineSock != "" {
		eng = engineclient.NewUnix(cfg.EngineSock)
		localPools[DefaultPoolName] = eng
	}
	for name, sock := range cfg.PoolSockets {
		if sock != "" {
			c := engineclient.NewUnix(sock)
			localPools[name] = c
			if eng == nil {
				eng = c
			}
		}
	}
	if cfg.CRDStore == nil {
		cfg.CRDStore = v1alpha1.NewStore(nil, "")
	}
	d := &Driver{
		cfg:          cfg,
		engine:       eng,
		localPools:   localPools,
		crds:         cfg.CRDStore,
		shareManager: cfg.ShareManager,
		peers:        make(map[string]NodePeer),
		peersSynced:  make(map[string]string),
		downStrikes:  make(map[string]int),
		volumes:      make(map[string]*volumeRecord),
		volByName:    make(map[string]string),
		snapshots:    make(map[string]*snapshotRecord),
		snapByName:   make(map[string]string),
		staged:       make(map[string]stagedRecord),
	}
	d.metrics = NewMetrics(func() uint64 { return d.crds.PatchWrites })
	for _, p := range cfg.StaticPeers {
		if p.Client == nil {
			if p.AgentAddress != "" {
				p.Client = engineclient.NewHTTP(p.AgentAddress)
			} else {
				p.Client = eng
			}
		}
		d.peers[p.NodeName] = p
	}
	if len(d.peers) == 0 && eng != nil && cfg.NodeID != "" {
		d.peers[cfg.NodeID] = NodePeer{
			NodeName: cfg.NodeID,
			ReplHost: "127.0.0.1",
			ReplPort: 7420,
			Client:   eng,
		}
	}
	return d
}

func (d *Driver) localPoolClient(pool string) *engineclient.Client {
	if pool != "" {
		if c, ok := d.localPools[pool]; ok {
			return c
		}
	}
	if c, ok := d.localPools[DefaultPoolName]; ok {
		return c
	}
	return d.engine
}

func (d *Driver) Metrics() *Metrics { return d.metrics }

func (d *Driver) SetPeers(peers []NodePeer) {
	d.mu.Lock()
	defer d.mu.Unlock()
	next := make(map[string]NodePeer, len(peers))
	for _, p := range peers {
		if p.Client == nil && p.AgentAddress != "" {
			p.Client = engineclient.NewHTTP(p.AgentAddress)
		}
		next[p.NodeName] = p
	}
	d.peers = next
}

// RefreshPeersFromCRDs reloads registered IchorNode peers from Kubernetes CRDs.
func (d *Driver) RefreshPeersFromCRDs(ctx context.Context) error {
	nodes, err := d.crds.ListNodes(ctx)
	if err != nil || len(nodes) == 0 {
		return err
	}
	peers := make([]NodePeer, 0, len(nodes))
	for _, n := range nodes {
		host, port := splitHostPort(n.ReplAddress, 7420)
		poolsMap := make(map[string]NodePoolPeer)
		for _, np := range n.Pools {
			ph, pp := splitHostPort(np.ReplAddress, port)
			poolsMap[np.Name] = NodePoolPeer{
				Name:     np.Name,
				ReplHost: ph,
				ReplPort: pp,
			}
		}
		peers = append(peers, NodePeer{
			NodeName:     n.NodeName,
			AgentAddress: n.AgentAddress,
			ReplHost:     host,
			ReplPort:     port,
			Pools:        poolsMap,
			Client:       engineclient.NewHTTP(n.AgentAddress),
		})
	}
	d.SetPeers(peers)
	return nil
}

// HydrateFromCRDs restores volume and snapshot metadata across HA controller replicas.
func (d *Driver) HydrateFromCRDs(ctx context.Context) error {
	vols, err := d.crds.ListVolumes(ctx)
	if err != nil {
		return err
	}
	snaps, err := d.crds.ListSnapshots(ctx)
	if err != nil {
		return err
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, ve := range vols {
		if _, exists := d.volumes[ve.Spec.VolumeID]; exists {
			continue
		}
		pub := make(map[string]bool)
		if ve.Status.AttachedNode != "" {
			pub[ve.Status.AttachedNode] = true
		}
		pool := ve.Spec.Pool
		if pool == "" {
			pool = DefaultPoolName
		}
		accessMode := ve.Spec.AccessMode
		if accessMode == "" {
			accessMode = "RWO"
		}
		d.volumes[ve.Spec.VolumeID] = &volumeRecord{
			ID:           ve.Spec.VolumeID,
			Name:         ve.Spec.VolumeID,
			Pool:         pool,
			SizeBytes:    int64(ve.Spec.SizeBytes),
			ReplMode:     ve.Spec.ReplMode,
			Replicas:     ve.Spec.Replicas,
			Compression:  ve.Spec.Compression,
			Encrypted:    ve.Spec.Encrypted,
			AccessMode:   accessMode,
			QuorumPolicy: ve.Spec.QuorumPolicy,
			ShareService: ve.Spec.ShareService,
			PrimaryNode:  ve.Spec.PrimaryNode,
			ReplicaNodes: ve.Spec.ReplicaNodes,
			Epoch:        ve.Spec.Epoch,
			Degraded:     ve.Status.Degraded,
			PublishedTo:  pub,
		}
	}
	for _, se := range snaps {
		if _, exists := d.snapshots[se.Spec.SnapshotID]; exists {
			continue
		}
		d.snapshots[se.Spec.SnapshotID] = &snapshotRecord{
			ID:           se.Spec.SnapshotID,
			Name:         se.Spec.SnapshotID,
			Pool:         DefaultPoolName,
			SourceVolID:  se.Spec.SourceVolumeID,
			Node:         se.Spec.Node,
			SizeBytes:    int64(se.Spec.SizeBytes),
			CreationUnix: se.Status.CreationTime,
		}
	}
	d.metrics.SetCounts(len(d.volumes), len(d.snapshots))
	return nil
}

// StartWitnessLoop runs a lightweight zero-churn health and failover witness
// loop on the controller for replicated sync volumes:
// - If a 2-replica auto-failover volume loses its primary while a replica is healthy,
//   promotes the replica with epoch+1 (fencing the dead primary) and enables degraded writes.
// - When a previously degraded replica returns, clears degraded mode and triggers delta resync.
func (d *Driver) StartWitnessLoop(ctx context.Context) {
	// Run an initial reconciliation shortly after startup so existing hydrated
	// replicated volumes immediately register their peer lists after upgrades.
	select {
	case <-ctx.Done():
		return
	case <-time.After(3 * time.Second):
		d.reconcileWitnessOnce(ctx)
	}
	ticker := time.NewTicker(15 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			d.reconcileWitnessOnce(ctx)
		}
	}
}

func (d *Driver) reconcileWitnessOnce(ctx context.Context) {
	_ = d.RefreshPeersFromCRDs(ctx)
	d.mu.RLock()
	peersCopy := make(map[string]NodePeer, len(d.peers))
	for k, v := range d.peers {
		peersCopy[k] = v
	}
	volsCopy := make([]*volumeRecord, 0, len(d.volumes))
	for _, v := range d.volumes {
		if len(v.ReplicaNodes) > 0 {
			cp := *v
			volsCopy = append(volsCopy, &cp)
		}
	}
	d.mu.RUnlock()

	if len(volsCopy) == 0 {
		return
	}

	// Probe each node once per cycle with a 3-strike debounce (~45s) before
	// treating a node as down so brief DaemonSet restarts or scrubs never flap epochs.
	alive := make(map[string]bool, len(peersCopy))
	confirmedDown := make(map[string]bool, len(peersCopy))
	for name, p := range peersCopy {
		pctx, cancel := context.WithTimeout(ctx, 4*time.Second)
		_, err := p.Client.Ping(pctx)
		cancel()
		d.mu.Lock()
		if err == nil {
			d.downStrikes[name] = 0
			alive[name] = true
		} else {
			d.downStrikes[name]++
			if d.downStrikes[name] >= 3 {
				confirmedDown[name] = true
			}
		}
		d.mu.Unlock()
	}

	for _, v := range volsCopy {
		primAlive := alive[v.PrimaryNode]
		primConfirmedDown := confirmedDown[v.PrimaryNode]
		var healthyReps []string
		var deadReps []string
		for _, rn := range v.ReplicaNodes {
			if alive[rn] {
				healthyReps = append(healthyReps, rn)
			} else {
				deadReps = append(deadReps, rn)
			}
		}

		if !primAlive {
			d.mu.Lock()
			delete(d.peersSynced, v.ID)
			d.mu.Unlock()
		} else {
			// Ensure primary engine has current replica peer list persisted and
			// standby replicas have empty peer lists (no reverse ping-pong).
			var peerAddrs []string
			for _, rn := range v.ReplicaNodes {
				if rp, ok := peersCopy[rn]; ok {
					h, pt := rp.PoolReplEndpoint(v.Pool)
					peerAddrs = append(peerAddrs, fmt.Sprintf("%s:%d", h, pt))
				}
			}
			fp := fmt.Sprintf("%s|%s", v.PrimaryNode, strings.Join(peerAddrs, ","))
			d.mu.RLock()
			already := d.peersSynced[v.ID] == fp
			d.mu.RUnlock()
			if !already && len(peerAddrs) > 0 {
				if primPeer, ok := peersCopy[v.PrimaryNode]; ok {
					pctx, cancel := context.WithTimeout(ctx, 5*time.Second)
					err := primPeer.PoolClient(v.Pool).SetPeers(pctx, v.ID, peerAddrs)
					cancel()
					if err == nil {
						for _, rn := range v.ReplicaNodes {
							if rp, ok := peersCopy[rn]; ok && alive[rn] {
								rctx, rcancel := context.WithTimeout(ctx, 3*time.Second)
								_ = rp.PoolClient(v.Pool).SetPeers(rctx, v.ID, nil)
								rcancel()
							}
						}
						d.mu.Lock()
						d.peersSynced[v.ID] = fp
						d.mu.Unlock()
					}
				}
			}
		}

		if v.ReplMode != "sync" {
			continue
		}

		// Case 1: Primary confirmed down (>= 3 strikes / ~45s) while a replica is alive
		if primConfirmedDown && len(healthyReps) > 0 && v.QuorumPolicy == "auto-failover" {
			newPrimaryName := healthyReps[0]
			newPrimary := peersCopy[newPrimaryName]
			newEpoch := v.Epoch + 1
			pcli := newPrimary.PoolClient(v.Pool)
			if err := pcli.SetEpoch(ctx, v.ID, newEpoch); err == nil {
				_ = pcli.SetDegraded(ctx, v.ID, len(deadReps) > 0 || !primAlive)
				newReplicas := append([]string{v.PrimaryNode}, healthyReps[1:]...)
				var peerAddrs []string
				for _, rn := range newReplicas {
					if rp, ok := peersCopy[rn]; ok {
						h, pt := rp.PoolReplEndpoint(v.Pool)
						peerAddrs = append(peerAddrs, fmt.Sprintf("%s:%d", h, pt))
					}
				}
				_ = pcli.SetPeers(ctx, v.ID, peerAddrs)

				d.mu.Lock()
				if cur, ok := d.volumes[v.ID]; ok {
					cur.PrimaryNode = newPrimaryName
					cur.ReplicaNodes = newReplicas
					cur.Epoch = newEpoch
					cur.Degraded = true
				}
				d.mu.Unlock()
				log.Printf("ichor-witness: promoted %s to primary for %s at epoch=%d (fenced %s)", newPrimaryName, v.ID, newEpoch, v.PrimaryNode)
				_ = d.crds.UpsertVolume(ctx, v.ID, v1alpha1.IchorVolumeSpec{
					VolumeID:     v.ID,
					Pool:         v.Pool,
					SizeBytes:    uint64(v.SizeBytes),
					ReplMode:     v.ReplMode,
					Replicas:     v.Replicas,
					Compression:  v.Compression,
					Encrypted:    v.Encrypted,
					AccessMode:   v.AccessMode,
					QuorumPolicy: v.QuorumPolicy,
					ShareService: v.ShareService,
					PrimaryNode:  newPrimaryName,
					ReplicaNodes: newReplicas,
					Epoch:        newEpoch,
				}, v1alpha1.IchorVolumeStatus{
					Phase:           "Degraded",
					HealthyReplicas: healthyReps,
					Degraded:        true,
					Message:         fmt.Sprintf("auto-failover promoted %s at epoch %d", newPrimaryName, newEpoch),
				})
			}
			continue
		}

		// Case 2: Primary is alive, previously degraded, and all replicas are back online -> delta resync!
		if primAlive && v.Degraded && len(deadReps) == 0 {
			primPeer := peersCopy[v.PrimaryNode]
			pcli := primPeer.PoolClient(v.Pool)
			allOK := true
			for _, rn := range v.ReplicaNodes {
				if rp, ok := peersCopy[rn]; ok {
					h, pt := rp.PoolReplEndpoint(v.Pool)
					if _, err := pcli.ResyncPeer(ctx, v.ID, fmt.Sprintf("%s:%d", h, pt)); err != nil {
						allOK = false
					}
				}
			}
			if allOK {
				_ = pcli.SetDegraded(ctx, v.ID, false)
				d.mu.Lock()
				if cur, ok := d.volumes[v.ID]; ok {
					cur.Degraded = false
				}
				d.mu.Unlock()
				allHealthy := append([]string{v.PrimaryNode}, v.ReplicaNodes...)
				log.Printf("ichor-witness: delta-rebuilt all replicas for %s, restored Ready state", v.ID)
				_ = d.crds.UpsertVolume(ctx, v.ID, v1alpha1.IchorVolumeSpec{
					VolumeID:     v.ID,
					Pool:         v.Pool,
					SizeBytes:    uint64(v.SizeBytes),
					ReplMode:     v.ReplMode,
					Replicas:     v.Replicas,
					Compression:  v.Compression,
					Encrypted:    v.Encrypted,
					AccessMode:   v.AccessMode,
					QuorumPolicy: v.QuorumPolicy,
					ShareService: v.ShareService,
					PrimaryNode:  v.PrimaryNode,
					ReplicaNodes: v.ReplicaNodes,
					Epoch:        v.Epoch,
				}, v1alpha1.IchorVolumeStatus{
					Phase:           "Ready",
					HealthyReplicas: allHealthy,
					Degraded:        false,
				})
			}
		}
	}
}

func splitHostPort(addr string, def uint16) (string, uint16) {
	h, pstr, err := net.SplitHostPort(addr)
	if err != nil {
		return addr, def
	}
	var p uint16
	_, _ = fmt.Sscanf(pstr, "%d", &p)
	if p == 0 {
		p = def
	}
	return h, p
}

func (d *Driver) Run(ctx context.Context) error {
	scheme, addr, err := parseEndpoint(d.cfg.Endpoint)
	if err != nil {
		return err
	}
	if scheme == "unix" {
		_ = os.MkdirAll(filepath.Dir(addr), 0o755)
		_ = os.Remove(addr)
	}
	lis, err := net.Listen(scheme, addr)
	if err != nil {
		return fmt.Errorf("listen %s://%s: %w", scheme, addr, err)
	}
	d.server = grpc.NewServer()
	csipb.RegisterIdentityServer(d.server, d)
	if d.cfg.Mode == "controller" || d.cfg.Mode == "all" {
		csipb.RegisterControllerServer(d.server, d)
	}
	if d.cfg.Mode == "node" || d.cfg.Mode == "all" {
		csipb.RegisterNodeServer(d.server, d)
	}

	errCh := make(chan error, 1)
	go func() {
		errCh <- d.server.Serve(lis)
	}()

	select {
	case <-ctx.Done():
		done := make(chan struct{})
		go func() {
			d.server.GracefulStop()
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			d.server.Stop()
		}
		return nil
	case err := <-errCh:
		return err
	}
}

func (d *Driver) Stop() {
	if d.server != nil {
		d.server.GracefulStop()
	}
}

func parseEndpoint(ep string) (string, string, error) {
	u, err := url.Parse(ep)
	if err != nil {
		return "", "", err
	}
	switch strings.ToLower(u.Scheme) {
	case "unix":
		p := u.Path
		if u.Host != "" {
			p = "/" + u.Host + p
		}
		return "unix", p, nil
	case "tcp":
		return "tcp", u.Host, nil
	default:
		if strings.HasPrefix(ep, "/") {
			return "unix", ep, nil
		}
		return "", "", fmt.Errorf("unsupported CSI endpoint scheme %q", ep)
	}
}

// Identity RPCs

func (d *Driver) GetPluginInfo(_ context.Context, _ *csipb.GetPluginInfoRequest) (*csipb.GetPluginInfoResponse, error) {
	return &csipb.GetPluginInfoResponse{
		Name:          DriverName,
		VendorVersion: DriverVersion,
	}, nil
}

func (d *Driver) GetPluginCapabilities(_ context.Context, _ *csipb.GetPluginCapabilitiesRequest) (*csipb.GetPluginCapabilitiesResponse, error) {
	return &csipb.GetPluginCapabilitiesResponse{
		Capabilities: []*csipb.PluginCapability{
			{
				Type: &csipb.PluginCapability_Service_{
					Service: &csipb.PluginCapability_Service{
						Type: csipb.PluginCapability_Service_CONTROLLER_SERVICE,
					},
				},
			},
			{
				Type: &csipb.PluginCapability_Service_{
					Service: &csipb.PluginCapability_Service{
						Type: csipb.PluginCapability_Service_VOLUME_ACCESSIBILITY_CONSTRAINTS,
					},
				},
			},
			{
				Type: &csipb.PluginCapability_VolumeExpansion_{
					VolumeExpansion: &csipb.PluginCapability_VolumeExpansion{
						Type: csipb.PluginCapability_VolumeExpansion_ONLINE,
					},
				},
			},
		},
	}, nil
}

func (d *Driver) Probe(ctx context.Context, _ *csipb.ProbeRequest) (*csipb.ProbeResponse, error) {
	if d.engine != nil {
		if _, err := d.engine.Ping(ctx); err != nil {
			return &csipb.ProbeResponse{Ready: wrapperspb.Bool(false)}, nil
		}
	}
	return &csipb.ProbeResponse{Ready: wrapperspb.Bool(true)}, nil
}
