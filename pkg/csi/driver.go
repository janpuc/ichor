package csi

import (
	"context"
	"errors"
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
	DriverVersion   = "0.3.0"
	TopologyNodeKey = "topology.ichor.janpuc.com/node"

	ParamReplMode     = "ichor.janpuc.com/replication"
	ParamReplicas     = "ichor.janpuc.com/replicas"
	ParamCompression  = "ichor.janpuc.com/compression"
	ParamEncrypted    = "ichor.janpuc.com/encrypted"
	ParamPool               = "ichor.janpuc.com/pool"
	ParamQuorumPolicy       = "ichor.janpuc.com/quorumPolicy"
	ParamTopologyMode       = "ichor.janpuc.com/topologyMode"
	ParamRemoteAttachPolicy = "ichor.janpuc.com/remoteAttachPolicy"

	DefaultPoolName      = "default"
	DefaultVolumeSize    int64 = 1 << 30 // 1 GiB
	witnessAlignCooldown       = 45 * time.Second
)

type NodePoolPeer struct {
	Name     string
	ReplHost string
	ReplPort uint16
}

type NodePeer struct {
	NodeName              string
	AgentAddress          string // http://ip:7421 (or empty for local unix socket)
	ReplHost              string
	ReplPort              uint16
	Pools                 map[string]NodePoolPeer
	LocalizeDisabledPools []string
	Client                *engineclient.Client
}

func (p NodePeer) CanLocalize(pool string) bool {
	for _, dp := range p.LocalizeDisabledPools {
		if dp == "*" || dp == pool {
			return false
		}
	}
	return true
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
	AutoLocalize  AutoLocalizeConfig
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
	stageSem     chan struct{}

	mu               sync.RWMutex
	nowFunc          func() time.Time
	peers            map[string]NodePeer
	lastPeersRefresh time.Time
	lastVolsRefresh  time.Time
	lastPromotedAt   map[string]time.Time
	publishedAt      map[string]time.Time
	peersSynced      map[string]string
	downStrikes       map[string]int
	driftStrikes      map[string]int
	resyncInFlight    map[string]bool
	corruptPrimary    map[string]string
	remoteAttachSince map[string]time.Time
	localizeInFlight  map[string]bool
	localizedAt       map[string]time.Time
	volumes           map[string]*volumeRecord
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
	ReplMode           string
	Replicas           int
	DesiredReplicas    int
	Compression        bool
	Encrypted          bool
	AccessMode         string // "RWO" or "RWX"
	QuorumPolicy       string // "strict" or "auto-failover"
	TopologyMode       string // "any" or "strict"
	RemoteAttachPolicy string // "auto-localize", "fallback", or "none"
	ShareService       string
	PrimaryNode  string
	ReplicaNodes []string
	Epoch        uint64
	Degraded     bool
	PublishedTo  map[string]bool
	SourceSnapID string
}

func (v *volumeRecord) toCRDSpec() v1alpha1.IchorVolumeSpec {
	return v1alpha1.IchorVolumeSpec{
		VolumeID:     v.ID,
		Pool:         v.Pool,
		SizeBytes:    uint64(v.SizeBytes),
		ReplMode:           v.ReplMode,
		Replicas:           v.Replicas,
		DesiredReplicas:    v.DesiredReplicas,
		Compression:        v.Compression,
		Encrypted:          v.Encrypted,
		AccessMode:         v.AccessMode,
		QuorumPolicy:       v.QuorumPolicy,
		TopologyMode:       v.TopologyMode,
		RemoteAttachPolicy: v.RemoteAttachPolicy,
		ShareService:       v.ShareService,
		PrimaryNode:  v.PrimaryNode,
		ReplicaNodes: v.ReplicaNodes,
		Epoch:        v.Epoch,
	}
}

func (v *volumeRecord) effectiveTopologyMode() string {
	if v.AccessMode == "RWX" {
		return "any"
	}
	if v.TopologyMode == "any" || v.TopologyMode == "strict" {
		return v.TopologyMode
	}
	if v.ReplMode == "async" || v.ReplMode == "sync" {
		return "any"
	}
	return "strict"
}

func (v *volumeRecord) effectiveRemoteAttachPolicy() string {
	if v.AccessMode == "RWX" {
		return "none"
	}
	if v.RemoteAttachPolicy == "auto-localize" || v.RemoteAttachPolicy == "fallback" || v.RemoteAttachPolicy == "none" {
		return v.RemoteAttachPolicy
	}
	if (v.ReplMode == "async" || v.ReplMode == "sync") && v.effectiveTopologyMode() == "any" {
		return "auto-localize"
	}
	return "none"
}

func (v *volumeRecord) allNodes() []string {
	out := make([]string, 0, 1+len(v.ReplicaNodes))
	if v.PrimaryNode != "" {
		out = append(out, v.PrimaryNode)
	}
	return append(out, v.ReplicaNodes...)
}

func peerReplAddrs(peers map[string]NodePeer, pool string, nodes []string) []string {
	addrs := make([]string, 0, len(nodes))
	for _, rn := range nodes {
		if rp, ok := peers[rn]; ok {
			h, pt := rp.PoolReplEndpoint(pool)
			if h != "" {
				addrs = append(addrs, fmt.Sprintf("%s:%d", h, pt))
			}
		}
	}
	return addrs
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
			if eng == nil || name == DefaultPoolName {
				eng = c
			}
		}
	}
	if cfg.CRDStore == nil {
		cfg.CRDStore = v1alpha1.NewStore(nil, "")
	}
	d := &Driver{
		cfg:            cfg,
		engine:         eng,
		localPools:     localPools,
		crds:           cfg.CRDStore,
		shareManager:   cfg.ShareManager,
		stageSem:       make(chan struct{}, 2),
		nowFunc:        time.Now,
		peers:          make(map[string]NodePeer),
		lastPromotedAt: make(map[string]time.Time),
		publishedAt:    make(map[string]time.Time),
		peersSynced:    make(map[string]string),
		downStrikes:       make(map[string]int),
		driftStrikes:      make(map[string]int),
		resyncInFlight:    make(map[string]bool),
		corruptPrimary:    make(map[string]string),
		remoteAttachSince: make(map[string]time.Time),
		localizeInFlight:  make(map[string]bool),
		localizedAt:       make(map[string]time.Time),
		volumes:           make(map[string]*volumeRecord),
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
			NodeName:              n.NodeName,
			AgentAddress:          n.AgentAddress,
			ReplHost:              host,
			ReplPort:              port,
			Pools:                 poolsMap,
			LocalizeDisabledPools: append([]string(nil), n.LocalizeDisabledPools...),
			Client:                engineclient.NewHTTP(n.AgentAddress),
		})
	}
	d.SetPeers(peers)
	d.mu.Lock()
	d.lastPeersRefresh = time.Now()
	d.mu.Unlock()
	return nil
}

// RefreshPeersFromCRDsIfStale skips API server LIST calls while the cached
// peer table is fresh, cutting steady-state Kubernetes API reads by >95%.
func (d *Driver) RefreshPeersFromCRDsIfStale(ctx context.Context, maxAge time.Duration) error {
	d.mu.RLock()
	fresh := len(d.peers) > 0 && time.Since(d.lastPeersRefresh) < maxAge
	d.mu.RUnlock()
	if fresh {
		return nil
	}
	return d.RefreshPeersFromCRDs(ctx)
}

// sanitizeReplicaNodes returns standby replicas with primaryNode and duplicates removed.
func sanitizeReplicaNodes(primaryNode string, replicas []string) []string {
	if len(replicas) == 0 {
		return nil
	}
	seen := make(map[string]bool, len(replicas))
	out := make([]string, 0, len(replicas))
	for _, rn := range replicas {
		if rn == "" || rn == primaryNode || seen[rn] {
			continue
		}
		seen[rn] = true
		out = append(out, rn)
	}
	return out
}

// isCorruptEngineError reports whether err indicates on-disk extent corruption
// or bitrot on the engine rather than a transient network or timeout failure.
func isCorruptEngineError(err error) bool {
	if err == nil {
		return false
	}
	var ee *engineclient.EngineError
	if errors.As(err, &ee) {
		if ee.Code == "corrupt" || ee.Code == "bitrot" {
			return true
		}
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "[corrupt]") ||
		strings.Contains(msg, "[bitrot]") ||
		strings.Contains(msg, "bad extent magic") ||
		strings.Contains(msg, "crc32c") ||
		strings.Contains(msg, "xxh64 mismatch")
}

// applyVolumeEntryLocked merges one IchorVolume CRD entry into d.volumes.
// Caller must hold d.mu.Lock().
func (d *Driver) applyVolumeEntryLocked(ve v1alpha1.VolumeEntry) {
	pool := ve.Spec.Pool
	if pool == "" {
		pool = DefaultPoolName
	}
	accessMode := ve.Spec.AccessMode
	if accessMode == "" {
		accessMode = "RWO"
	}
	cleanReplicas := sanitizeReplicaNodes(ve.Spec.PrimaryNode, ve.Spec.ReplicaNodes)
	if existing, exists := d.volumes[ve.Spec.VolumeID]; exists {
		// Keep HA controller replicas synchronized with the latest CRD epoch/primary
		if ve.Spec.Epoch > existing.Epoch ||
			(ve.Spec.Epoch == existing.Epoch && existing.PrimaryNode != ve.Spec.PrimaryNode) ||
			existing.Degraded != ve.Status.Degraded ||
			existing.SizeBytes != int64(ve.Spec.SizeBytes) {
			if existing.PrimaryNode != ve.Spec.PrimaryNode {
				delete(d.corruptPrimary, ve.Spec.VolumeID)
				if d.metrics != nil {
					d.metrics.SetCorruptPrimaries(len(d.corruptPrimary))
				}
			}
			existing.PrimaryNode = ve.Spec.PrimaryNode
			existing.ReplicaNodes = cleanReplicas
			existing.Epoch = ve.Spec.Epoch
			existing.Degraded = ve.Status.Degraded
			if ve.Spec.SizeBytes > 0 {
				existing.SizeBytes = int64(ve.Spec.SizeBytes)
			}
			if ve.Spec.ShareService != "" {
				existing.ShareService = ve.Spec.ShareService
			}
			if ve.Spec.TopologyMode != "" {
				existing.TopologyMode = ve.Spec.TopologyMode
			}
			if ve.Spec.RemoteAttachPolicy != "" {
				existing.RemoteAttachPolicy = ve.Spec.RemoteAttachPolicy
			}
			if ve.Spec.DesiredReplicas > 0 {
				existing.DesiredReplicas = ve.Spec.DesiredReplicas
			}
			delete(d.peersSynced, ve.Spec.VolumeID)
		}
		return
	}
	pub := make(map[string]bool)
	if ve.Status.AttachedNode != "" {
		pub[ve.Status.AttachedNode] = true
	}
	d.volumes[ve.Spec.VolumeID] = &volumeRecord{
		ID:                 ve.Spec.VolumeID,
		Name:               ve.Spec.VolumeID,
		Pool:               pool,
		SizeBytes:          int64(ve.Spec.SizeBytes),
		ReplMode:           ve.Spec.ReplMode,
		Replicas:           ve.Spec.Replicas,
		DesiredReplicas:    ve.Spec.DesiredReplicas,
		Compression:        ve.Spec.Compression,
		Encrypted:          ve.Spec.Encrypted,
		AccessMode:         accessMode,
		QuorumPolicy:       ve.Spec.QuorumPolicy,
		TopologyMode:       ve.Spec.TopologyMode,
		RemoteAttachPolicy: ve.Spec.RemoteAttachPolicy,
		ShareService:       ve.Spec.ShareService,
		PrimaryNode:        ve.Spec.PrimaryNode,
		ReplicaNodes:       cleanReplicas,
		Epoch:              ve.Spec.Epoch,
		Degraded:           ve.Status.Degraded,
		PublishedTo:        pub,
	}
}

// refreshVolumeFromCRD fetches one IchorVolume CRD by name (single GET, zero LIST)
// so HA controller replicas always observe the latest PrimaryNode and Epoch before
// publishing or promoting a volume.
func (d *Driver) refreshVolumeFromCRD(ctx context.Context, volID string) {
	if d.crds == nil || volID == "" {
		return
	}
	gctx, cancel := context.WithTimeout(ctx, 4*time.Second)
	ve, err := d.crds.GetVolume(gctx, volID)
	cancel()
	if err != nil || ve == nil {
		return
	}
	d.mu.Lock()
	d.applyVolumeEntryLocked(*ve)
	d.metrics.SetCounts(len(d.volumes), len(d.snapshots))
	d.mu.Unlock()
}

// queryVolumeEpochs probes the given replica nodes in parallel for their current
// on-disk engine epoch for `volID`, returning per-node epochs and the maximum.
func (d *Driver) queryVolumeEpochs(
	ctx context.Context,
	volID, poolName string,
	nodes []string,
	peers map[string]NodePeer,
) (map[string]uint64, uint64) {
	type res struct {
		node  string
		epoch uint64
	}
	ch := make(chan res, len(nodes))
	launched := 0
	for _, n := range nodes {
		p, ok := peers[n]
		if !ok || p.Client == nil || !p.HasPool(poolName) {
			continue
		}
		launched++
		go func(nodeName string, peer NodePeer) {
			pctx, cancel := context.WithTimeout(ctx, 4*time.Second)
			vols, err := peer.PoolClient(poolName).ListVolumes(pctx)
			cancel()
			var ep uint64
			if err == nil {
				for _, lv := range vols {
					if lv.ID == volID {
						ep = lv.Epoch
						break
					}
				}
			}
			ch <- res{node: nodeName, epoch: ep}
		}(n, p)
	}
	epochs := make(map[string]uint64, launched)
	var maxEp uint64
	for i := 0; i < launched; i++ {
		r := <-ch
		if r.epoch > 0 {
			epochs[r.node] = r.epoch
			if r.epoch > maxEp {
				maxEp = r.epoch
			}
		}
	}
	return epochs, maxEp
}

// HydrateVolumesFromCRDs restores and synchronizes IchorVolume metadata across
// HA controller replicas without listing IchorSnapshots.
func (d *Driver) HydrateVolumesFromCRDs(ctx context.Context) error {
	vols, err := d.crds.ListVolumes(ctx)
	if err != nil {
		return err
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, ve := range vols {
		d.applyVolumeEntryLocked(ve)
	}
	d.lastVolsRefresh = time.Now()
	d.metrics.SetCounts(len(d.volumes), len(d.snapshots))
	return nil
}

// HydrateFromCRDs restores volume and snapshot metadata across HA controller replicas.
func (d *Driver) HydrateFromCRDs(ctx context.Context) error {
	if err := d.HydrateVolumesFromCRDs(ctx); err != nil {
		return err
	}
	snaps, err := d.crds.ListSnapshots(ctx)
	if err != nil {
		return err
	}
	d.mu.Lock()
	defer d.mu.Unlock()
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
	// Reconcile immediately upon acquiring leader lease (no startup sleep) so
	// standby node crashes during a leader handoff enable degraded writes well
	// inside the engine's sync retry budget.
	if ctx.Err() != nil {
		return
	}
	d.reconcileWitnessOnce(ctx)
	ticker := time.NewTicker(5 * time.Second)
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

// promoteVolumePrimary atomically promotes `newPrimary` to own `volID`, bumps
// epoch strictly above all known replica epochs, updates peer lists on primary
// and standby replicas, persists the CRD, and optionally synchronizes data
// either from `oldPrimary -> newPrimary` before handoff (`syncFromOldPrimary`)
// or from `newPrimary -> standbys` after alignment (`triggerResync`).
func (d *Driver) now() time.Time {
	if d.nowFunc != nil {
		return d.nowFunc()
	}
	return time.Now()
}

func (d *Driver) promoteVolumePrimary(
	ctx context.Context,
	volID, newPrimary string,
	peers map[string]NodePeer,
	alive map[string]bool,
	minEpoch uint64,
	degraded bool,
	triggerResync bool,
	syncFromOldPrimary bool,
	reason string,
) error {
	newPrimPeer, ok := peers[newPrimary]
	if !ok || newPrimPeer.Client == nil {
		return fmt.Errorf("new primary peer %s not found", newPrimary)
	}

	d.mu.RLock()
	cur, exists := d.volumes[volID]
	if !exists {
		d.mu.RUnlock()
		return fmt.Errorf("volume %s not found", volID)
	}
	samePrimary := cur.PrimaryNode == newPrimary
	if samePrimary && minEpoch < cur.Epoch {
		d.mu.RUnlock()
		return nil
	}
	oldPrimary := cur.PrimaryNode
	poolName := cur.Pool
	baseEpoch := cur.Epoch
	if minEpoch > baseEpoch {
		baseEpoch = minEpoch
	}
	newEpoch := baseEpoch + 1
	newReplicas := make([]string, 0, len(cur.ReplicaNodes))
	if oldPrimary != "" && oldPrimary != newPrimary {
		newReplicas = append(newReplicas, oldPrimary)
	}
	for _, rn := range cur.ReplicaNodes {
		if rn != newPrimary && rn != oldPrimary {
			newReplicas = append(newReplicas, rn)
		}
	}
	d.mu.RUnlock()

	// Planned primary handoff (pod moved from oldPrimary to replica newPrimary):
	// drain and delta-resync oldPrimary -> newPrimary BEFORE promoting newPrimary
	// so the target node is guaranteed byte-for-byte caught up (never stale).
	if syncFromOldPrimary && !samePrimary && oldPrimary != "" {
		if oldPeer, ok := peers[oldPrimary]; ok && oldPeer.Client != nil && (alive == nil || alive[oldPrimary]) {
			oldCli := oldPeer.PoolClient(poolName)
			pingCtx, pingCancel := context.WithTimeout(ctx, 3*time.Second)
			_, pingErr := oldCli.Ping(pingCtx)
			pingCancel()
			if pingErr == nil {
				drainCtx, drainCancel := context.WithTimeout(ctx, 2*time.Minute)
				_, _ = oldCli.DrainVolume(drainCtx, volID)
				drainCancel()

				nh, np := newPrimPeer.PoolReplEndpoint(poolName)
				if nh != "" {
					syncCtx, syncCancel := context.WithTimeout(ctx, 10*time.Minute)
					res, serr := oldCli.ResyncPeer(syncCtx, volID, fmt.Sprintf("%s:%d", nh, np))
					syncCancel()
					if serr != nil {
						return fmt.Errorf("pre-promote resync %s -> %s failed: %w", oldPrimary, newPrimary, serr)
					}
					log.Printf("ichor-witness: pre-promote resync %s (%s -> %s) complete (extents=%d bytes=%d)",
						volID, oldPrimary, newPrimary, res.ExtentsRebuilt, res.BytesSent)
				}
			}
		}
	}

	pcli := newPrimPeer.PoolClient(poolName)
	pctx, pcancel := context.WithTimeout(ctx, 5*time.Second)
	err := pcli.SetEpoch(pctx, volID, newEpoch)
	pcancel()
	if err != nil {
		return err
	}

	dctx, dcancel := context.WithTimeout(ctx, 5*time.Second)
	_ = pcli.SetDegraded(dctx, volID, degraded)
	dcancel()

	// Clear reverse peers on alive standby replicas first to avoid ping-pong
	allReplicasCleared := true
	for _, rn := range newReplicas {
		rp, ok := peers[rn]
		if !ok || rp.Client == nil || (alive != nil && !alive[rn]) {
			allReplicasCleared = false
			continue
		}
		rctx, rcancel := context.WithTimeout(ctx, 3*time.Second)
		if rerr := rp.PoolClient(poolName).SetPeers(rctx, volID, nil); rerr != nil {
			allReplicasCleared = false
		}
		rcancel()
	}

	newPeerAddrs := peerReplAddrs(peers, poolName, newReplicas)
	sctx, scancel := context.WithTimeout(ctx, 5*time.Second)
	setPeersErr := pcli.SetPeers(sctx, volID, newPeerAddrs)
	scancel()

	// Retarget any third-node remote-attached ublk device to follow the new primary seamlessly
	if newHost, newPort := newPrimPeer.PoolReplEndpoint(poolName); newHost != "" && newPort > 0 {
		for nodeName, np := range peers {
			if nodeName == newPrimary || np.Client == nil || (alive != nil && !alive[nodeName]) {
				continue
			}
			rtCtx, rtCancel := context.WithTimeout(ctx, 3*time.Second)
			if retargeted, rerr := np.PoolClient(poolName).RetargetRemote(rtCtx, volID, newHost, newPort); rerr == nil && retargeted {
				log.Printf("ichor-witness: retargeted remote-attached %s on %s -> %s (%s:%d)", volID, nodeName, newPrimary, newHost, newPort)
			}
			rtCancel()
		}
	}

	d.mu.Lock()
	var recCopy volumeRecord
	if cur, ok := d.volumes[volID]; ok {
		cur.PrimaryNode = newPrimary
		cur.ReplicaNodes = sanitizeReplicaNodes(newPrimary, newReplicas)
		cur.Epoch = newEpoch
		cur.Degraded = degraded
		recCopy = *cur
		d.lastPromotedAt[volID] = d.now()
		delete(d.corruptPrimary, volID)
		if d.metrics != nil {
			d.metrics.SetCorruptPrimaries(len(d.corruptPrimary))
		}
		if setPeersErr == nil && allReplicasCleared && len(newPeerAddrs) > 0 {
			d.peersSynced[volID] = fmt.Sprintf("%s|%s", newPrimary, strings.Join(newPeerAddrs, ","))
		} else {
			delete(d.peersSynced, volID)
		}
	}
	d.mu.Unlock()

	healthy := []string{newPrimary}
	for _, rn := range newReplicas {
		if alive == nil || alive[rn] {
			healthy = append(healthy, rn)
		}
	}
	phase := "Ready"
	if degraded {
		phase = "Degraded"
	}
	log.Printf("ichor-witness: promoted %s to primary for %s at epoch=%d (prev=%s, %s)", newPrimary, volID, newEpoch, oldPrimary, reason)
	_ = d.crds.UpsertVolume(ctx, volID, recCopy.toCRDSpec(), v1alpha1.IchorVolumeStatus{
		Phase:           phase,
		HealthyReplicas: healthy,
		Degraded:        degraded,
		Message:         reason,
	})

	if triggerResync && len(newPeerAddrs) > 0 {
		for _, rn := range newReplicas {
			if rp, ok := peers[rn]; ok && (alive == nil || alive[rn]) {
				h, pt := rp.PoolReplEndpoint(poolName)
				if h != "" {
					rctx, rcancel := context.WithTimeout(ctx, 10*time.Minute)
					res, rerr := pcli.ResyncPeer(rctx, volID, fmt.Sprintf("%s:%d", h, pt))
					rcancel()
					if rerr != nil {
						log.Printf("ichor-witness: delta resync %s -> %s failed: %v", volID, rn, rerr)
					} else {
						log.Printf("ichor-witness: delta resync %s -> %s complete (extents=%d bytes=%d)", volID, rn, res.ExtentsRebuilt, res.BytesSent)
					}
				}
			}
		}
	}
	return nil
}

func (d *Driver) reconcileWitnessOnce(ctx context.Context) {
	_ = d.RefreshPeersFromCRDsIfStale(ctx, 180*time.Second)
	d.mu.RLock()
	needVolRefresh := len(d.volumes) == 0 || time.Since(d.lastVolsRefresh) >= 120*time.Second
	d.mu.RUnlock()
	if needVolRefresh {
		_ = d.HydrateVolumesFromCRDs(ctx)
	}
	d.mu.RLock()
	peersCopy := make(map[string]NodePeer, len(d.peers))
	for k, v := range d.peers {
		peersCopy[k] = v
	}
	volsCopy := make([]*volumeRecord, 0, len(d.volumes))
	poolsNeeded := make(map[string]bool)
	for _, v := range d.volumes {
		cp := *v
		if len(v.PublishedTo) > 0 {
			cp.PublishedTo = make(map[string]bool, len(v.PublishedTo))
			for pn, ok := range v.PublishedTo {
				cp.PublishedTo[pn] = ok
			}
		} else {
			cp.PublishedTo = nil
		}
		volsCopy = append(volsCopy, &cp)
		poolsNeeded[v.Pool] = true
	}
	d.mu.RUnlock()

	if len(volsCopy) == 0 {
		return
	}

	// Probe all peers in parallel via ListVolumes (single lightweight RPC per node
	// that checks liveness AND discovers live mounted ublk ownership, remote-attach
	// targets, and on-disk epoch).
	type nodeProbe struct {
		name          string
		ok            bool
		mounted       map[string]bool
		remoteMounted map[string]bool
		remoteTarget  map[string]string
		epochs        map[string]uint64
		logicalBytes  map[string]uint64
		physicalBytes map[string]uint64
	}
	probeCh := make(chan nodeProbe, len(peersCopy))
	for name, p := range peersCopy {
		go func(nodeName string, peer NodePeer) {
			res := nodeProbe{
				name:          nodeName,
				mounted:       make(map[string]bool),
				remoteMounted: make(map[string]bool),
				remoteTarget:  make(map[string]string),
				epochs:        make(map[string]uint64),
				logicalBytes:  make(map[string]uint64),
				physicalBytes: make(map[string]uint64),
			}
			if peer.Client == nil {
				probeCh <- res
				return
			}
			for pool := range poolsNeeded {
				if !peer.HasPool(pool) {
					continue
				}
				pctx, cancel := context.WithTimeout(ctx, 4*time.Second)
				vols, err := peer.PoolClient(pool).ListVolumes(pctx)
				cancel()
				if err == nil {
					res.ok = true
					for _, lv := range vols {
						if lv.DevicePath != "" {
							if lv.RemoteHost != "" || lv.ReplMode == "remote" {
								res.remoteTarget[lv.ID] = lv.RemoteHost
								res.remoteMounted[lv.ID] = true
							} else {
								res.mounted[lv.ID] = true
							}
						}
						if lv.Epoch > res.epochs[lv.ID] {
							res.epochs[lv.ID] = lv.Epoch
						}
						if lv.RemoteHost == "" && lv.ReplMode != "remote" {
							res.logicalBytes[lv.ID] = lv.LogicalBytes
							res.physicalBytes[lv.ID] = lv.PhysicalBytes
						}
					}
				}
			}
			probeCh <- res
		}(name, p)
	}

	alive := make(map[string]bool, len(peersCopy))
	standbyDown := make(map[string]bool, len(peersCopy))
	confirmedDown := make(map[string]bool, len(peersCopy))
	mountedByNode := make(map[string]map[string]bool, len(peersCopy))
	remoteMountedByNode := make(map[string]map[string]bool, len(peersCopy))
	remoteTargetByVol := make(map[string]string)
	epochByNode := make(map[string]map[string]uint64, len(peersCopy))
	logicalBytesByNode := make(map[string]map[string]uint64, len(peersCopy))
	physicalBytesByNode := make(map[string]map[string]uint64, len(peersCopy))
	maxEpochByVol := make(map[string]uint64)
	for range peersCopy {
		pr := <-probeCh
		mountedByNode[pr.name] = pr.mounted
		remoteMountedByNode[pr.name] = pr.remoteMounted
		epochByNode[pr.name] = pr.epochs
		logicalBytesByNode[pr.name] = pr.logicalBytes
		physicalBytesByNode[pr.name] = pr.physicalBytes
		for vid, rhost := range pr.remoteTarget {
			remoteTargetByVol[vid] = rhost
		}
		for vid, ep := range pr.epochs {
			if ep > maxEpochByVol[vid] {
				maxEpochByVol[vid] = ep
			}
		}
		d.mu.Lock()
		if pr.ok {
			d.downStrikes[pr.name] = 0
			alive[pr.name] = true
		} else {
			d.downStrikes[pr.name]++
			// Invalidate cached peer IPs immediately if a node pod restarted with a new IP
			d.lastPeersRefresh = time.Time{}
			// Standby-only degrade fires on strike 1 (~1-5s, well inside the engine's 20s sync
			// retry window) so 2-replica sync volumes never return -EIO or remount ext4 RO
			// during planned node reboots. Primary failover waits for 4 strikes (~20s+).
			if d.downStrikes[pr.name] >= 1 {
				standbyDown[pr.name] = true
			}
			if d.downStrikes[pr.name] >= 4 {
				confirmedDown[pr.name] = true
			}
		}
		d.mu.Unlock()
	}

	// Fast-path parallel Case 1b: before iterating slow per-volume operations
	// (SetPeers, CRD patches, promotions), immediately enable degraded single-node
	// writes in parallel on every alive auto-failover sync primary whose standby
	// replica(s) just dropped below quorum. This collapses multi-volume degraded
	// activation from several seconds sequential to <50ms parallel so in-flight
	// EXT4 writes never time out with -EIO.
	type fastDegradeJob struct {
		vol         *volumeRecord
		healthyReps []string
		deadReps    []string
	}
	var degradeJobs []fastDegradeJob
	for _, v := range volsCopy {
		if v.ReplMode != "sync" || v.Degraded || v.QuorumPolicy != "auto-failover" || len(v.ReplicaNodes) == 0 {
			continue
		}
		if !alive[v.PrimaryNode] {
			continue
		}
		var hReps, dReps []string
		for _, rn := range v.ReplicaNodes {
			if alive[rn] {
				hReps = append(hReps, rn)
			} else {
				dReps = append(dReps, rn)
			}
		}
		if len(dReps) == 0 {
			continue
		}
		totalNodes := 1 + len(v.ReplicaNodes)
		quorumNeeded := (totalNodes / 2) + 1
		if 1+len(hReps) >= quorumNeeded {
			continue
		}
		allDeadUnreachable := true
		for _, dn := range dReps {
			if !standbyDown[dn] {
				allDeadUnreachable = false
				break
			}
		}
		if allDeadUnreachable {
			degradeJobs = append(degradeJobs, fastDegradeJob{vol: v, healthyReps: hReps, deadReps: dReps})
		}
	}
	if len(degradeJobs) > 0 {
		var dg sync.WaitGroup
		for _, job := range degradeJobs {
			dg.Add(1)
			go func(j fastDegradeJob) {
				defer dg.Done()
				primPeer, ok := peersCopy[j.vol.PrimaryNode]
				if !ok || primPeer.Client == nil {
					return
				}
				dctx, dcancel := context.WithTimeout(ctx, 5*time.Second)
				err := primPeer.PoolClient(j.vol.Pool).SetDegraded(dctx, j.vol.ID, true)
				dcancel()
				if err != nil {
					return
				}
				d.mu.Lock()
				var recCopy volumeRecord
				if cur, ok := d.volumes[j.vol.ID]; ok {
					cur.Degraded = true
					recCopy = *cur
				}
				d.mu.Unlock()
				j.vol.Degraded = true
				healthy := append([]string{j.vol.PrimaryNode}, j.healthyReps...)
				msg := fmt.Sprintf("standby replica(s) %s down, degraded writes enabled on %s", strings.Join(j.deadReps, ","), j.vol.PrimaryNode)
				log.Printf("ichor-witness: %s for %s", msg, j.vol.ID)
				_ = d.crds.UpsertVolume(ctx, j.vol.ID, recCopy.toCRDSpec(), v1alpha1.IchorVolumeStatus{
					Phase:           "Degraded",
					HealthyReplicas: healthy,
					Degraded:        true,
					Message:         msg,
				})
			}(job)
		}
		dg.Wait()
	}

	for _, v := range volsCopy {
		// Stale PublishedTo sweep (applies to ALL volumes, including 1-replica local).
		// On a cold cluster reboot, pre-reboot IchorVolume.Status.AttachedNode entries
		// hydrate into PublishedTo with a zero publishedAt timestamp. As soon as a node
		// responds alive with no active local or remote ublk device for the volume,
		// prune the stale PublishedTo entry immediately so kube-controller-manager never
		// enters FailedAttachVolume backoff. Freshly published volumes keep a 45s grace
		// window while NodeStageVolume finishes mounting.
		if len(v.PublishedTo) > 0 {
			var pruned []string
			var recCopy volumeRecord
			remainingPub := 0
			d.mu.Lock()
			if cur, ok := d.volumes[v.ID]; ok {
				for pubNode := range v.PublishedTo {
					if !cur.PublishedTo[pubNode] {
						continue
					}
					if !alive[pubNode] || mountedByNode[pubNode][v.ID] || remoteMountedByNode[pubNode][v.ID] {
						continue
					}
					pubKey := v.ID + "|" + pubNode
					pubAt := d.publishedAt[pubKey]
					if pubAt.IsZero() || d.now().Sub(pubAt) >= witnessAlignCooldown {
						delete(cur.PublishedTo, pubNode)
						delete(d.publishedAt, pubKey)
						pruned = append(pruned, pubNode)
					}
				}
				remainingPub = len(cur.PublishedTo)
				recCopy = *cur
			}
			d.mu.Unlock()
			if len(pruned) > 0 {
				log.Printf("ichor-witness: pruned stale PublishedTo %v for %s (alive node has no active ublk mount)", pruned, v.ID)
				if remainingPub == 0 {
					phase := "Ready"
					if recCopy.Degraded {
						phase = "Degraded"
					}
					healthy := make([]string, 0, 1+len(recCopy.ReplicaNodes))
					for _, n := range recCopy.allNodes() {
						if alive[n] {
							healthy = append(healthy, n)
						}
					}
					if len(healthy) == 0 {
						healthy = recCopy.allNodes()
					}
					_ = d.crds.UpsertVolume(ctx, v.ID, recCopy.toCRDSpec(), v1alpha1.IchorVolumeStatus{
						Phase:           phase,
						AttachedNode:    "",
						HealthyReplicas: healthy,
						Degraded:        recCopy.Degraded,
					})
				}
			}
		}

		if len(v.ReplicaNodes) == 0 {
			continue
		}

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

		// Case 0: Live-writer primary alignment. If a healthy replica holds either the
		// active local ublk mount OR is the active target of a remote-attached ublk mount
		// while the CRD PrimaryNode does not, refresh CRD state first (to avoid HA
		// controller double-promotions on cached state), then promote the live writer
		// and delta-resync standby replicas automatically with zero pod restarts.
		if !mountedByNode[v.PrimaryNode][v.ID] {
			activeWriter := ""
			alignReason := ""
			for _, rn := range healthyReps {
				if mountedByNode[rn][v.ID] {
					activeWriter = rn
					alignReason = fmt.Sprintf("aligned primary to live mounted node %s", rn)
					break
				}
			}
			if activeWriter == "" {
				if rhost := remoteTargetByVol[v.ID]; rhost != "" {
					primHost := ""
					if pp, ok := peersCopy[v.PrimaryNode]; ok {
						primHost, _ = pp.PoolReplEndpoint(v.Pool)
					}
					if rhost != primHost {
						for _, rn := range healthyReps {
							if rp, ok := peersCopy[rn]; ok {
								rh, _ := rp.PoolReplEndpoint(v.Pool)
								if rh == rhost || rp.ReplHost == rhost {
									activeWriter = rn
									alignReason = fmt.Sprintf("aligned primary to live remote-attach target %s", rn)
									break
								}
							}
						}
					}
				}
			}
			if activeWriter != "" {
				d.refreshVolumeFromCRD(ctx, v.ID)
				d.mu.RLock()
				latestPrim := v.PrimaryNode
				var lastProm time.Time
				publishedToPrim := false
				publishedToWriter := false
				if cur, ok := d.volumes[v.ID]; ok {
					latestPrim = cur.PrimaryNode
					publishedToPrim = cur.PublishedTo[latestPrim]
					publishedToWriter = cur.PublishedTo[activeWriter]
				}
				lastProm = d.lastPromotedAt[v.ID]
				d.mu.RUnlock()
				if latestPrim != activeWriter {
					// Hysteresis guard: if the current primary is alive and was JUST promoted
					// (e.g. by ControllerPublishVolume while NodeStageVolume is still mounting),
					// or is explicitly published to CSI while the old node is still detaching,
					// do NOT ping-pong primary back during the staging grace window.
					if primAlive && !lastProm.IsZero() && d.now().Sub(lastProm) < witnessAlignCooldown {
						log.Printf("ichor-witness: deferring live-writer alignment for %s (%s -> %s): promoted %s ago",
							v.ID, latestPrim, activeWriter, d.now().Sub(lastProm).Round(time.Second))
						continue
					}
					if primAlive && publishedToPrim && !publishedToWriter {
						log.Printf("ichor-witness: deferring live-writer alignment for %s (%s -> %s): CSI published to %s",
							v.ID, latestPrim, activeWriter, latestPrim)
						continue
					}
					_ = d.promoteVolumePrimary(
						ctx,
						v.ID,
						activeWriter,
						peersCopy,
						alive,
						maxEpochByVol[v.ID],
						!primAlive,
						true,
						false,
						alignReason,
					)
				}
				continue
			}
		}

		// Case 0b: Epoch-fence auto-heal. If the live primary's on-disk epoch lags
		// behind a standby replica's epoch (e.g. after a transient failover/restart),
		// bump the primary strictly above maxEpochByVol so sync writes are never fenced.
		if primAlive && mountedByNode[v.PrimaryNode][v.ID] &&
			epochByNode[v.PrimaryNode][v.ID] > 0 &&
			epochByNode[v.PrimaryNode][v.ID] < maxEpochByVol[v.ID] {
			d.refreshVolumeFromCRD(ctx, v.ID)
			_ = d.promoteVolumePrimary(
				ctx,
				v.ID,
				v.PrimaryNode,
				peersCopy,
				alive,
				maxEpochByVol[v.ID],
				len(deadReps) > 0,
				false,
				false,
				fmt.Sprintf("healed fenced primary %s epoch above standby max %d", v.PrimaryNode, maxEpochByVol[v.ID]),
			)
			continue
		}

		if !primAlive {
			d.mu.Lock()
			delete(d.peersSynced, v.ID)
			d.mu.Unlock()
		} else {
			// Ensure primary engine has current replica peer list persisted and
			// standby replicas have empty peer lists (no reverse ping-pong).
			peerAddrs := peerReplAddrs(peersCopy, v.Pool, v.ReplicaNodes)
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
						allReplicasCleared := true
						for _, rn := range v.ReplicaNodes {
							rp, ok := peersCopy[rn]
							if !ok || !alive[rn] {
								allReplicasCleared = false
								continue
							}
							rctx, rcancel := context.WithTimeout(ctx, 3*time.Second)
							if rerr := rp.PoolClient(v.Pool).SetPeers(rctx, v.ID, nil); rerr != nil {
								allReplicasCleared = false
							}
							rcancel()
						}
						if allReplicasCleared {
							d.mu.Lock()
							d.peersSynced[v.ID] = fp
							d.mu.Unlock()
						}
					}
				}
			}
		}

		// Case 0c: Standby replica logical-bytes drift auto-heal (both async and sync).
		// If a primary engine restarts rapidly and drops its in-memory async queue,
		// standby replicas can remain behind while both nodes stay healthy. Requiring
		// 2 consecutive witness ticks (60s) avoids false triggers during normal async
		// batching while healing genuine drift automatically without alerts.
		// If ResyncPeer fails with corrupt/bitrot on the primary, quarantine further
		// drift resyncs for (volID, primaryNode) and surface a loud Corrupt status +
		// metric rather than retry-storming every 10s.
		if primAlive && !v.Degraded {
			primLogical, primHas := logicalBytesByNode[v.PrimaryNode][v.ID]
			for _, rn := range healthyReps {
				dk := v.ID + "|" + rn
				repLogical, repHas := logicalBytesByNode[rn][v.ID]
				if primHas && repHas && primLogical != repLogical {
					d.mu.Lock()
					quarantined := d.corruptPrimary[v.ID] == v.PrimaryNode
					if quarantined {
						d.mu.Unlock()
						continue
					}
					d.driftStrikes[dk]++
					strikes := d.driftStrikes[dk]
					busy := d.resyncInFlight[dk]
					if strikes >= 2 && !busy {
						d.resyncInFlight[dk] = true
						delete(d.peersSynced, v.ID)
					}
					d.mu.Unlock()
					if strikes >= 2 && !busy {
						primPeer := peersCopy[v.PrimaryNode]
						repPeer := peersCopy[rn]
						h, pt := repPeer.PoolReplEndpoint(v.Pool)
						if h != "" && pt > 0 {
							addr := fmt.Sprintf("%s:%d", h, pt)
							pcli := primPeer.PoolClient(v.Pool)
							rcli := repPeer.PoolClient(v.Pool)
							volID := v.ID
							volCopy := *v
							primNode := v.PrimaryNode
							repNode := rn
							go func() {
								defer func() {
									d.mu.Lock()
									delete(d.resyncInFlight, dk)
									d.driftStrikes[dk] = 0
									d.mu.Unlock()
								}()
								rctx, rcancel := context.WithTimeout(ctx, 30*time.Minute)
								defer rcancel()
								res, rerr := pcli.ResyncPeer(rctx, volID, addr)
								if rerr != nil {
									if isCorruptEngineError(rerr) {
										repErrs := uint64(0)
										repChecked := false
										if rcli != nil {
											ictx, icancel := context.WithTimeout(ctx, 4*time.Second)
											if pinfo, ierr := rcli.PoolInfo(ictx); ierr == nil {
												repErrs = pinfo.ChecksumErrors
												repChecked = true
											}
											icancel()
										}
										d.mu.Lock()
										d.corruptPrimary[volID] = primNode
										if d.metrics != nil {
											d.metrics.SetCorruptPrimaries(len(d.corruptPrimary))
										}
										d.mu.Unlock()
										var msg string
										if repChecked && repErrs == 0 {
											msg = fmt.Sprintf("primary %s returned corrupt/bitrot during resync while standby %s pool has 0 checksum errors (drift resync quarantined, failover from %s recommended)", primNode, repNode, repNode)
										} else {
											msg = fmt.Sprintf("primary %s returned corrupt/bitrot during resync (drift resync quarantined): %v", primNode, rerr)
										}
										log.Printf("ichor-witness: REFUSING further drift auto-resync %s (%s -> %s): %s", volID, primNode, repNode, msg)
										_ = d.crds.UpsertVolume(ctx, volID, volCopy.toCRDSpec(), v1alpha1.IchorVolumeStatus{
											Phase:           "Corrupt",
											HealthyReplicas: []string{repNode},
											Degraded:        true,
											Message:         msg,
										})
										return
									}
									log.Printf("ichor-witness: drift auto-resync %s (%s -> %s) failed: %v", volID, primNode, repNode, rerr)
								} else {
									log.Printf("ichor-witness: drift auto-resync %s (%s -> %s) complete (extents=%d bytes=%d)",
										volID, primNode, repNode, res.ExtentsRebuilt, res.BytesSent)
								}
							}()
						} else {
							d.mu.Lock()
							delete(d.resyncInFlight, dk)
							d.mu.Unlock()
						}
					}
				} else {
					d.mu.Lock()
					delete(d.driftStrikes, dk)
					d.mu.Unlock()
				}
			}
		}

		if v.ReplMode != "sync" {
			continue
		}

		// Case 1: Primary confirmed down (>= 4 strikes / ~60s) while a replica is alive.
		// When multiple healthy standbys exist, prefer a replica whose pool has 0 checksum errors.
		if primConfirmedDown && len(healthyReps) > 0 && v.QuorumPolicy == "auto-failover" {
			d.refreshVolumeFromCRD(ctx, v.ID)
			promoTarget := healthyReps[0]
			if len(healthyReps) > 1 {
				for _, cand := range healthyReps {
					if cp, ok := peersCopy[cand]; ok && cp.Client != nil {
						ictx, icancel := context.WithTimeout(ctx, 3*time.Second)
						pinfo, ierr := cp.PoolClient(v.Pool).PoolInfo(ictx)
						icancel()
						if ierr == nil && pinfo.ChecksumErrors == 0 {
							promoTarget = cand
							break
						}
					}
				}
			}
			_ = d.promoteVolumePrimary(
				ctx,
				v.ID,
				promoTarget,
				peersCopy,
				alive,
				maxEpochByVol[v.ID],
				len(deadReps) > 0 || !primAlive,
				false,
				false,
				fmt.Sprintf("auto-failover promoted %s at epoch %d", promoTarget, v.Epoch+1),
			)
			continue
		}

		// Case 1b: Primary is alive, but standby replica(s) are unreachable below sync
		// quorum (e.g. planned node reboot on a 2-replica sync volume). Enable degraded
		// single-node writes on strike 1 (inside the 20s sync retry window) so ext4 stays
		// RW with zero -EIO, then Case 2 delta-resyncs when standby returns.
		if primAlive && !v.Degraded && len(deadReps) > 0 && v.QuorumPolicy == "auto-failover" {
			totalNodes := 1 + len(v.ReplicaNodes)
			quorumNeeded := (totalNodes / 2) + 1
			surviving := 1 + len(healthyReps)
			allDeadUnreachable := true
			for _, dn := range deadReps {
				if !standbyDown[dn] {
					allDeadUnreachable = false
					break
				}
			}
			if surviving < quorumNeeded && allDeadUnreachable {
				primPeer := peersCopy[v.PrimaryNode]
				dctx, dcancel := context.WithTimeout(ctx, 5*time.Second)
				err := primPeer.PoolClient(v.Pool).SetDegraded(dctx, v.ID, true)
				dcancel()
				if err == nil {
					d.mu.Lock()
					var recCopy volumeRecord
					if cur, ok := d.volumes[v.ID]; ok {
						cur.Degraded = true
						recCopy = *cur
					}
					d.mu.Unlock()
					healthy := append([]string{v.PrimaryNode}, healthyReps...)
					msg := fmt.Sprintf("standby replica(s) %s down, degraded writes enabled on %s", strings.Join(deadReps, ","), v.PrimaryNode)
					log.Printf("ichor-witness: %s for %s", msg, v.ID)
					_ = d.crds.UpsertVolume(ctx, v.ID, recCopy.toCRDSpec(), v1alpha1.IchorVolumeStatus{
						Phase:           "Degraded",
						HealthyReplicas: healthy,
						Degraded:        true,
						Message:         msg,
					})
				}
				continue
			}
		}

		// Case 2: Primary is alive, previously degraded, and all replicas are back online -> delta resync!
		if primAlive && v.Degraded && len(deadReps) == 0 {
			primPeer := peersCopy[v.PrimaryNode]
			pcli := primPeer.PoolClient(v.Pool)
			allOK := true
			for _, addr := range peerReplAddrs(peersCopy, v.Pool, v.ReplicaNodes) {
				rctx, rcancel := context.WithTimeout(ctx, 30*time.Minute)
				_, err := pcli.ResyncPeer(rctx, v.ID, addr)
				rcancel()
				if err != nil {
					allOK = false
				}
			}
			if allOK {
				_ = pcli.SetDegraded(ctx, v.ID, false)
				d.mu.Lock()
				if cur, ok := d.volumes[v.ID]; ok {
					cur.Degraded = false
				}
				d.mu.Unlock()
				log.Printf("ichor-witness: delta-rebuilt all replicas for %s, restored Ready state", v.ID)
				_ = d.crds.UpsertVolume(ctx, v.ID, v.toCRDSpec(), v1alpha1.IchorVolumeStatus{
					Phase:           "Ready",
					HealthyReplicas: v.allNodes(),
					Degraded:        false,
				})
			}
		}
	}

	d.reconcileAutoLocalize(
		ctx,
		volsCopy,
		peersCopy,
		alive,
		mountedByNode,
		remoteMountedByNode,
		logicalBytesByNode,
		physicalBytesByNode,
		maxEpochByVol,
	)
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
