package csi

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"log"
	"sort"
	"strconv"
	"strings"
	"time"

	csipb "github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/janpuc/ichor/pkg/api/v1alpha1"
	"github.com/janpuc/ichor/pkg/engineclient"
)

func deterministicID(prefix, name string) string {
	sum := sha256.Sum256([]byte(prefix + ":" + name))
	return fmt.Sprintf("%s-%s", prefix, hex.EncodeToString(sum[:8]))
}

func isRWXCaps(caps []*csipb.VolumeCapability) bool {
	for _, c := range caps {
		if c == nil || c.GetAccessMode() == nil {
			continue
		}
		switch c.GetAccessMode().GetMode() {
		case csipb.VolumeCapability_AccessMode_MULTI_NODE_MULTI_WRITER,
			csipb.VolumeCapability_AccessMode_MULTI_NODE_READER_ONLY,
			csipb.VolumeCapability_AccessMode_MULTI_NODE_SINGLE_WRITER:
			return true
		}
	}
	return false
}

func validateVolumeCaps(caps []*csipb.VolumeCapability) error {
	if len(caps) == 0 {
		return status.Error(codes.InvalidArgument, "volume capabilities missing")
	}
	for _, c := range caps {
		if c == nil || c.GetAccessMode() == nil {
			return status.Error(codes.InvalidArgument, "volume capability missing access mode")
		}
		mode := c.GetAccessMode().GetMode()
		switch mode {
		case csipb.VolumeCapability_AccessMode_SINGLE_NODE_WRITER,
			csipb.VolumeCapability_AccessMode_SINGLE_NODE_READER_ONLY,
			csipb.VolumeCapability_AccessMode_SINGLE_NODE_SINGLE_WRITER,
			csipb.VolumeCapability_AccessMode_SINGLE_NODE_MULTI_WRITER:
		case csipb.VolumeCapability_AccessMode_MULTI_NODE_MULTI_WRITER,
			csipb.VolumeCapability_AccessMode_MULTI_NODE_READER_ONLY,
			csipb.VolumeCapability_AccessMode_MULTI_NODE_SINGLE_WRITER:
			if c.GetBlock() != nil {
				return status.Error(codes.InvalidArgument, "multi-node RWX is only supported for Filesystem volumes")
			}
		default:
			return status.Errorf(codes.InvalidArgument, "unsupported access mode %v", mode)
		}
		if c.GetBlock() == nil && c.GetMount() == nil {
			return status.Error(codes.InvalidArgument, "capability must specify mount or block")
		}
	}
	return nil
}

func (d *Driver) pickCandidateNodesLocked(req *csipb.CreateVolumeRequest, pool string) ([]NodePeer, error) {
	if len(d.peers) == 0 {
		return nil, status.Error(codes.Unavailable, "no ichor storage nodes registered")
	}
	all := make([]NodePeer, 0, len(d.peers))
	for _, p := range d.peers {
		if p.HasPool(pool) {
			all = append(all, p)
		}
	}
	if len(all) == 0 {
		return nil, status.Errorf(codes.Unavailable, "no ichor storage nodes advertise pool %q", pool)
	}
	sort.Slice(all, func(i, j int) bool { return all[i].NodeName < all[j].NodeName })

	// Partition candidates into healthy (downStrikes == 0) and suspected-down
	// (downStrikes > 0) so offline nodes like a powered-off GPU worker never
	// get chosen ahead of healthy storage nodes, while preserving WaitForFirstConsumer
	// preferred/requisite topology order within each tier.
	var healthy, down []NodePeer
	seen := make(map[string]bool)
	addCandidate := func(p NodePeer) {
		if seen[p.NodeName] {
			return
		}
		seen[p.NodeName] = true
		if d.downStrikes[p.NodeName] > 0 {
			down = append(down, p)
		} else {
			healthy = append(healthy, p)
		}
	}
	if topo := req.GetAccessibilityRequirements(); topo != nil {
		for _, pref := range topo.GetPreferred() {
			if nodeName, ok := pref.GetSegments()[TopologyNodeKey]; ok {
				if p, exists := d.peers[nodeName]; exists && p.HasPool(pool) {
					addCandidate(p)
				}
			}
		}
		for _, reqSeg := range topo.GetRequisite() {
			if nodeName, ok := reqSeg.GetSegments()[TopologyNodeKey]; ok {
				if p, exists := d.peers[nodeName]; exists && p.HasPool(pool) {
					addCandidate(p)
				}
			}
		}
	}
	for _, p := range all {
		addCandidate(p)
	}
	return append(healthy, down...), nil
}

func (d *Driver) ControllerGetCapabilities(_ context.Context, _ *csipb.ControllerGetCapabilitiesRequest) (*csipb.ControllerGetCapabilitiesResponse, error) {
	capTypes := []csipb.ControllerServiceCapability_RPC_Type{
		csipb.ControllerServiceCapability_RPC_CREATE_DELETE_VOLUME,
		csipb.ControllerServiceCapability_RPC_PUBLISH_UNPUBLISH_VOLUME,
		csipb.ControllerServiceCapability_RPC_LIST_VOLUMES,
		csipb.ControllerServiceCapability_RPC_GET_CAPACITY,
		csipb.ControllerServiceCapability_RPC_CREATE_DELETE_SNAPSHOT,
		csipb.ControllerServiceCapability_RPC_LIST_SNAPSHOTS,
		csipb.ControllerServiceCapability_RPC_CLONE_VOLUME,
		csipb.ControllerServiceCapability_RPC_EXPAND_VOLUME,
		csipb.ControllerServiceCapability_RPC_SINGLE_NODE_MULTI_WRITER,
	}
	caps := make([]*csipb.ControllerServiceCapability, 0, len(capTypes))
	for _, t := range capTypes {
		caps = append(caps, &csipb.ControllerServiceCapability{
			Type: &csipb.ControllerServiceCapability_Rpc{
				Rpc: &csipb.ControllerServiceCapability_RPC{Type: t},
			},
		})
	}
	return &csipb.ControllerGetCapabilitiesResponse{Capabilities: caps}, nil
}

func (d *Driver) ensureVolumeHydrated(ctx context.Context, volID string) {
	d.mu.RLock()
	_, found := d.volumes[volID]
	d.mu.RUnlock()
	if !found {
		_ = d.RefreshPeersFromCRDs(ctx)
		_ = d.HydrateFromCRDs(ctx)
	}
}

func (d *Driver) CreateVolume(ctx context.Context, req *csipb.CreateVolumeRequest) (resp *csipb.CreateVolumeResponse, retErr error) {
	defer func() { d.metrics.Observe("CreateVolume", retErr) }()

	name := strings.TrimSpace(req.GetName())
	if name == "" {
		return nil, status.Error(codes.InvalidArgument, "volume name is required")
	}
	if err := validateVolumeCaps(req.GetVolumeCapabilities()); err != nil {
		return nil, err
	}

	_ = d.RefreshPeersFromCRDsIfStale(ctx, 30*time.Second)
	if req.GetVolumeContentSource() != nil {
		_ = d.HydrateFromCRDs(ctx)
	}

	sizeBytes := DefaultVolumeSize
	if cr := req.GetCapacityRange(); cr != nil {
		if cr.GetRequiredBytes() > 0 {
			sizeBytes = cr.GetRequiredBytes()
		}
		if cr.GetLimitBytes() > 0 && cr.GetRequiredBytes() > cr.GetLimitBytes() {
			return nil, status.Error(codes.InvalidArgument, "required bytes exceeds limit bytes")
		}
	}
	// Align size up to 64 KiB extent boundary
	const align = 65536
	if rem := sizeBytes % align; rem != 0 {
		sizeBytes += align - rem
	}

	params := req.GetParameters()
	poolName := strings.TrimSpace(params[ParamPool])
	if poolName == "" {
		poolName = DefaultPoolName
	}
	replMode := strings.ToLower(params[ParamReplMode])
	if replMode == "" {
		replMode = "local"
	}
	isRWX := isRWXCaps(req.GetVolumeCapabilities())
	if isRWX && replMode == "local" {
		// Default RWX volumes to async replication if storage class did not override
		replMode = "async"
	}
	replicas := 1
	if replMode == "async" || replMode == "sync" {
		replicas = 2
	}
	if rs := params[ParamReplicas]; rs != "" {
		if n, err := strconv.Atoi(rs); err == nil && n >= 1 {
			if n > 3 {
				n = 3
			}
			replicas = n
		}
	}
	compression := true
	if cs := strings.ToLower(params[ParamCompression]); cs == "false" || cs == "0" || cs == "off" {
		compression = false
	}
	encrypted := false
	if es := strings.ToLower(params[ParamEncrypted]); es == "true" || es == "1" || es == "on" {
		encrypted = true
	}
	quorumPolicy := strings.ToLower(params[ParamQuorumPolicy])
	if quorumPolicy == "" {
		if replMode == "sync" && replicas == 2 {
			quorumPolicy = "auto-failover"
		} else {
			quorumPolicy = "strict"
		}
	}
	topologyMode := strings.ToLower(strings.TrimSpace(params[ParamTopologyMode]))
	if topologyMode != "" && topologyMode != "any" && topologyMode != "strict" {
		return nil, status.Errorf(codes.InvalidArgument, "invalid %s %q (expected any or strict)", ParamTopologyMode, topologyMode)
	}
	if topologyMode == "" {
		if isRWX || replMode == "async" || replMode == "sync" {
			topologyMode = "any"
		} else {
			topologyMode = "strict"
		}
	}
	remoteAttachPolicy := strings.ToLower(strings.TrimSpace(params[ParamRemoteAttachPolicy]))
	if remoteAttachPolicy != "" && remoteAttachPolicy != "auto-localize" && remoteAttachPolicy != "fallback" && remoteAttachPolicy != "none" {
		return nil, status.Errorf(codes.InvalidArgument, "invalid %s %q (expected auto-localize, fallback, or none)", ParamRemoteAttachPolicy, remoteAttachPolicy)
	}
	if remoteAttachPolicy == "" {
		if !isRWX && (replMode == "async" || replMode == "sync") && topologyMode == "any" {
			remoteAttachPolicy = "auto-localize"
		} else {
			remoteAttachPolicy = "none"
		}
	}
	fsType := params["csi.storage.k8s.io/fstype"]
	if fsType == "" {
		fsType = "ext4"
	}

	d.mu.Lock()
	if existingID, ok := d.volByName[name]; ok {
		ev := d.volumes[existingID]
		d.mu.Unlock()
		if cr := req.GetCapacityRange(); cr != nil && cr.GetRequiredBytes() > ev.SizeBytes {
			return nil, status.Errorf(codes.AlreadyExists, "volume %q exists with smaller size %d < %d", name, ev.SizeBytes, cr.GetRequiredBytes())
		}
		return &csipb.CreateVolumeResponse{Volume: d.toCSIVolume(ev)}, nil
	}

	var srcSnap *snapshotRecord
	var srcVol *volumeRecord
	if cs := req.GetVolumeContentSource(); cs != nil {
		if sn := cs.GetSnapshot(); sn != nil {
			srec, ok := d.snapshots[sn.GetSnapshotId()]
			if !ok {
				d.mu.Unlock()
				return nil, status.Errorf(codes.NotFound, "source snapshot %q not found", sn.GetSnapshotId())
			}
			srcSnap = srec
			if sizeBytes < srec.SizeBytes {
				sizeBytes = srec.SizeBytes
			}
		} else if vl := cs.GetVolume(); vl != nil {
			vrec, ok := d.volumes[vl.GetVolumeId()]
			if !ok {
				d.mu.Unlock()
				return nil, status.Errorf(codes.NotFound, "source volume %q not found", vl.GetVolumeId())
			}
			srcVol = vrec
			if sizeBytes < vrec.SizeBytes {
				sizeBytes = vrec.SizeBytes
			}
		}
	}

	candidates, err := d.pickCandidateNodesLocked(req, poolName)
	if err != nil {
		d.mu.Unlock()
		return nil, err
	}
	if replicas < 1 {
		replicas = 1
	}
	if replicas > len(candidates) {
		replicas = len(candidates)
	}
	// If restoring from a snapshot or cloning a volume, place primary on the node holding the source
	if srcSnap != nil {
		if p, ok := d.peers[srcSnap.Node]; ok {
			candidates = prependNode(candidates, p, len(candidates))
		}
	} else if srcVol != nil {
		if p, ok := d.peers[srcVol.PrimaryNode]; ok {
			candidates = prependNode(candidates, p, len(candidates))
		}
	}
	d.mu.Unlock()

	volID := deterministicID("ichor", name)
	var primary NodePeer
	var primCli *engineclient.Client

	if srcSnap != nil {
		primary = candidates[0]
		primCli = primary.PoolClient(poolName)
		if err := primCli.CloneVolume(ctx, volID, srcSnap.ID, uint64(sizeBytes), replMode, compression); err != nil {
			return nil, status.Errorf(codes.Internal, "clone volume from snapshot: %v", err)
		}
	} else if srcVol != nil {
		primary = candidates[0]
		primCli = primary.PoolClient(poolName)
		tmpSnap := deterministicID("clonesnap", volID)
		if err := primCli.CreateSnapshot(ctx, tmpSnap, srcVol.ID); err != nil {
			return nil, status.Errorf(codes.Internal, "snapshot source volume for clone: %v", err)
		}
		if err := primCli.CloneVolume(ctx, volID, tmpSnap, uint64(sizeBytes), replMode, compression); err != nil {
			_ = primCli.DeleteSnapshot(ctx, tmpSnap)
			return nil, status.Errorf(codes.Internal, "clone volume: %v", err)
		}
		_ = primCli.DeleteSnapshot(ctx, tmpSnap)
	} else {
		var lastPrimErr error
		pickedPrimary := false
		for _, cand := range candidates {
			cli := cand.PoolClient(poolName)
			pctx, pcancel := context.WithTimeout(ctx, 5*time.Second)
			cerr := cli.CreateVolumeExt(pctx, volID, uint64(sizeBytes), replMode, compression, encrypted)
			pcancel()
			if cerr == nil || engineclient.IsCode(cerr, "exists") {
				primary = cand
				primCli = cli
				pickedPrimary = true
				break
			}
			lastPrimErr = cerr
			d.mu.Lock()
			d.downStrikes[cand.NodeName]++
			d.mu.Unlock()
			log.Printf("ichor-csi: skipping unreachable primary candidate %s for %s: %v", cand.NodeName, volID, cerr)
		}
		if !pickedPrimary {
			return nil, status.Errorf(codes.Internal, "create volume on primary: %v", lastPrimErr)
		}
	}

	wantReplicas := replicas - 1
	var replicaNames []string
	var peerAddrs []string
	var lastRepErr error
	for _, rep := range candidates {
		if len(replicaNames) >= wantReplicas {
			break
		}
		if rep.NodeName == primary.NodeName {
			continue
		}
		repCli := rep.PoolClient(poolName)
		rctx, rcancel := context.WithTimeout(ctx, 5*time.Second)
		rerr := repCli.CreateVolumeExt(rctx, volID, uint64(sizeBytes), replMode, compression, encrypted)
		rcancel()
		if rerr != nil && !engineclient.IsCode(rerr, "exists") {
			lastRepErr = rerr
			d.mu.Lock()
			d.downStrikes[rep.NodeName]++
			d.mu.Unlock()
			log.Printf("ichor-csi: skipping unreachable replica candidate %s for %s: %v", rep.NodeName, volID, rerr)
			continue
		}
		replicaNames = append(replicaNames, rep.NodeName)
		rh, rp := rep.PoolReplEndpoint(poolName)
		peerAddrs = append(peerAddrs, fmt.Sprintf("%s:%d", rh, rp))
	}
	if len(replicaNames) < wantReplicas {
		return nil, status.Errorf(codes.Internal, "create %d replica(s) for %s (placed %d): %v", wantReplicas, volID, len(replicaNames), lastRepErr)
	}
	if len(peerAddrs) > 0 {
		sctx, scancel := context.WithTimeout(ctx, 5*time.Second)
		serr := primCli.SetPeers(sctx, volID, peerAddrs)
		scancel()
		if serr != nil {
			return nil, status.Errorf(codes.Internal, "configure replication peers: %v", serr)
		}
	}

	accessMode := "RWO"
	shareService := ""
	if isRWX {
		accessMode = "RWX"
		if d.shareManager != nil {
			prefNodes := append([]string{primary.NodeName}, replicaNames...)
			ph, pp := primary.PoolReplEndpoint(poolName)
			svcIP, err := d.shareManager.EnsureShare(ctx, volID, poolName, sizeBytes, fsType, prefNodes, ph, pp)
			if err != nil {
				return nil, status.Errorf(codes.Internal, "create RWX share manager for %s: %v", volID, err)
			}
			shareService = svcIP
		}
	}

	rec := &volumeRecord{
		ID:                 volID,
		Name:               name,
		Pool:               poolName,
		SizeBytes:          sizeBytes,
		ReplMode:           replMode,
		Replicas:           1 + len(replicaNames),
		DesiredReplicas:    replicas,
		Compression:        compression,
		Encrypted:          encrypted,
		AccessMode:         accessMode,
		QuorumPolicy:       quorumPolicy,
		TopologyMode:       topologyMode,
		RemoteAttachPolicy: remoteAttachPolicy,
		ShareService:       shareService,
		PrimaryNode:  primary.NodeName,
		ReplicaNodes: replicaNames,
		Epoch:        1,
		PublishedTo:  make(map[string]bool),
	}
	if srcSnap != nil {
		rec.SourceSnapID = srcSnap.ID
	}

	d.mu.Lock()
	d.volumes[volID] = rec
	d.volByName[name] = volID
	d.metrics.SetCounts(len(d.volumes), len(d.snapshots))
	d.mu.Unlock()

	_ = d.crds.UpsertVolume(ctx, volID, rec.toCRDSpec(), v1alpha1.IchorVolumeStatus{
		Phase:           "Ready",
		HealthyReplicas: rec.allNodes(),
	})

	return &csipb.CreateVolumeResponse{Volume: d.toCSIVolume(rec)}, nil
}

func prependNode(nodes []NodePeer, first NodePeer, limit int) []NodePeer {
	out := []NodePeer{first}
	for _, n := range nodes {
		if n.NodeName != first.NodeName {
			out = append(out, n)
		}
	}
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	return out
}

func (d *Driver) toCSIVolume(rec *volumeRecord) *csipb.Volume {
	var topo []*csipb.Topology
	topoMode := rec.effectiveTopologyMode()
	if topoMode == "strict" {
		// Pin PV spec.nodeAffinity strictly to the volume's replica nodes
		// (default for single-replica local volumes or explicit topologyMode=strict).
		for _, nodeName := range rec.allNodes() {
			if nodeName != "" {
				topo = append(topo, &csipb.Topology{
					Segments: map[string]string{TopologyNodeKey: nodeName},
				})
			}
		}
	}
	vol := &csipb.Volume{
		VolumeId:           rec.ID,
		CapacityBytes:      rec.SizeBytes,
		AccessibleTopology: topo,
		VolumeContext: map[string]string{
			ParamPool:         rec.Pool,
			ParamReplMode:     rec.ReplMode,
			ParamCompression:  strconv.FormatBool(rec.Compression),
			ParamEncrypted:    strconv.FormatBool(rec.Encrypted),
			ParamTopologyMode:       topoMode,
			ParamRemoteAttachPolicy: rec.effectiveRemoteAttachPolicy(),
			"primaryNode":           rec.PrimaryNode,
			"accessMode":      rec.AccessMode,
		},
	}
	if rec.SourceSnapID != "" {
		vol.ContentSource = &csipb.VolumeContentSource{
			Type: &csipb.VolumeContentSource_Snapshot{
				Snapshot: &csipb.VolumeContentSource_SnapshotSource{
					SnapshotId: rec.SourceSnapID,
				},
			},
		}
	}
	return vol
}

func (d *Driver) DeleteVolume(ctx context.Context, req *csipb.DeleteVolumeRequest) (resp *csipb.DeleteVolumeResponse, retErr error) {
	defer func() { d.metrics.Observe("DeleteVolume", retErr) }()

	volID := strings.TrimSpace(req.GetVolumeId())
	if volID == "" {
		return nil, status.Error(codes.InvalidArgument, "volume_id is required")
	}

	// Ensure HA standby/restarted controllers hydrate the volume's pool and replica
	// nodes from CRDs before deleting so multi-pool volumes (for example "fast" vs
	// "slow") never fall back to the wrong pool and leak extents on disk.
	d.ensureVolumeHydrated(ctx, volID)
	d.refreshVolumeFromCRD(ctx, volID)

	d.mu.Lock()
	rec, ok := d.volumes[volID]
	var targets []NodePeer
	if ok {
		if p, exists := d.peers[rec.PrimaryNode]; exists {
			targets = append(targets, p)
		}
		for _, rn := range rec.ReplicaNodes {
			if p, exists := d.peers[rn]; exists {
				targets = append(targets, p)
			}
		}
	} else {
		for _, p := range d.peers {
			targets = append(targets, p)
		}
	}
	poolName := ""
	isRWX := false
	if rec != nil {
		poolName = rec.Pool
		isRWX = rec.AccessMode == "RWX"
	}
	d.mu.Unlock()

	if isRWX && d.shareManager != nil {
		_ = d.shareManager.DeleteShare(ctx, volID)
	}

	for _, p := range targets {
		if poolName != "" {
			_ = p.PoolClient(poolName).DeleteVolume(ctx, volID)
			continue
		}
		// Unknown volume record: sweep every named pool advertised by this peer
		// so unhydrated deletions can never orphan volumes on non-default pools.
		if len(p.Pools) > 0 {
			for pn := range p.Pools {
				_ = p.PoolClient(pn).DeleteVolume(ctx, volID)
			}
		} else {
			_ = p.PoolClient(DefaultPoolName).DeleteVolume(ctx, volID)
		}
	}

	d.mu.Lock()
	if rec != nil {
		delete(d.volByName, rec.Name)
		delete(d.volumes, volID)
		for pn := range rec.PublishedTo {
			delete(d.publishedAt, volID+"|"+pn)
		}
	}
	d.metrics.SetCounts(len(d.volumes), len(d.snapshots))
	d.mu.Unlock()

	_ = d.crds.DeleteVolume(ctx, volID)
	return &csipb.DeleteVolumeResponse{}, nil
}

func (d *Driver) ControllerPublishVolume(ctx context.Context, req *csipb.ControllerPublishVolumeRequest) (resp *csipb.ControllerPublishVolumeResponse, retErr error) {
	defer func() { d.metrics.Observe("ControllerPublishVolume", retErr) }()

	volID := strings.TrimSpace(req.GetVolumeId())
	nodeID := strings.TrimSpace(req.GetNodeId())
	if volID == "" || nodeID == "" {
		return nil, status.Error(codes.InvalidArgument, "volume_id and node_id are required")
	}
	if req.GetVolumeCapability() == nil {
		return nil, status.Error(codes.InvalidArgument, "volume_capability is required")
	}
	if err := validateVolumeCaps([]*csipb.VolumeCapability{req.GetVolumeCapability()}); err != nil {
		return nil, err
	}

	_ = d.RefreshPeersFromCRDsIfStale(ctx, 30*time.Second)
	d.ensureVolumeHydrated(ctx, volID)
	d.refreshVolumeFromCRD(ctx, volID)

	d.mu.Lock()
	rec, ok := d.volumes[volID]
	if !ok {
		d.mu.Unlock()
		return nil, status.Errorf(codes.NotFound, "volume %q not found", volID)
	}
	if _, ok := d.peers[nodeID]; !ok {
		d.mu.Unlock()
		return nil, status.Errorf(codes.NotFound, "node %q not found", nodeID)
	}
	peersCopy := make(map[string]NodePeer, len(d.peers))
	for k, p := range d.peers {
		peersCopy[k] = p
	}
	primaryPeer := d.peers[rec.PrimaryNode]
	hasLocal := rec.PrimaryNode == nodeID
	for _, rn := range rec.ReplicaNodes {
		if rn == nodeID {
			hasLocal = true
		}
	}
	// Enforce single-node attach exclusivity for RWO volumes (RWX permits multi-node attach)
	isRWX := rec.AccessMode == "RWX" || isRWXCaps([]*csipb.VolumeCapability{req.GetVolumeCapability()})
	if isRWX {
		rec.AccessMode = "RWX"
	}
	if !isRWX {
		publishedOther := make(map[string]bool)
		otherSet := make(map[string]bool)
		for on := range rec.PublishedTo {
			if on != nodeID {
				publishedOther[on] = true
				otherSet[on] = true
			}
		}
		for _, rn := range rec.allNodes() {
			if rn != "" && rn != nodeID {
				otherSet[rn] = true
			}
		}
		if len(otherSet) > 0 {
			poolForCheck := rec.Pool
			primSnap := rec.PrimaryNode
			d.mu.Unlock()

			// Check both previously published nodes and all other replica nodes for an
			// active ublk mount. For nodes in PublishedTo, any probe error triggers a
			// single immediate IchorNode peer refresh (to recover stale post-reboot pod
			// IPs without waiting 30s+ for cache expiry), retries once, and fails closed
			// unless the witness has already confirmed the non-primary peer dead (>=4
			// strikes). A confirmed unmount auto-clears stale PublishedTo immediately.
			// For non-PublishedTo replicas, a positively confirmed live mount also blocks
			// publishing so ControllerPublishVolume never promotes a new primary while
			// the old node is still actively mounted (preventing witness ping-pong).
			staleNodes := make([]string, 0, len(publishedOther))
			stillActive := make([]string, 0, len(otherSet))
			refreshedPeers := false
			for on := range otherSet {
				op, hasPeer := peersCopy[on]
				if (!hasPeer || op.Client == nil) && publishedOther[on] && !refreshedPeers {
					refreshedPeers = true
					if d.RefreshPeersFromCRDs(ctx) == nil {
						d.mu.RLock()
						peersCopy = make(map[string]NodePeer, len(d.peers))
						for k, p := range d.peers {
							peersCopy[k] = p
						}
						d.mu.RUnlock()
						op, hasPeer = peersCopy[on]
					}
				}
				if !hasPeer || op.Client == nil {
					if publishedOther[on] {
						stillActive = append(stillActive, on)
					}
					continue
				}
				timeout := 2 * time.Second
				if publishedOther[on] {
					timeout = 3 * time.Second
				}
				checkCtx, checkCancel := context.WithTimeout(ctx, timeout)
				vols, lerr := op.PoolClient(poolForCheck).ListVolumes(checkCtx)
				checkCancel()
				if lerr != nil && publishedOther[on] && !refreshedPeers {
					refreshedPeers = true
					if d.RefreshPeersFromCRDs(ctx) == nil {
						d.mu.RLock()
						peersCopy = make(map[string]NodePeer, len(d.peers))
						for k, p := range d.peers {
							peersCopy[k] = p
						}
						d.mu.RUnlock()
						if op2, ok2 := peersCopy[on]; ok2 && op2.Client != nil {
							retryCtx, retryCancel := context.WithTimeout(ctx, 3*time.Second)
							vols, lerr = op2.PoolClient(poolForCheck).ListVolumes(retryCtx)
							retryCancel()
						}
					}
				}
				if lerr != nil {
					if publishedOther[on] {
						d.mu.RLock()
						strikes := d.downStrikes[on]
						d.mu.RUnlock()
						if strikes >= 4 && on != primSnap {
							staleNodes = append(staleNodes, on)
						} else {
							stillActive = append(stillActive, on)
						}
					}
					continue
				}
				mounted := false
				for _, lv := range vols {
					if lv.ID == volID && lv.DevicePath != "" {
						mounted = true
						break
					}
				}
				if mounted {
					stillActive = append(stillActive, on)
				} else if publishedOther[on] {
					staleNodes = append(staleNodes, on)
				}
			}

			d.mu.Lock()
			rec, ok = d.volumes[volID]
			if !ok {
				d.mu.Unlock()
				return nil, status.Errorf(codes.NotFound, "volume %q not found", volID)
			}
			primaryPeer = d.peers[rec.PrimaryNode]
			for _, sn := range staleNodes {
				delete(rec.PublishedTo, sn)
				delete(d.publishedAt, volID+"|"+sn)
			}
			if len(staleNodes) > 0 {
				log.Printf("ichor-csi: cleared stale PublishedTo %v for %s before publishing to %s", staleNodes, volID, nodeID)
			}
			if len(stillActive) > 0 || (len(rec.PublishedTo) > 0 && !rec.PublishedTo[nodeID]) {
				d.mu.Unlock()
				return nil, status.Errorf(codes.FailedPrecondition, "volume %q still active on another node %v", volID, stillActive)
			}
		}
	}
	rec.PublishedTo[nodeID] = true
	d.publishedAt[volID+"|"+nodeID] = d.now()
	shareSvc := rec.ShareService
	poolName := rec.Pool
	sizeBytes := rec.SizeBytes
	primNode := rec.PrimaryNode
	repNodes := append([]string(nil), rec.ReplicaNodes...)
	allNodes := rec.allNodes()
	d.mu.Unlock()

	// For replicated RWO volumes attaching locally:
	// 1. Query live engine epochs across all replica nodes so we never mount at a
	//    stale epoch that a standby replica would fence.
	// 2. If attaching on a secondary replica, drain + delta-resync oldPrimary -> nodeID
	//    BEFORE promoting nodeID (and fail with Unavailable if the alive oldPrimary
	//    cannot finish syncing, so kubelet retries instead of mounting stale data).
	if !isRWX && hasLocal && len(repNodes) > 0 {
		epochs, maxEngineEpoch := d.queryVolumeEpochs(ctx, volID, poolName, allNodes, peersCopy)
		if primNode != nodeID {
			if err := d.promoteVolumePrimary(
				ctx,
				volID,
				nodeID,
				peersCopy,
				nil,
				maxEngineEpoch,
				false,
				false,
				true,
				fmt.Sprintf("attached on replica %s", nodeID),
			); err != nil {
				d.mu.Lock()
				if cur, ok := d.volumes[volID]; ok {
					delete(cur.PublishedTo, nodeID)
					delete(d.publishedAt, volID+"|"+nodeID)
				}
				d.mu.Unlock()
				return nil, status.Errorf(codes.Unavailable, "promote replica %s for %s: %v", nodeID, volID, err)
			}
		} else if epochs[nodeID] > 0 && epochs[nodeID] < maxEngineEpoch {
			_ = d.promoteVolumePrimary(
				ctx,
				volID,
				nodeID,
				peersCopy,
				nil,
				maxEngineEpoch,
				false,
				false,
				false,
				fmt.Sprintf("healed primary %s epoch above standby max %d on attach", nodeID, maxEngineEpoch),
			)
		}
	}

	if isRWX && shareSvc == "" && d.shareManager != nil {
		prefNodes := append([]string{primNode}, repNodes...)
		ph, pp := primaryPeer.PoolReplEndpoint(poolName)
		if svcIP, err := d.shareManager.EnsureShare(ctx, volID, poolName, sizeBytes, "ext4", prefNodes, ph, pp); err == nil {
			shareSvc = svcIP
			d.mu.Lock()
			rec.ShareService = svcIP
			d.mu.Unlock()
		}
	}

	d.mu.Lock()
	pubCtx := map[string]string{
		"pool":        rec.Pool,
		"sizeBytes":   strconv.FormatInt(rec.SizeBytes, 10),
		"primaryNode": rec.PrimaryNode,
		"replMode":    rec.ReplMode,
		"epoch":       strconv.FormatUint(rec.Epoch, 10),
	}
	if isRWX {
		pubCtx["rwx"] = "true"
		pubCtx["nfsServer"] = shareSvc
		pubCtx["nfsPort"] = "2049"
	} else if !hasLocal {
		ph, pp := primaryPeer.PoolReplEndpoint(rec.Pool)
		if ph != "" {
			// Remote attach fallback: instruct target node to forward I/O to primary
			pubCtx["remoteHost"] = ph
			pubCtx["remotePort"] = strconv.Itoa(int(pp))
		}
	}
	spec := rec.toCRDSpec()
	spec.ShareService = shareSvc
	healthy := rec.allNodes()
	d.mu.Unlock()

	_ = d.crds.UpsertVolume(ctx, volID, spec, v1alpha1.IchorVolumeStatus{
		Phase:           "Attached",
		AttachedNode:    nodeID,
		HealthyReplicas: healthy,
	})

	return &csipb.ControllerPublishVolumeResponse{PublishContext: pubCtx}, nil
}

func (d *Driver) ControllerUnpublishVolume(ctx context.Context, req *csipb.ControllerUnpublishVolumeRequest) (resp *csipb.ControllerUnpublishVolumeResponse, retErr error) {
	defer func() { d.metrics.Observe("ControllerUnpublishVolume", retErr) }()

	volID := strings.TrimSpace(req.GetVolumeId())
	nodeID := strings.TrimSpace(req.GetNodeId())
	if volID == "" {
		return nil, status.Error(codes.InvalidArgument, "volume_id is required")
	}

	d.mu.Lock()
	rec, ok := d.volumes[volID]
	var peer NodePeer
	var hasPeer bool
	if ok {
		if nodeID != "" {
			delete(rec.PublishedTo, nodeID)
			delete(d.publishedAt, volID+"|"+nodeID)
			peer, hasPeer = d.peers[nodeID]
		} else {
			for pn := range rec.PublishedTo {
				delete(d.publishedAt, volID+"|"+pn)
			}
			rec.PublishedTo = make(map[string]bool)
		}
	}
	d.mu.Unlock()

	// Graceful drain of async replication queue before detaching volume
	if hasPeer && peer.Client != nil && rec != nil && rec.AccessMode != "RWX" {
		_, _ = peer.PoolClient(rec.Pool).DrainVolume(ctx, volID)
	}

	if rec != nil {
		_ = d.crds.UpsertVolume(ctx, volID, rec.toCRDSpec(), v1alpha1.IchorVolumeStatus{
			Phase:           "Ready",
			HealthyReplicas: rec.allNodes(),
		})
	}
	return &csipb.ControllerUnpublishVolumeResponse{}, nil
}

func (d *Driver) ValidateVolumeCapabilities(_ context.Context, req *csipb.ValidateVolumeCapabilitiesRequest) (*csipb.ValidateVolumeCapabilitiesResponse, error) {
	if strings.TrimSpace(req.GetVolumeId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "volume_id is required")
	}
	if err := validateVolumeCaps(req.GetVolumeCapabilities()); err != nil {
		return nil, err
	}
	d.mu.RLock()
	_, ok := d.volumes[req.GetVolumeId()]
	d.mu.RUnlock()
	if !ok {
		return nil, status.Errorf(codes.NotFound, "volume %q not found", req.GetVolumeId())
	}
	return &csipb.ValidateVolumeCapabilitiesResponse{
		Confirmed: &csipb.ValidateVolumeCapabilitiesResponse_Confirmed{
			VolumeCapabilities: req.GetVolumeCapabilities(),
		},
	}, nil
}

func (d *Driver) ListVolumes(_ context.Context, req *csipb.ListVolumesRequest) (*csipb.ListVolumesResponse, error) {
	d.mu.RLock()
	ids := make([]string, 0, len(d.volumes))
	for id := range d.volumes {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	d.mu.RUnlock()

	start := 0
	if tok := req.GetStartingToken(); tok != "" {
		n, err := strconv.Atoi(tok)
		if err != nil || n < 0 || n > len(ids) {
			return nil, status.Errorf(codes.Aborted, "invalid starting_token %q", tok)
		}
		start = n
	}
	maxEntries := int(req.GetMaxEntries())
	end := len(ids)
	if maxEntries > 0 && start+maxEntries < end {
		end = start + maxEntries
	}

	d.mu.RLock()
	entries := make([]*csipb.ListVolumesResponse_Entry, 0, end-start)
	for _, id := range ids[start:end] {
		if rec, ok := d.volumes[id]; ok {
			var nodes []string
			for nid := range rec.PublishedTo {
				nodes = append(nodes, nid)
			}
			entries = append(entries, &csipb.ListVolumesResponse_Entry{
				Volume: d.toCSIVolume(rec),
				Status: &csipb.ListVolumesResponse_VolumeStatus{
					PublishedNodeIds: nodes,
				},
			})
		}
	}
	d.mu.RUnlock()

	nextTok := ""
	if end < len(ids) {
		nextTok = strconv.Itoa(end)
	}
	return &csipb.ListVolumesResponse{
		Entries:   entries,
		NextToken: nextTok,
	}, nil
}

func (d *Driver) GetCapacity(ctx context.Context, req *csipb.GetCapacityRequest) (*csipb.GetCapacityResponse, error) {
	_ = d.RefreshPeersFromCRDsIfStale(ctx, 60*time.Second)
	d.mu.RLock()
	var targets []NodePeer
	if topo := req.GetAccessibleTopology(); topo != nil {
		if nodeName, ok := topo.GetSegments()[TopologyNodeKey]; ok {
			if p, exists := d.peers[nodeName]; exists {
				targets = append(targets, p)
			}
		}
	} else {
		for _, p := range d.peers {
			targets = append(targets, p)
		}
	}
	d.mu.RUnlock()

	poolName := DefaultPoolName
	if params := req.GetParameters(); params != nil && params[ParamPool] != "" {
		poolName = params[ParamPool]
	}
	var totalAvail int64
	for _, p := range targets {
		if !p.HasPool(poolName) {
			continue
		}
		if info, err := p.PoolClient(poolName).PoolInfo(ctx); err == nil {
			totalAvail += int64(info.AvailableBytes)
		}
	}
	return &csipb.GetCapacityResponse{AvailableCapacity: totalAvail}, nil
}

func (d *Driver) CreateSnapshot(ctx context.Context, req *csipb.CreateSnapshotRequest) (resp *csipb.CreateSnapshotResponse, retErr error) {
	defer func() { d.metrics.Observe("CreateSnapshot", retErr) }()

	name := strings.TrimSpace(req.GetName())
	srcVolID := strings.TrimSpace(req.GetSourceVolumeId())
	if name == "" || srcVolID == "" {
		return nil, status.Error(codes.InvalidArgument, "snapshot name and source_volume_id are required")
	}

	d.ensureVolumeHydrated(ctx, srcVolID)

	d.mu.Lock()
	if existingID, ok := d.snapByName[name]; ok {
		es := d.snapshots[existingID]
		d.mu.Unlock()
		if es.SourceVolID != srcVolID {
			return nil, status.Errorf(codes.AlreadyExists, "snapshot %q already exists for different volume %q", name, es.SourceVolID)
		}
		return &csipb.CreateSnapshotResponse{Snapshot: toCSISnapshot(es)}, nil
	}
	vrec, ok := d.volumes[srcVolID]
	if !ok {
		d.mu.Unlock()
		return nil, status.Errorf(codes.NotFound, "source volume %q not found", srcVolID)
	}
	peer := d.peers[vrec.PrimaryNode]
	sizeBytes := vrec.SizeBytes
	poolName := vrec.Pool
	d.mu.Unlock()

	snapID := deterministicID("snap", name)
	if err := peer.PoolClient(poolName).CreateSnapshot(ctx, snapID, srcVolID); err != nil && !engineclient.IsCode(err, "exists") {
		return nil, status.Errorf(codes.Internal, "create snapshot on %s: %v", peer.NodeName, err)
	}

	now := time.Now().Unix()
	srec := &snapshotRecord{
		ID:           snapID,
		Name:         name,
		Pool:         poolName,
		SourceVolID:  srcVolID,
		Node:         peer.NodeName,
		SizeBytes:    sizeBytes,
		CreationUnix: now,
	}

	d.mu.Lock()
	d.snapshots[snapID] = srec
	d.snapByName[name] = snapID
	d.metrics.SetCounts(len(d.volumes), len(d.snapshots))
	d.mu.Unlock()

	_ = d.crds.UpsertSnapshot(ctx, snapID, v1alpha1.IchorSnapshotSpec{
		SnapshotID:     snapID,
		SourceVolumeID: srcVolID,
		Node:           peer.NodeName,
		SizeBytes:      uint64(sizeBytes),
	}, v1alpha1.IchorSnapshotStatus{
		Ready:        true,
		CreationTime: now,
	})

	return &csipb.CreateSnapshotResponse{Snapshot: toCSISnapshot(srec)}, nil
}

func toCSISnapshot(s *snapshotRecord) *csipb.Snapshot {
	return &csipb.Snapshot{
		SnapshotId:     s.ID,
		SourceVolumeId: s.SourceVolID,
		SizeBytes:      s.SizeBytes,
		CreationTime:   timestamppb.New(time.Unix(s.CreationUnix, 0)),
		ReadyToUse:     true,
	}
}

func (d *Driver) DeleteSnapshot(ctx context.Context, req *csipb.DeleteSnapshotRequest) (resp *csipb.DeleteSnapshotResponse, retErr error) {
	defer func() { d.metrics.Observe("DeleteSnapshot", retErr) }()

	snapID := strings.TrimSpace(req.GetSnapshotId())
	if snapID == "" {
		return nil, status.Error(codes.InvalidArgument, "snapshot_id is required")
	}

	d.mu.Lock()
	srec, ok := d.snapshots[snapID]
	var peer NodePeer
	var hasPeer bool
	if ok {
		peer, hasPeer = d.peers[srec.Node]
		delete(d.snapByName, srec.Name)
		delete(d.snapshots, snapID)
	}
	d.metrics.SetCounts(len(d.volumes), len(d.snapshots))
	d.mu.Unlock()

	if hasPeer {
		_ = peer.PoolClient(srec.Pool).DeleteSnapshot(ctx, snapID)
	}
	_ = d.crds.DeleteSnapshot(ctx, snapID)
	return &csipb.DeleteSnapshotResponse{}, nil
}

func (d *Driver) ListSnapshots(_ context.Context, req *csipb.ListSnapshotsRequest) (*csipb.ListSnapshotsResponse, error) {
	d.mu.RLock()
	defer d.mu.RUnlock()

	var matched []*snapshotRecord
	if sid := req.GetSnapshotId(); sid != "" {
		if s, ok := d.snapshots[sid]; ok {
			matched = append(matched, s)
		}
	} else {
		ids := make([]string, 0, len(d.snapshots))
		for id := range d.snapshots {
			ids = append(ids, id)
		}
		sort.Strings(ids)
		for _, id := range ids {
			s := d.snapshots[id]
			if req.GetSourceVolumeId() != "" && s.SourceVolID != req.GetSourceVolumeId() {
				continue
			}
			matched = append(matched, s)
		}
	}

	start := 0
	if tok := req.GetStartingToken(); tok != "" {
		n, err := strconv.Atoi(tok)
		if err != nil || n < 0 || n > len(matched) {
			return nil, status.Errorf(codes.Aborted, "invalid starting_token %q", tok)
		}
		start = n
	}
	end := len(matched)
	if max := int(req.GetMaxEntries()); max > 0 && start+max < end {
		end = start + max
	}

	entries := make([]*csipb.ListSnapshotsResponse_Entry, 0, end-start)
	for _, s := range matched[start:end] {
		entries = append(entries, &csipb.ListSnapshotsResponse_Entry{
			Snapshot: toCSISnapshot(s),
		})
	}
	nextTok := ""
	if end < len(matched) {
		nextTok = strconv.Itoa(end)
	}
	return &csipb.ListSnapshotsResponse{
		Entries:   entries,
		NextToken: nextTok,
	}, nil
}

func (d *Driver) ControllerExpandVolume(ctx context.Context, req *csipb.ControllerExpandVolumeRequest) (resp *csipb.ControllerExpandVolumeResponse, retErr error) {
	defer func() { d.metrics.Observe("ControllerExpandVolume", retErr) }()

	volID := strings.TrimSpace(req.GetVolumeId())
	if volID == "" {
		return nil, status.Error(codes.InvalidArgument, "volume_id is required")
	}
	if req.GetCapacityRange() == nil {
		return nil, status.Error(codes.InvalidArgument, "capacity_range is required")
	}
	reqBytes := req.GetCapacityRange().GetRequiredBytes()
	if reqBytes <= 0 {
		return nil, status.Error(codes.InvalidArgument, "required_bytes must be positive")
	}
	const align = 65536
	if rem := reqBytes % align; rem != 0 {
		reqBytes += align - rem
	}

	d.ensureVolumeHydrated(ctx, volID)

	d.mu.Lock()
	rec, ok := d.volumes[volID]
	if !ok {
		d.mu.Unlock()
		return nil, status.Errorf(codes.NotFound, "volume %q not found", volID)
	}
	if reqBytes <= rec.SizeBytes {
		cur := rec.SizeBytes
		d.mu.Unlock()
		return &csipb.ControllerExpandVolumeResponse{
			CapacityBytes:         cur,
			NodeExpansionRequired: false,
		}, nil
	}
	poolName := rec.Pool
	targets := []NodePeer{d.peers[rec.PrimaryNode]}
	for _, rn := range rec.ReplicaNodes {
		if p, exists := d.peers[rn]; exists {
			targets = append(targets, p)
		}
	}
	d.mu.Unlock()

	for _, p := range targets {
		if err := p.PoolClient(poolName).ResizeVolume(ctx, volID, uint64(reqBytes)); err != nil {
			return nil, status.Errorf(codes.Internal, "resize volume on %s: %v", p.NodeName, err)
		}
	}

	d.mu.Lock()
	rec.SizeBytes = reqBytes
	recCopy := *rec
	d.mu.Unlock()

	if d.crds != nil {
		phase := "Ready"
		if recCopy.Degraded {
			phase = "Degraded"
		}
		_ = d.crds.UpsertVolume(ctx, volID, recCopy.toCRDSpec(), v1alpha1.IchorVolumeStatus{
			Phase:           phase,
			HealthyReplicas: recCopy.allNodes(),
			Degraded:        recCopy.Degraded,
		})
	}

	isBlock := req.GetVolumeCapability() != nil && req.GetVolumeCapability().GetBlock() != nil
	return &csipb.ControllerExpandVolumeResponse{
		CapacityBytes:         reqBytes,
		NodeExpansionRequired: !isBlock,
	}, nil
}
