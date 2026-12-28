package csi

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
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

func (d *Driver) pickNodesLocked(req *csipb.CreateVolumeRequest, pool string, replicas int) ([]NodePeer, error) {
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

	// Honour preferred topology from WaitForFirstConsumer scheduling
	var ordered []NodePeer
	seen := make(map[string]bool)
	if topo := req.GetAccessibilityRequirements(); topo != nil {
		for _, pref := range topo.GetPreferred() {
			if nodeName, ok := pref.GetSegments()[TopologyNodeKey]; ok {
				if p, exists := d.peers[nodeName]; exists && p.HasPool(pool) && !seen[nodeName] {
					ordered = append(ordered, p)
					seen[nodeName] = true
				}
			}
		}
		for _, reqSeg := range topo.GetRequisite() {
			if nodeName, ok := reqSeg.GetSegments()[TopologyNodeKey]; ok {
				if p, exists := d.peers[nodeName]; exists && p.HasPool(pool) && !seen[nodeName] {
					ordered = append(ordered, p)
					seen[nodeName] = true
				}
			}
		}
	}
	for _, p := range all {
		if !seen[p.NodeName] {
			ordered = append(ordered, p)
			seen[p.NodeName] = true
		}
	}
	if replicas < 1 {
		replicas = 1
	}
	if replicas > len(ordered) {
		replicas = len(ordered)
	}
	return ordered[:replicas], nil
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

func (d *Driver) CreateVolume(ctx context.Context, req *csipb.CreateVolumeRequest) (resp *csipb.CreateVolumeResponse, retErr error) {
	defer func() { d.metrics.Observe("CreateVolume", retErr) }()

	name := strings.TrimSpace(req.GetName())
	if name == "" {
		return nil, status.Error(codes.InvalidArgument, "volume name is required")
	}
	if err := validateVolumeCaps(req.GetVolumeCapabilities()); err != nil {
		return nil, err
	}

	_ = d.RefreshPeersFromCRDs(ctx)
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

	nodes, err := d.pickNodesLocked(req, poolName, replicas)
	if err != nil {
		d.mu.Unlock()
		return nil, err
	}
	// If restoring from a snapshot or cloning a volume, place primary on the node holding the source
	if srcSnap != nil {
		if p, ok := d.peers[srcSnap.Node]; ok {
			nodes = prependNode(nodes, p, replicas)
		}
	} else if srcVol != nil {
		if p, ok := d.peers[srcVol.PrimaryNode]; ok {
			nodes = prependNode(nodes, p, replicas)
		}
	}
	d.mu.Unlock()

	volID := deterministicID("ichor", name)
	primary := nodes[0]
	primCli := primary.PoolClient(poolName)

	if srcSnap != nil {
		if err := primCli.CloneVolume(ctx, volID, srcSnap.ID, uint64(sizeBytes), replMode, compression); err != nil {
			return nil, status.Errorf(codes.Internal, "clone volume from snapshot: %v", err)
		}
	} else if srcVol != nil {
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
		if err := primCli.CreateVolumeExt(ctx, volID, uint64(sizeBytes), replMode, compression, encrypted); err != nil {
			if !engineclient.IsCode(err, "exists") {
				return nil, status.Errorf(codes.Internal, "create volume on primary %s: %v", primary.NodeName, err)
			}
		}
	}

	var replicaNames []string
	var peerAddrs []string
	for _, rep := range nodes[1:] {
		repCli := rep.PoolClient(poolName)
		if err := repCli.CreateVolumeExt(ctx, volID, uint64(sizeBytes), replMode, compression, encrypted); err != nil && !engineclient.IsCode(err, "exists") {
			return nil, status.Errorf(codes.Internal, "create replica on %s: %v", rep.NodeName, err)
		}
		replicaNames = append(replicaNames, rep.NodeName)
		rh, rp := rep.PoolReplEndpoint(poolName)
		peerAddrs = append(peerAddrs, fmt.Sprintf("%s:%d", rh, rp))
	}
	if len(peerAddrs) > 0 {
		if err := primCli.SetPeers(ctx, volID, peerAddrs); err != nil {
			return nil, status.Errorf(codes.Internal, "configure replication peers: %v", err)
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
		ID:           volID,
		Name:         name,
		Pool:         poolName,
		SizeBytes:    sizeBytes,
		ReplMode:     replMode,
		Replicas:     len(nodes),
		Compression:  compression,
		Encrypted:    encrypted,
		AccessMode:   accessMode,
		QuorumPolicy: quorumPolicy,
		ShareService: shareService,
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

	healthy := append([]string{primary.NodeName}, replicaNames...)
	_ = d.crds.UpsertVolume(ctx, volID, v1alpha1.IchorVolumeSpec{
		VolumeID:     volID,
		Pool:         poolName,
		SizeBytes:    uint64(sizeBytes),
		ReplMode:     replMode,
		Replicas:     len(nodes),
		Compression:  compression,
		Encrypted:    encrypted,
		AccessMode:   accessMode,
		QuorumPolicy: quorumPolicy,
		ShareService: shareService,
		PrimaryNode:  primary.NodeName,
		ReplicaNodes: replicaNames,
		Epoch:        1,
	}, v1alpha1.IchorVolumeStatus{
		Phase:           "Ready",
		HealthyReplicas: healthy,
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
	if rec.AccessMode != "RWX" && rec.ReplMode == "local" && rec.PrimaryNode != "" {
		topo = []*csipb.Topology{{
			Segments: map[string]string{TopologyNodeKey: rec.PrimaryNode},
		}}
	}
	vol := &csipb.Volume{
		VolumeId:           rec.ID,
		CapacityBytes:      rec.SizeBytes,
		AccessibleTopology: topo,
		VolumeContext: map[string]string{
			ParamPool:        rec.Pool,
			ParamReplMode:    rec.ReplMode,
			ParamCompression: strconv.FormatBool(rec.Compression),
			ParamEncrypted:   strconv.FormatBool(rec.Encrypted),
			"primaryNode":    rec.PrimaryNode,
			"accessMode":     rec.AccessMode,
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
	poolName := DefaultPoolName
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
		_ = p.PoolClient(poolName).DeleteVolume(ctx, volID)
	}

	d.mu.Lock()
	if rec != nil {
		delete(d.volByName, rec.Name)
		delete(d.volumes, volID)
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

	_ = d.RefreshPeersFromCRDs(ctx)
	d.mu.RLock()
	_, found := d.volumes[volID]
	d.mu.RUnlock()
	if !found {
		_ = d.HydrateFromCRDs(ctx)
	}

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
	if !isRWX && len(rec.PublishedTo) > 0 && !rec.PublishedTo[nodeID] {
		d.mu.Unlock()
		return nil, status.Errorf(codes.FailedPrecondition, "volume %q already published to another node", volID)
	}
	rec.PublishedTo[nodeID] = true
	shareSvc := rec.ShareService
	poolName := rec.Pool
	sizeBytes := rec.SizeBytes
	primNode := rec.PrimaryNode
	repNodes := append([]string(nil), rec.ReplicaNodes...)
	d.mu.Unlock()

	// If an RWO replicated volume attaches on a secondary replica node, promote
	// that node to primary so writes replicate cleanly to the other replica(s).
	if !isRWX && hasLocal && primNode != nodeID && len(repNodes) > 0 {
		newReplicas := make([]string, 0, len(repNodes))
		newReplicas = append(newReplicas, primNode)
		for _, rn := range repNodes {
			if rn != nodeID {
				newReplicas = append(newReplicas, rn)
			}
		}
		d.mu.Lock()
		newEpoch := rec.Epoch + 1
		rec.PrimaryNode = nodeID
		rec.ReplicaNodes = newReplicas
		rec.Epoch = newEpoch
		delete(d.peersSynced, volID)
		newPrimPeer := d.peers[nodeID]
		oldPrimPeer := d.peers[primNode]
		var newPeerAddrs []string
		for _, rn := range newReplicas {
			if rp, exists := d.peers[rn]; exists {
				h, pt := rp.PoolReplEndpoint(poolName)
				newPeerAddrs = append(newPeerAddrs, fmt.Sprintf("%s:%d", h, pt))
			}
		}
		recCopy := *rec
		d.mu.Unlock()

		_ = oldPrimPeer.PoolClient(poolName).SetPeers(ctx, volID, nil)
		_ = newPrimPeer.PoolClient(poolName).SetEpoch(ctx, volID, newEpoch)
		_ = newPrimPeer.PoolClient(poolName).SetPeers(ctx, volID, newPeerAddrs)
		_ = d.crds.UpsertVolume(ctx, volID, v1alpha1.IchorVolumeSpec{
			VolumeID:     recCopy.ID,
			Pool:         recCopy.Pool,
			SizeBytes:    uint64(recCopy.SizeBytes),
			ReplMode:     recCopy.ReplMode,
			Replicas:     recCopy.Replicas,
			Compression:  recCopy.Compression,
			Encrypted:    recCopy.Encrypted,
			AccessMode:   recCopy.AccessMode,
			QuorumPolicy: recCopy.QuorumPolicy,
			ShareService: recCopy.ShareService,
			PrimaryNode:  recCopy.PrimaryNode,
			ReplicaNodes: recCopy.ReplicaNodes,
			Epoch:        recCopy.Epoch,
		}, v1alpha1.IchorVolumeStatus{
			Phase:           "Ready",
			HealthyReplicas: append([]string{recCopy.PrimaryNode}, recCopy.ReplicaNodes...),
			Degraded:        false,
		})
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
	spec := v1alpha1.IchorVolumeSpec{
		VolumeID:     rec.ID,
		Pool:         rec.Pool,
		SizeBytes:    uint64(rec.SizeBytes),
		ReplMode:     rec.ReplMode,
		Replicas:     rec.Replicas,
		Compression:  rec.Compression,
		Encrypted:    rec.Encrypted,
		AccessMode:   rec.AccessMode,
		QuorumPolicy: rec.QuorumPolicy,
		ShareService: shareSvc,
		PrimaryNode:  rec.PrimaryNode,
		ReplicaNodes: rec.ReplicaNodes,
		Epoch:        rec.Epoch,
	}
	healthy := append([]string{rec.PrimaryNode}, rec.ReplicaNodes...)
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
			peer, hasPeer = d.peers[nodeID]
		} else {
			rec.PublishedTo = make(map[string]bool)
		}
	}
	d.mu.Unlock()

	// Graceful drain of async replication queue before detaching volume
	if hasPeer && peer.Client != nil && rec != nil && rec.AccessMode != "RWX" {
		_, _ = peer.PoolClient(rec.Pool).DrainVolume(ctx, volID)
	}

	if rec != nil {
		healthy := append([]string{rec.PrimaryNode}, rec.ReplicaNodes...)
		_ = d.crds.UpsertVolume(ctx, volID, v1alpha1.IchorVolumeSpec{
			VolumeID:     rec.ID,
			SizeBytes:    uint64(rec.SizeBytes),
			ReplMode:     rec.ReplMode,
			Replicas:     rec.Replicas,
			Compression:  rec.Compression,
			PrimaryNode:  rec.PrimaryNode,
			ReplicaNodes: rec.ReplicaNodes,
			Epoch:        rec.Epoch,
		}, v1alpha1.IchorVolumeStatus{
			Phase:           "Ready",
			HealthyReplicas: healthy,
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
	_ = d.RefreshPeersFromCRDs(ctx)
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

	d.mu.RLock()
	_, foundVol := d.volumes[srcVolID]
	d.mu.RUnlock()
	if !foundVol {
		_ = d.RefreshPeersFromCRDs(ctx)
		_ = d.HydrateFromCRDs(ctx)
	}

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

	d.mu.RLock()
	_, foundExp := d.volumes[volID]
	d.mu.RUnlock()
	if !foundExp {
		_ = d.RefreshPeersFromCRDs(ctx)
		_ = d.HydrateFromCRDs(ctx)
	}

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
	d.mu.Unlock()

	isBlock := req.GetVolumeCapability() != nil && req.GetVolumeCapability().GetBlock() != nil
	return &csipb.ControllerExpandVolumeResponse{
		CapacityBytes:         reqBytes,
		NodeExpansionRequired: !isBlock,
	}, nil
}
