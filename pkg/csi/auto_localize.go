package csi

import (
	"context"
	"fmt"
	"log"
	"sort"
	"time"

	"github.com/janpuc/ichor/pkg/api/v1alpha1"
	"github.com/janpuc/ichor/pkg/engineclient"
)

// AutoLocalizeConfig governs automatic background hydration, zero-restart live
// cutover from Ethernet remote-attach to local disk, and excess replica trimming.
type AutoLocalizeConfig struct {
	Enabled         bool
	DwellAfter      time.Duration
	TrimEnabled     bool
	TrimAfter       time.Duration
	MaxPoolUsage    float64
	MaxConcurrent   int
	MaxDeltaExtents uint64
}

func DefaultAutoLocalizeConfig() AutoLocalizeConfig {
	return AutoLocalizeConfig{
		Enabled:         true,
		DwellAfter:      10 * time.Minute,
		TrimEnabled:     true,
		TrimAfter:       1 * time.Hour,
		MaxPoolUsage:    0.75,
		MaxConcurrent:   1,
		MaxDeltaExtents: 512,
	}
}

func (c AutoLocalizeConfig) normalized() AutoLocalizeConfig {
	if c.MaxPoolUsage <= 0 || c.MaxPoolUsage > 0.98 {
		c.MaxPoolUsage = 0.75
	}
	if c.MaxConcurrent <= 0 {
		c.MaxConcurrent = 1
	}
	if c.MaxDeltaExtents == 0 {
		c.MaxDeltaExtents = 512
	}
	return c
}

// reconcileAutoLocalize runs at the end of each witness tick to:
//  1. Hydrate and live-localize volumes that have been remote-attached over
//     Ethernet longer than DwellAfter onto an eligible node with sufficient
//     pool headroom.
//  2. Trim excess standby replicas after TrimAfter once the volume is local,
//     healthy, and byte-matched across all replicas.
func (d *Driver) reconcileAutoLocalize(
	ctx context.Context,
	volsCopy []*volumeRecord,
	peersCopy map[string]NodePeer,
	alive map[string]bool,
	mountedByNode map[string]map[string]bool,
	remoteMountedByNode map[string]map[string]bool,
	logicalBytesByNode map[string]map[string]uint64,
	physicalBytesByNode map[string]map[string]uint64,
	maxEpochByVol map[string]uint64,
) {
	if !d.cfg.AutoLocalize.Enabled {
		return
	}
	cfg := d.cfg.AutoLocalize.normalized()
	now := d.now()

	for _, v := range volsCopy {
		if v.AccessMode == "RWX" || v.effectiveRemoteAttachPolicy() != "auto-localize" {
			continue
		}

		// Find any alive node currently holding a remote-attached ublk mount for v.
		remoteNode := ""
		for nodeName := range peersCopy {
			if alive[nodeName] && remoteMountedByNode[nodeName][v.ID] {
				remoteNode = nodeName
				break
			}
		}

		if remoteNode != "" {
			d.considerAutoLocalize(
				ctx,
				cfg,
				now,
				v,
				remoteNode,
				peersCopy,
				alive,
				logicalBytesByNode,
				physicalBytesByNode,
				maxEpochByVol,
			)
			continue
		}

		// Not remote-attached: clear any stale dwell timers for this volume.
		d.mu.Lock()
		for k := range d.remoteAttachSince {
			if len(k) > len(v.ID)+1 && k[:len(v.ID)+1] == v.ID+"|" {
				delete(d.remoteAttachSince, k)
			}
		}
		d.mu.Unlock()

		// Consider trimming excess standby replicas after TrimAfter cooldown.
		if cfg.TrimEnabled {
			d.considerTrimExcessReplica(
				ctx,
				cfg,
				now,
				v,
				peersCopy,
				alive,
				mountedByNode,
				remoteMountedByNode,
				logicalBytesByNode,
			)
		}
	}
}

func (d *Driver) considerAutoLocalize(
	ctx context.Context,
	cfg AutoLocalizeConfig,
	now time.Time,
	v *volumeRecord,
	targetNode string,
	peersCopy map[string]NodePeer,
	alive map[string]bool,
	logicalBytesByNode map[string]map[string]uint64,
	physicalBytesByNode map[string]map[string]uint64,
	maxEpochByVol map[string]uint64,
) {
	if !alive[v.PrimaryNode] {
		return
	}
	targetPeer, hasTarget := peersCopy[targetNode]
	if !hasTarget || targetPeer.Client == nil || !targetPeer.HasPool(v.Pool) {
		return
	}
	if !targetPeer.CanLocalize(v.Pool) {
		return
	}

	dwellKey := v.ID + "|" + targetNode
	d.mu.Lock()
	firstSeen, seen := d.remoteAttachSince[dwellKey]
	if !seen {
		d.remoteAttachSince[dwellKey] = now
		d.mu.Unlock()
		return
	}
	if now.Sub(firstSeen) < cfg.DwellAfter {
		d.mu.Unlock()
		return
	}
	if d.localizeInFlight[v.ID] || len(d.localizeInFlight) >= cfg.MaxConcurrent {
		d.mu.Unlock()
		return
	}
	d.localizeInFlight[v.ID] = true
	d.mu.Unlock()

	// Verify pool headroom before launching background hydration (skip if the
	// target node would exceed MaxPoolUsage or lacks 1.5x free headroom).
	alreadyReplica := v.PrimaryNode == targetNode
	for _, rn := range v.ReplicaNodes {
		if rn == targetNode {
			alreadyReplica = true
			break
		}
	}
	volPhys := physicalBytesByNode[v.PrimaryNode][v.ID]
	if volPhys == 0 {
		volPhys = logicalBytesByNode[v.PrimaryNode][v.ID]
	}
	pctx, pcancel := context.WithTimeout(ctx, 4*time.Second)
	pinfo, perr := targetPeer.PoolClient(v.Pool).PoolInfo(pctx)
	pcancel()
	if perr != nil || pinfo.CapacityBytes == 0 {
		d.mu.Lock()
		delete(d.localizeInFlight, v.ID)
		d.mu.Unlock()
		return
	}
	if pinfo.ChecksumErrors > 0 {
		log.Printf("ichor-witness: skipping auto-localize %s onto %s/%s: target pool has %d checksum error(s)",
			v.ID, targetNode, v.Pool, pinfo.ChecksumErrors)
		d.mu.Lock()
		delete(d.localizeInFlight, v.ID)
		d.mu.Unlock()
		return
	}
	neededBytes := volPhys
	if alreadyReplica {
		// Replica already exists on target; only delta bytes remain.
		existingPhys := physicalBytesByNode[targetNode][v.ID]
		if existingPhys >= volPhys {
			neededBytes = 0
		} else {
			neededBytes = volPhys - existingPhys
		}
	}
	requiredFree := neededBytes + neededBytes/2
	usedBytes := uint64(0)
	if pinfo.CapacityBytes > pinfo.AvailableBytes {
		usedBytes = pinfo.CapacityBytes - pinfo.AvailableBytes
	}
	projectedRatio := float64(usedBytes+neededBytes) / float64(pinfo.CapacityBytes)
	if pinfo.AvailableBytes < requiredFree || projectedRatio > cfg.MaxPoolUsage {
		d.mu.Lock()
		delete(d.localizeInFlight, v.ID)
		d.mu.Unlock()
		log.Printf("ichor-witness: skipping auto-localize of %s onto %s (pool=%s avail=%d needed=%d projected=%.1f%% > max=%.1f%%)",
			v.ID, targetNode, v.Pool, pinfo.AvailableBytes, neededBytes, projectedRatio*100, cfg.MaxPoolUsage*100)
		return
	}

	volCopy := *v
	volCopy.ReplicaNodes = append([]string(nil), v.ReplicaNodes...)
	maxEp := maxEpochByVol[v.ID]
	if volCopy.Epoch > maxEp {
		maxEp = volCopy.Epoch
	}

	go func() {
		defer func() {
			d.mu.Lock()
			delete(d.localizeInFlight, volCopy.ID)
			d.mu.Unlock()
		}()
		d.runAutoLocalize(ctx, cfg, volCopy, targetNode, peersCopy, maxEp)
	}()
}

func (d *Driver) runAutoLocalize(
	ctx context.Context,
	cfg AutoLocalizeConfig,
	v volumeRecord,
	targetNode string,
	peers map[string]NodePeer,
	maxEpoch uint64,
) {
	primPeer, okP := peers[v.PrimaryNode]
	targetPeer, okT := peers[targetNode]
	if !okP || !okT || primPeer.Client == nil || targetPeer.Client == nil {
		return
	}
	primCli := primPeer.PoolClient(v.Pool)
	targetCli := targetPeer.PoolClient(v.Pool)
	th, tp := targetPeer.PoolReplEndpoint(v.Pool)
	if th == "" || tp == 0 {
		return
	}
	targetAddr := fmt.Sprintf("%s:%d", th, tp)

	newMode := v.ReplMode
	if newMode == "local" {
		newMode = "async"
	}

	log.Printf("ichor-witness: starting background auto-localize of %s onto %s (pool=%s primary=%s)",
		v.ID, targetNode, v.Pool, v.PrimaryNode)

	// Step 1: Ensure replica volume exists on targetNode and perform bulk delta-resync.
	cctx, ccancel := context.WithTimeout(ctx, 10*time.Second)
	cerr := targetCli.CreateVolumeExt(cctx, v.ID, uint64(v.SizeBytes), newMode, v.Compression, v.Encrypted)
	ccancel()
	if cerr != nil && !engineclient.IsCode(cerr, "exists") {
		log.Printf("ichor-witness: auto-localize %s create replica on %s failed: %v", v.ID, targetNode, cerr)
		return
	}
	ectx, ecancel := context.WithTimeout(ctx, 5*time.Second)
	_ = targetCli.SetEpoch(ectx, v.ID, maxEpoch)
	ecancel()

	rctx, rcancel := context.WithTimeout(ctx, 30*time.Minute)
	rep, rerr := primCli.ResyncPeer(rctx, v.ID, targetAddr)
	rcancel()
	if rerr != nil {
		log.Printf("ichor-witness: auto-localize %s bulk resync (%s -> %s) failed: %v", v.ID, v.PrimaryNode, targetNode, rerr)
		return
	}
	log.Printf("ichor-witness: auto-localize %s bulk resync (%s -> %s) complete (extents=%d bytes=%d)",
		v.ID, v.PrimaryNode, targetNode, rep.ExtentsRebuilt, rep.BytesSent)

	// Step 2: Register targetNode as an active replica so live writes keep it warm.
	d.mu.Lock()
	cur, exists := d.volumes[v.ID]
	if !exists {
		d.mu.Unlock()
		return
	}
	if cur.DesiredReplicas <= 0 {
		cur.DesiredReplicas = cur.Replicas
		if cur.DesiredReplicas <= 0 {
			cur.DesiredReplicas = 1 + len(cur.ReplicaNodes)
		}
	}
	alreadyListed := cur.PrimaryNode == targetNode
	for _, rn := range cur.ReplicaNodes {
		if rn == targetNode {
			alreadyListed = true
			break
		}
	}
	if !alreadyListed {
		cur.ReplicaNodes = append(cur.ReplicaNodes, targetNode)
		cur.Replicas = 1 + len(cur.ReplicaNodes)
		cur.ReplMode = newMode
	}
	primNode := cur.PrimaryNode
	allStandbys := append([]string(nil), cur.ReplicaNodes...)
	curSpec := cur.toCRDSpec()
	curAllNodes := cur.allNodes()
	d.mu.Unlock()

	if pp, ok := peers[primNode]; ok && pp.Client != nil {
		sctx, scancel := context.WithTimeout(ctx, 5*time.Second)
		_ = pp.PoolClient(v.Pool).SetPeers(sctx, v.ID, peerReplAddrs(peers, v.Pool, allStandbys))
		scancel()
	}
	_ = d.crds.UpsertVolume(ctx, v.ID, curSpec, v1alpha1.IchorVolumeStatus{
		Phase:           "Attached",
		AttachedNode:    targetNode,
		HealthyReplicas: curAllNodes,
		Message:         fmt.Sprintf("hydrated replica on %s, preparing live cutover", targetNode),
	})

	// Step 3: Drain primary + live zero-restart cutover via localize_remote on targetNode.
	newStandbys := make([]string, 0, len(allStandbys))
	if primNode != "" && primNode != targetNode {
		newStandbys = append(newStandbys, primNode)
	}
	for _, rn := range allStandbys {
		if rn != targetNode && rn != primNode {
			newStandbys = append(newStandbys, rn)
		}
	}
	newPeerAddrs := peerReplAddrs(peers, v.Pool, newStandbys)
	newEpoch := maxEpoch + 1

	var locRes engineclient.LocalizeResult
	var locErr error
	for attempt := 0; attempt < 3; attempt++ {
		dctx, dcancel := context.WithTimeout(ctx, 2*time.Minute)
		_, _ = primCli.DrainVolume(dctx, v.ID)
		dcancel()

		s2ctx, s2cancel := context.WithTimeout(ctx, 5*time.Minute)
		_, _ = primCli.ResyncPeer(s2ctx, v.ID, targetAddr)
		s2cancel()

		lctx, lcancel := context.WithTimeout(ctx, 30*time.Second)
		locRes, locErr = targetCli.LocalizeRemote(lctx, v.ID, newEpoch, newPeerAddrs, cfg.MaxDeltaExtents)
		lcancel()
		if locErr == nil {
			break
		}
		if !engineclient.IsCode(locErr, "retry") {
			log.Printf("ichor-witness: auto-localize %s live cutover on %s failed (keeping hot replica): %v", v.ID, targetNode, locErr)
			return
		}
		log.Printf("ichor-witness: auto-localize %s live cutover attempt %d exceeded delta budget, re-syncing", v.ID, attempt+1)
	}
	if locErr != nil {
		log.Printf("ichor-witness: auto-localize %s live cutover deferred after retries (hot replica stays synced): %v", v.ID, locErr)
		return
	}
	if !locRes.Localized && !locRes.AlreadyLocal {
		// Volume was unmounted before cutover; hot replica is still ready for next attach.
		return
	}

	// Step 4: Clear reverse peers on old primary/standbys and commit new primary state.
	for _, rn := range newStandbys {
		if rp, ok := peers[rn]; ok && rp.Client != nil {
			rctx, rcancel := context.WithTimeout(ctx, 3*time.Second)
			_ = rp.PoolClient(v.Pool).SetPeers(rctx, v.ID, nil)
			rcancel()
		}
	}

	d.mu.Lock()
	var finalSpec v1alpha1.IchorVolumeSpec
	var finalHealthy []string
	if cur, ok := d.volumes[v.ID]; ok {
		cur.PrimaryNode = targetNode
		cur.ReplicaNodes = newStandbys
		cur.Replicas = 1 + len(newStandbys)
		cur.Epoch = newEpoch
		cur.Degraded = false
		cur.PublishedTo = map[string]bool{targetNode: true}
		d.publishedAt[v.ID+"|"+targetNode] = d.now()
		d.lastPromotedAt[v.ID] = d.now()
		d.localizedAt[v.ID] = d.now()
		delete(d.remoteAttachSince, v.ID+"|"+targetNode)
		delete(d.peersSynced, v.ID)
		finalSpec = cur.toCRDSpec()
		finalHealthy = cur.allNodes()
	}
	d.mu.Unlock()

	log.Printf("ichor-witness: live-localized %s onto %s at epoch=%d (delta_extents=%d, zero pod restart)",
		v.ID, targetNode, newEpoch, locRes.DeltaExtents)
	_ = d.crds.UpsertVolume(ctx, v.ID, finalSpec, v1alpha1.IchorVolumeStatus{
		Phase:           "Attached",
		AttachedNode:    targetNode,
		HealthyReplicas: finalHealthy,
		Degraded:        false,
		Message:         fmt.Sprintf("auto-localized onto %s (zero pod restart)", targetNode),
	})
}

func (d *Driver) considerTrimExcessReplica(
	ctx context.Context,
	cfg AutoLocalizeConfig,
	now time.Time,
	v *volumeRecord,
	peersCopy map[string]NodePeer,
	alive map[string]bool,
	mountedByNode map[string]map[string]bool,
	remoteMountedByNode map[string]map[string]bool,
	logicalBytesByNode map[string]map[string]uint64,
) {
	desired := v.DesiredReplicas
	if desired <= 0 || 1+len(v.ReplicaNodes) <= desired {
		return
	}
	if v.Degraded || !alive[v.PrimaryNode] {
		return
	}

	d.mu.RLock()
	busy := d.localizeInFlight[v.ID]
	locAt := d.localizedAt[v.ID]
	d.mu.RUnlock()
	if busy {
		return
	}
	if !locAt.IsZero() && now.Sub(locAt) < cfg.TrimAfter {
		return
	}

	// Ensure every current replica is alive and byte-count-matched with primary
	// before trimming any standby copy.
	primLogical, primHas := logicalBytesByNode[v.PrimaryNode][v.ID]
	candidates := make([]string, 0, len(v.ReplicaNodes))
	for _, rn := range v.ReplicaNodes {
		if !alive[rn] {
			return
		}
		if primHas && logicalBytesByNode[rn][v.ID] != primLogical {
			return
		}
		if !mountedByNode[rn][v.ID] && !remoteMountedByNode[rn][v.ID] {
			candidates = append(candidates, rn)
		}
	}
	if len(candidates) == 0 {
		return
	}

	// Pick the standby replica on the fullest pool (highest usage ratio) to free space.
	sort.Strings(candidates)
	victim := candidates[0]
	worstUsage := -1.0
	for _, cn := range candidates {
		p, ok := peersCopy[cn]
		if !ok || p.Client == nil {
			continue
		}
		pctx, pcancel := context.WithTimeout(ctx, 3*time.Second)
		info, err := p.PoolClient(v.Pool).PoolInfo(pctx)
		pcancel()
		if err != nil || info.CapacityBytes == 0 {
			continue
		}
		used := uint64(0)
		if info.CapacityBytes > info.AvailableBytes {
			used = info.CapacityBytes - info.AvailableBytes
		}
		ratio := float64(used) / float64(info.CapacityBytes)
		if ratio > worstUsage {
			worstUsage = ratio
			victim = cn
		}
	}

	newReplicas := make([]string, 0, len(v.ReplicaNodes)-1)
	for _, rn := range v.ReplicaNodes {
		if rn != victim {
			newReplicas = append(newReplicas, rn)
		}
	}

	// Update primary's peer list FIRST so replication stops targeting victim before deletion.
	primPeer, okP := peersCopy[v.PrimaryNode]
	if !okP || primPeer.Client == nil {
		return
	}
	sctx, scancel := context.WithTimeout(ctx, 5*time.Second)
	err := primPeer.PoolClient(v.Pool).SetPeers(sctx, v.ID, peerReplAddrs(peersCopy, v.Pool, newReplicas))
	scancel()
	if err != nil {
		log.Printf("ichor-witness: failed updating peers before trimming %s from %s: %v", victim, v.ID, err)
		return
	}

	d.mu.Lock()
	var recCopy volumeRecord
	if cur, ok := d.volumes[v.ID]; ok {
		cur.ReplicaNodes = newReplicas
		cur.Replicas = 1 + len(newReplicas)
		delete(d.peersSynced, v.ID)
		if cur.Replicas <= cur.DesiredReplicas {
			delete(d.localizedAt, v.ID)
		}
		recCopy = *cur
	}
	d.mu.Unlock()

	if vp, ok := peersCopy[victim]; ok && vp.Client != nil {
		dctx, dcancel := context.WithTimeout(ctx, 10*time.Second)
		_ = vp.PoolClient(v.Pool).DeleteVolume(dctx, v.ID)
		dcancel()
	}

	attachedNode := ""
	for pn := range recCopy.PublishedTo {
		attachedNode = pn
		break
	}
	phase := "Ready"
	if attachedNode != "" {
		phase = "Attached"
	}
	log.Printf("ichor-witness: trimmed excess replica %s from %s (replicas=%d desired=%d)",
		victim, v.ID, recCopy.Replicas, recCopy.DesiredReplicas)
	_ = d.crds.UpsertVolume(ctx, v.ID, recCopy.toCRDSpec(), v1alpha1.IchorVolumeStatus{
		Phase:           phase,
		AttachedNode:    attachedNode,
		HealthyReplicas: recCopy.allNodes(),
		Degraded:        recCopy.Degraded,
	})
}
