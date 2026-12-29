package csi

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"

	csipb "github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func (d *Driver) NodeGetCapabilities(_ context.Context, _ *csipb.NodeGetCapabilitiesRequest) (*csipb.NodeGetCapabilitiesResponse, error) {
	caps := []csipb.NodeServiceCapability_RPC_Type{
		csipb.NodeServiceCapability_RPC_STAGE_UNSTAGE_VOLUME,
		csipb.NodeServiceCapability_RPC_GET_VOLUME_STATS,
		csipb.NodeServiceCapability_RPC_EXPAND_VOLUME,
		csipb.NodeServiceCapability_RPC_SINGLE_NODE_MULTI_WRITER,
	}
	out := make([]*csipb.NodeServiceCapability, 0, len(caps))
	for _, c := range caps {
		out = append(out, &csipb.NodeServiceCapability{
			Type: &csipb.NodeServiceCapability_Rpc{
				Rpc: &csipb.NodeServiceCapability_RPC{Type: c},
			},
		})
	}
	return &csipb.NodeGetCapabilitiesResponse{Capabilities: out}, nil
}

func (d *Driver) NodeGetInfo(_ context.Context, _ *csipb.NodeGetInfoRequest) (*csipb.NodeGetInfoResponse, error) {
	return &csipb.NodeGetInfoResponse{
		NodeId: d.cfg.NodeID,
		AccessibleTopology: &csipb.Topology{
			Segments: map[string]string{
				TopologyNodeKey: d.cfg.NodeID,
			},
		},
	}, nil
}

func (d *Driver) NodeStageVolume(ctx context.Context, req *csipb.NodeStageVolumeRequest) (resp *csipb.NodeStageVolumeResponse, retErr error) {
	defer func() { d.metrics.Observe("NodeStageVolume", retErr) }()

	volID := strings.TrimSpace(req.GetVolumeId())
	stagingPath := strings.TrimSpace(req.GetStagingTargetPath())
	if volID == "" || stagingPath == "" {
		return nil, status.Error(codes.InvalidArgument, "volume_id and staging_target_path are required")
	}
	if err := validateVolumeCaps([]*csipb.VolumeCapability{req.GetVolumeCapability()}); err != nil {
		return nil, err
	}

	isBlock := req.GetVolumeCapability().GetBlock() != nil
	fsType := "ext4"
	if m := req.GetVolumeCapability().GetMount(); m != nil && m.GetFsType() != "" {
		fsType = m.GetFsType()
	}

	pubCtx := req.GetPublishContext()
	poolName := pubCtx["pool"]
	if poolName == "" {
		poolName = req.GetVolumeContext()[ParamPool]
	}
	if poolName == "" {
		poolName = DefaultPoolName
	}
	isRWX := pubCtx["rwx"] == "true"
	nfsServer := pubCtx["nfsServer"]
	nfsPort := pubCtx["nfsPort"]
	if nfsPort == "" {
		nfsPort = "2049"
	}
	remoteHost := pubCtx["remoteHost"]
	var remotePort uint16
	if ps := pubCtx["remotePort"]; ps != "" {
		if p, err := strconv.Atoi(ps); err == nil {
			remotePort = uint16(p)
		}
	}
	var sizeBytes uint64
	if sb := pubCtx["sizeBytes"]; sb != "" {
		if n, err := strconv.ParseUint(sb, 10, 64); err == nil {
			sizeBytes = n
		}
	}

	eng := d.localPoolClient(poolName)

	if d.cfg.SimulateMount {
		// Unprivileged csi-sanity mode: verify volume exists in Blood ichor-engine and prepare staging dir
		vols, err := eng.ListVolumes(ctx)
		if err != nil {
			return nil, status.Errorf(codes.Internal, "query engine volumes: %v", err)
		}
		found := false
		for _, v := range vols {
			if v.ID == volID {
				found = true
				break
			}
		}
		if !found && remoteHost == "" && !isRWX {
			return nil, status.Errorf(codes.NotFound, "volume %q not found in engine", volID)
		}
		if err := os.MkdirAll(stagingPath, 0o750); err != nil {
			return nil, status.Errorf(codes.Internal, "mkdir staging path: %v", err)
		}
		d.mu.Lock()
		d.staged[volID] = stagedRecord{
			DevicePath: "/dev/ichor-sim-" + volID,
			TargetPath: stagingPath,
			Pool:       poolName,
			FSType:     fsType,
			IsBlock:    isBlock,
			IsRWX:      isRWX,
		}
		d.mu.Unlock()
		return &csipb.NodeStageVolumeResponse{}, nil
	}

	if isRWX {
		if nfsServer == "" {
			return nil, status.Errorf(codes.Internal, "RWX volume %s missing nfsServer in publishContext", volID)
		}
		if err := os.MkdirAll(stagingPath, 0o750); err != nil {
			return nil, status.Errorf(codes.Internal, "mkdir RWX staging path: %v", err)
		}
		if !isMountPoint(stagingPath) {
			if err := mountNFS(nfsServer, nfsPort, stagingPath); err != nil {
				return nil, status.Errorf(codes.Internal, "mount RWX NFS %s:%s -> %s: %v", nfsServer, nfsPort, stagingPath, err)
			}
		}
		d.mu.Lock()
		d.staged[volID] = stagedRecord{
			DevicePath: nfsServer + ":/",
			TargetPath: stagingPath,
			Pool:       poolName,
			FSType:     "nfs",
			IsBlock:    false,
			IsRWX:      true,
		}
		d.mu.Unlock()
		return &csipb.NodeStageVolumeResponse{}, nil
	}

	att, err := eng.AttachVolume(ctx, volID, sizeBytes, remoteHost, remotePort)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "attach ublk device for %s: %v", volID, err)
	}

	if !isBlock {
		if err := os.MkdirAll(stagingPath, 0o750); err != nil {
			return nil, status.Errorf(codes.Internal, "mkdir staging path: %v", err)
		}
		if !isMountPoint(stagingPath) {
			if err := formatIfNeeded(att.DevicePath, fsType); err != nil {
				return nil, status.Errorf(codes.Internal, "format %s as %s: %v", att.DevicePath, fsType, err)
			}
			var mountOpts []string
			hasDiscardOpt := false
			if m := req.GetVolumeCapability().GetMount(); m != nil {
				for _, opt := range m.GetMountFlags() {
					mountOpts = append(mountOpts, opt)
					if opt == "discard" || opt == "nodiscard" || strings.HasPrefix(opt, "discard=") {
						hasDiscardOpt = true
					}
				}
			}
			// Enable online TRIM/DISCARD on ext4/xfs so deleted files automatically
			// return thin-provisioned compressed extents to the ichor pool via GC.
			if !hasDiscardOpt && (fsType == "ext4" || fsType == "xfs") {
				mountOpts = append(mountOpts, "discard")
			}
			if err := mountDevice(att.DevicePath, stagingPath, fsType, mountOpts); err != nil {
				return nil, status.Errorf(codes.Internal, "mount %s -> %s: %v", att.DevicePath, stagingPath, err)
			}
		}
	}

	d.mu.Lock()
	d.staged[volID] = stagedRecord{
		DevicePath: att.DevicePath,
		TargetPath: stagingPath,
		Pool:       poolName,
		FSType:     fsType,
		IsBlock:    isBlock,
		IsRWX:      false,
	}
	d.mu.Unlock()
	return &csipb.NodeStageVolumeResponse{}, nil
}

func (d *Driver) NodeUnstageVolume(ctx context.Context, req *csipb.NodeUnstageVolumeRequest) (resp *csipb.NodeUnstageVolumeResponse, retErr error) {
	defer func() { d.metrics.Observe("NodeUnstageVolume", retErr) }()

	volID := strings.TrimSpace(req.GetVolumeId())
	stagingPath := strings.TrimSpace(req.GetStagingTargetPath())
	if volID == "" || stagingPath == "" {
		return nil, status.Error(codes.InvalidArgument, "volume_id and staging_target_path are required")
	}

	d.mu.RLock()
	st, hasStaged := d.staged[volID]
	d.mu.RUnlock()

	if !d.cfg.SimulateMount {
		if isMountPoint(stagingPath) {
			if err := unmountPath(stagingPath); err != nil {
				return nil, status.Errorf(codes.Internal, "unmount staging %s: %v", stagingPath, err)
			}
		}
		if !hasStaged || !st.IsRWX {
			eng := d.localPoolClient(st.Pool)
			if eng != nil {
				if err := eng.DetachVolume(ctx, volID); err != nil {
					return nil, status.Errorf(codes.Internal, "detach ublk volume %s: %v", volID, err)
				}
			}
		}
	}

	d.mu.Lock()
	delete(d.staged, volID)
	d.mu.Unlock()
	return &csipb.NodeUnstageVolumeResponse{}, nil
}

func (d *Driver) NodePublishVolume(_ context.Context, req *csipb.NodePublishVolumeRequest) (resp *csipb.NodePublishVolumeResponse, retErr error) {
	defer func() { d.metrics.Observe("NodePublishVolume", retErr) }()

	volID := strings.TrimSpace(req.GetVolumeId())
	targetPath := strings.TrimSpace(req.GetTargetPath())
	stagingPath := strings.TrimSpace(req.GetStagingTargetPath())
	if volID == "" || targetPath == "" {
		return nil, status.Error(codes.InvalidArgument, "volume_id and target_path are required")
	}
	if err := validateVolumeCaps([]*csipb.VolumeCapability{req.GetVolumeCapability()}); err != nil {
		return nil, err
	}

	isBlock := req.GetVolumeCapability().GetBlock() != nil
	d.mu.RLock()
	st, hasStaged := d.staged[volID]
	d.mu.RUnlock()

	if d.cfg.SimulateMount {
		if isBlock {
			_ = os.MkdirAll(filepath.Dir(targetPath), 0o750)
			f, err := os.OpenFile(targetPath, os.O_CREATE|os.O_RDWR, 0o640)
			if err != nil {
				return nil, status.Errorf(codes.Internal, "create simulated block target: %v", err)
			}
			_ = f.Close()
		} else {
			if err := os.MkdirAll(targetPath, 0o750); err != nil {
				return nil, status.Errorf(codes.Internal, "mkdir target path: %v", err)
			}
		}
		return &csipb.NodePublishVolumeResponse{}, nil
	}

	opts := []string{"bind"}
	if req.GetReadonly() {
		opts = append(opts, "ro")
	}
	if isBlock {
		if !hasStaged || st.DevicePath == "" {
			return nil, status.Errorf(codes.FailedPrecondition, "volume %q not staged", volID)
		}
		if err := os.MkdirAll(filepath.Dir(targetPath), 0o750); err != nil {
			return nil, status.Errorf(codes.Internal, "mkdir parent for block target: %v", err)
		}
		f, err := os.OpenFile(targetPath, os.O_CREATE|os.O_RDONLY, 0o600)
		if err != nil {
			return nil, status.Errorf(codes.Internal, "touch block target: %v", err)
		}
		_ = f.Close()
		if !isMountPoint(targetPath) {
			if err := mountDevice(st.DevicePath, targetPath, "", opts); err != nil {
				return nil, status.Errorf(codes.Internal, "bind mount block %s -> %s: %v", st.DevicePath, targetPath, err)
			}
		}
		return &csipb.NodePublishVolumeResponse{}, nil
	}

	if stagingPath == "" {
		return nil, status.Error(codes.InvalidArgument, "staging_target_path required for filesystem publish")
	}
	if err := os.MkdirAll(targetPath, 0o750); err != nil {
		return nil, status.Errorf(codes.Internal, "mkdir target path: %v", err)
	}
	if !isMountPoint(targetPath) {
		if err := mountDevice(stagingPath, targetPath, "", opts); err != nil {
			return nil, status.Errorf(codes.Internal, "bind mount %s -> %s: %v", stagingPath, targetPath, err)
		}
	}
	return &csipb.NodePublishVolumeResponse{}, nil
}

func (d *Driver) NodeUnpublishVolume(_ context.Context, req *csipb.NodeUnpublishVolumeRequest) (resp *csipb.NodeUnpublishVolumeResponse, retErr error) {
	defer func() { d.metrics.Observe("NodeUnpublishVolume", retErr) }()

	volID := strings.TrimSpace(req.GetVolumeId())
	targetPath := strings.TrimSpace(req.GetTargetPath())
	if volID == "" || targetPath == "" {
		return nil, status.Error(codes.InvalidArgument, "volume_id and target_path are required")
	}

	if !d.cfg.SimulateMount && isMountPoint(targetPath) {
		if err := unmountPath(targetPath); err != nil {
			return nil, status.Errorf(codes.Internal, "unmount target %s: %v", targetPath, err)
		}
	}
	_ = os.Remove(targetPath)
	return &csipb.NodeUnpublishVolumeResponse{}, nil
}

func (d *Driver) NodeExpandVolume(ctx context.Context, req *csipb.NodeExpandVolumeRequest) (resp *csipb.NodeExpandVolumeResponse, retErr error) {
	defer func() { d.metrics.Observe("NodeExpandVolume", retErr) }()

	volID := strings.TrimSpace(req.GetVolumeId())
	volPath := strings.TrimSpace(req.GetVolumePath())
	if volID == "" || volPath == "" {
		return nil, status.Error(codes.InvalidArgument, "volume_id and volume_path are required")
	}
	if _, err := os.Stat(volPath); os.IsNotExist(err) {
		return nil, status.Errorf(codes.NotFound, "volume_path %q not found", volPath)
	}

	reqBytes := int64(0)
	if req.GetCapacityRange() != nil {
		reqBytes = req.GetCapacityRange().GetRequiredBytes()
	}

	if d.cfg.SimulateMount {
		return &csipb.NodeExpandVolumeResponse{CapacityBytes: reqBytes}, nil
	}

	d.mu.RLock()
	st, ok := d.staged[volID]
	d.mu.RUnlock()
	if !ok {
		return nil, status.Errorf(codes.NotFound, "volume %q not staged on node", volID)
	}
	if reqBytes > 0 && !st.IsRWX {
		const align = 65536
		aligned := reqBytes
		if rem := aligned % align; rem != 0 {
			aligned += align - rem
		}
		if eng := d.localPoolClient(st.Pool); eng != nil {
			if err := eng.ResizeVolume(ctx, volID, uint64(aligned)); err != nil {
				return nil, status.Errorf(codes.Internal, "resize local ublk device %s: %v", volID, err)
			}
		}
	}
	if !st.IsBlock {
		switch st.FSType {
		case "xfs":
			if out, err := exec.Command("xfs_growfs", volPath).CombinedOutput(); err != nil {
				return nil, status.Errorf(codes.Internal, "xfs_growfs %s failed: %v (%s)", volPath, err, string(out))
			}
		default:
			if out, err := exec.Command("resize2fs", st.DevicePath).CombinedOutput(); err != nil {
				return nil, status.Errorf(codes.Internal, "resize2fs %s failed: %v (%s)", st.DevicePath, err, string(out))
			}
		}
	}
	return &csipb.NodeExpandVolumeResponse{CapacityBytes: reqBytes}, nil
}

func (d *Driver) NodeGetVolumeStats(_ context.Context, req *csipb.NodeGetVolumeStatsRequest) (*csipb.NodeGetVolumeStatsResponse, error) {
	volID := strings.TrimSpace(req.GetVolumeId())
	volPath := strings.TrimSpace(req.GetVolumePath())
	if volID == "" || volPath == "" {
		return nil, status.Error(codes.InvalidArgument, "volume_id and volume_path are required")
	}
	if _, err := os.Stat(volPath); os.IsNotExist(err) {
		return nil, status.Errorf(codes.NotFound, "volume_path %q not found", volPath)
	}
	var st syscall.Statfs_t
	if err := syscall.Statfs(volPath, &st); err != nil {
		return nil, status.Errorf(codes.Internal, "statfs %s: %v", volPath, err)
	}
	total := int64(st.Blocks) * int64(st.Bsize)
	avail := int64(st.Bavail) * int64(st.Bsize)
	used := total - int64(st.Bfree)*int64(st.Bsize)
	return &csipb.NodeGetVolumeStatsResponse{
		Usage: []*csipb.VolumeUsage{
			{
				Unit:      csipb.VolumeUsage_BYTES,
				Total:     total,
				Available: avail,
				Used:      used,
			},
			{
				Unit:      csipb.VolumeUsage_INODES,
				Total:     int64(st.Files),
				Available: int64(st.Ffree),
				Used:      int64(st.Files - st.Ffree),
			},
		},
	}, nil
}

// Linux block formatting and mounting helpers

func formatIfNeeded(device, fsType string) error {
	out, err := exec.Command("blkid", "-o", "value", "-s", "TYPE", device).CombinedOutput()
	if err == nil && strings.TrimSpace(string(out)) != "" {
		return nil
	}
	switch fsType {
	case "xfs":
		if out, err := exec.Command("mkfs.xfs", "-f", device).CombinedOutput(); err != nil {
			return fmt.Errorf("mkfs.xfs: %v (%s)", err, strings.TrimSpace(string(out)))
		}
	default:
		if out, err := exec.Command("mkfs.ext4", "-F", "-m", "0", device).CombinedOutput(); err != nil {
			return fmt.Errorf("mkfs.ext4: %v (%s)", err, strings.TrimSpace(string(out)))
		}
	}
	return nil
}

func mountDevice(source, target, fsType string, opts []string) error {
	args := []string{}
	if fsType != "" {
		args = append(args, "-t", fsType)
	}
	if len(opts) > 0 {
		args = append(args, "-o", strings.Join(opts, ","))
	}
	args = append(args, source, target)
	if out, err := exec.Command("mount", args...).CombinedOutput(); err != nil {
		return fmt.Errorf("mount %v: %v (%s)", args, err, strings.TrimSpace(string(out)))
	}
	return nil
}

func unmountPath(target string) error {
	if out, err := exec.Command("umount", target).CombinedOutput(); err != nil {
		return fmt.Errorf("umount %s: %v (%s)", target, err, strings.TrimSpace(string(out)))
	}
	return nil
}

func mountNFS(server, port, target string) error {
	source := fmt.Sprintf("%s:/", server)
	opts := fmt.Sprintf("vers=3,proto=tcp,nolock,port=%s,mountport=%s,addr=%s,hard,timeo=60,retrans=3", port, port, server)
	if err := syscall.Mount(source, target, "nfs", 0, opts); err != nil {
		return fmt.Errorf("syscall.Mount nfs %s (%s): %w", source, opts, err)
	}
	return nil
}

func isMountPoint(path string) bool {
	cmd := exec.Command("mountpoint", "-q", path)
	return cmd.Run() == nil
}
