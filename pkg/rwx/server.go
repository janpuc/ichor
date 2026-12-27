// Package rwx implements native ReadWriteMany (RWX) support for ichor by
// running a lightweight embedded NFSv3 server inside a dedicated per-volume
// share-manager pod backed by a replicated ichor block volume.
package rwx

import (
	"context"
	"fmt"
	"log"
	"net"
	"os"
	"os/exec"
	"strings"
	"time"

	"github.com/go-git/go-billy/v5"
	"github.com/go-git/go-billy/v5/osfs"
	nfs "github.com/willscott/go-nfs"
	nfshelper "github.com/willscott/go-nfs/helpers"

	"github.com/janpuc/ichor/pkg/engineclient"
)

type unixAuthHandler struct {
	nfs.Handler
}

func (u *unixAuthHandler) Mount(ctx context.Context, conn net.Conn, req nfs.MountRequest) (nfs.MountStatus, billy.Filesystem, []nfs.AuthFlavor) {
	st, fs, _ := u.Handler.Mount(ctx, conn, req)
	return st, fs, []nfs.AuthFlavor{nfs.AuthFlavorUnix, nfs.AuthFlavorNull}
}

type ServerConfig struct {
	VolumeID   string
	Pool       string
	SizeBytes  uint64
	FSType     string
	EngineSock string
	RemoteHost string
	RemotePort uint16
	ExportDir  string
	ListenAddr string
}

// RunShareServer attaches the backing ichor block volume, formats and mounts it
// locally at ExportDir, and serves it over NFSv3 (TCP port 2049) until ctx ends.
func RunShareServer(ctx context.Context, cfg ServerConfig) error {
	if cfg.ExportDir == "" {
		cfg.ExportDir = "/export"
	}
	if cfg.ListenAddr == "" {
		cfg.ListenAddr = ":2049"
	}
	if cfg.FSType == "" {
		cfg.FSType = "ext4"
	}

	eng := engineclient.NewUnix(cfg.EngineSock)

	// Wait briefly for the node's local ichor-engine socket to be ready
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := eng.Ping(ctx); err == nil {
			break
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(250 * time.Millisecond):
		}
	}

	// Attach locally if this node holds a replica, or transparently via remote attach otherwise
	att, err := eng.AttachVolume(ctx, cfg.VolumeID, cfg.SizeBytes, "", 0)
	if err != nil && cfg.RemoteHost != "" && cfg.RemotePort > 0 {
		att, err = eng.AttachVolume(ctx, cfg.VolumeID, cfg.SizeBytes, cfg.RemoteHost, cfg.RemotePort)
	}
	if err != nil {
		return fmt.Errorf("attach backing volume %s: %w", cfg.VolumeID, err)
	}
	log.Printf("ichor-share: attached %s at %s", cfg.VolumeID, att.DevicePath)

	defer func() {
		dctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = exec.Command("sync").Run()
		if out, uerr := exec.Command("umount", cfg.ExportDir).CombinedOutput(); uerr != nil {
			log.Printf("ichor-share: umount %s: %v (%s)", cfg.ExportDir, uerr, strings.TrimSpace(string(out)))
		}
		if derr := eng.DetachVolume(dctx, cfg.VolumeID); derr != nil {
			log.Printf("ichor-share: detach %s: %v", cfg.VolumeID, derr)
		}
	}()

	if err := ensureFormatted(att.DevicePath, cfg.FSType); err != nil {
		return err
	}
	if err := os.MkdirAll(cfg.ExportDir, 0o777); err != nil {
		return fmt.Errorf("mkdir export dir: %w", err)
	}
	if out, err := exec.Command("mount", "-t", cfg.FSType, att.DevicePath, cfg.ExportDir).CombinedOutput(); err != nil {
		return fmt.Errorf("mount %s -> %s: %v (%s)", att.DevicePath, cfg.ExportDir, err, strings.TrimSpace(string(out)))
	}
	_ = os.Chmod(cfg.ExportDir, 0o777)

	lis, err := net.Listen("tcp", cfg.ListenAddr)
	if err != nil {
		return fmt.Errorf("listen nfs %s: %w", cfg.ListenAddr, err)
	}
	go func() {
		<-ctx.Done()
		_ = lis.Close()
	}()

	bfs := osfs.New(cfg.ExportDir)
	base := &unixAuthHandler{Handler: nfshelper.NewNullAuthHandler(bfs)}
	handler := nfshelper.NewCachingHandler(base, 4096)
	log.Printf("ichor-share: serving NFSv3 for volume=%s dir=%s addr=%s", cfg.VolumeID, cfg.ExportDir, cfg.ListenAddr)
	if err := nfs.Serve(lis, handler); err != nil && ctx.Err() == nil {
		return err
	}
	return nil
}

func ensureFormatted(device, fsType string) error {
	out, err := exec.Command("blkid", "-o", "value", "-s", "TYPE", device).CombinedOutput()
	if err == nil && strings.TrimSpace(string(out)) != "" {
		return nil
	}
	switch fsType {
	case "xfs":
		if out, err := exec.Command("mkfs.xfs", "-f", device).CombinedOutput(); err != nil {
			return fmt.Errorf("mkfs.xfs %s: %v (%s)", device, err, strings.TrimSpace(string(out)))
		}
	default:
		if out, err := exec.Command("mkfs.ext4", "-F", "-m", "0", device).CombinedOutput(); err != nil {
			return fmt.Errorf("mkfs.ext4 %s: %v (%s)", device, err, strings.TrimSpace(string(out)))
		}
	}
	return nil
}
