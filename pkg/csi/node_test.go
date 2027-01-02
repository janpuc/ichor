package csi

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

type fakeFormatProbes struct {
	mountPath string
	mountErr  error

	blkidFS       string
	blkidExit     int
	blkidErr      error
	blkidCalls    int
	blkidFailOnce bool

	header    []byte
	headerErr error

	mkfsCalls int
	mkfsErr   error
}

func (f *fakeFormatProbes) findMount(_ string) (string, error) {
	return f.mountPath, f.mountErr
}

func (f *fakeFormatProbes) runBlkid(_ context.Context, _ string) (string, int, error) {
	f.blkidCalls++
	if f.blkidFailOnce && f.blkidCalls == 1 {
		return "", -1, errors.New("signal: killed")
	}
	return f.blkidFS, f.blkidExit, f.blkidErr
}

func (f *fakeFormatProbes) readHeaderExclusive(_ string, _ int) ([]byte, error) {
	if f.headerErr != nil {
		return nil, f.headerErr
	}
	return f.header, nil
}

func (f *fakeFormatProbes) runMkfs(_ context.Context, _, _ string) error {
	f.mkfsCalls++
	return f.mkfsErr
}

func TestFormatIfNeededRefusesMountedOrErroredOrNonZeroDevice(t *testing.T) {
	ctx := context.Background()
	zeroHdr := make([]byte, formatProbeHeaderBytes)

	t.Run("already formatted ext4 skips mkfs", func(t *testing.T) {
		p := &fakeFormatProbes{blkidFS: "ext4", blkidExit: 0}
		if err := formatIfNeededWithProbes(ctx, "/dev/ublkb14", "ext4", p); err != nil {
			t.Fatalf("expected nil, got %v", err)
		}
		if p.mkfsCalls != 0 {
			t.Fatalf("mkfs must not be called on existing ext4, got %d", p.mkfsCalls)
		}
	})

	t.Run("device already mounted refuses mkfs", func(t *testing.T) {
		p := &fakeFormatProbes{
			mountPath: "/var/lib/kubelet/plugins/kubernetes.io/csi/ichor.janpuc.com/abc/globalmount",
			blkidExit: 2,
			blkidErr:  errors.New("exit status 2"),
			header:    zeroHdr,
		}
		err := formatIfNeededWithProbes(ctx, "/dev/ublkb14", "ext4", p)
		if err == nil || !strings.Contains(err.Error(), "already mounted") {
			t.Fatalf("expected already mounted error, got %v", err)
		}
		if p.mkfsCalls != 0 {
			t.Fatalf("mkfs must never run on mounted device")
		}
	})

	t.Run("blkid IO error or exit code 1 fails closed", func(t *testing.T) {
		p := &fakeFormatProbes{
			blkidExit: 1,
			blkidErr:  errors.New("exit status 1"),
			header:    zeroHdr,
		}
		err := formatIfNeededWithProbes(ctx, "/dev/ublkb14", "ext4", p)
		if err == nil || !strings.Contains(err.Error(), "blkid probe failed") {
			t.Fatalf("expected blkid probe failed error, got %v", err)
		}
		if p.mkfsCalls != 0 {
			t.Fatalf("mkfs must never run when blkid fails with non-2 exit code")
		}
	})

	t.Run("blkid exit 0 with empty fsType fails closed", func(t *testing.T) {
		p := &fakeFormatProbes{blkidFS: "", blkidExit: 0}
		err := formatIfNeededWithProbes(ctx, "/dev/ublkb14", "ext4", p)
		if err == nil {
			t.Fatalf("expected error on ambiguous empty blkid output")
		}
		if p.mkfsCalls != 0 {
			t.Fatalf("mkfs must never run on ambiguous empty blkid output")
		}
	})

	t.Run("blkid exit 2 with EBUSY exclusive open fails closed", func(t *testing.T) {
		p := &fakeFormatProbes{
			blkidExit: 2,
			blkidErr:  errors.New("exit status 2"),
			headerErr: errors.New("device or resource busy"),
		}
		err := formatIfNeededWithProbes(ctx, "/dev/ublkb14", "ext4", p)
		if err == nil || !strings.Contains(err.Error(), "busy") {
			t.Fatalf("expected busy error, got %v", err)
		}
		if p.mkfsCalls != 0 {
			t.Fatalf("mkfs must never run when exclusive open fails")
		}
	})

	t.Run("blkid exit 2 with non-zero superblock bytes refuses mkfs", func(t *testing.T) {
		nonZero := make([]byte, formatProbeHeaderBytes)
		// ext4 superblock magic 0xEF53 at offset 1024 + 0x38
		nonZero[1024+0x38] = 0x53
		nonZero[1024+0x39] = 0xEF
		p := &fakeFormatProbes{
			blkidExit: 2,
			blkidErr:  errors.New("exit status 2"),
			header:    nonZero,
		}
		err := formatIfNeededWithProbes(ctx, "/dev/ublkb14", "ext4", p)
		if err == nil || !strings.Contains(err.Error(), "non-zero byte") {
			t.Fatalf("expected non-zero byte refusal, got %v", err)
		}
		if p.mkfsCalls != 0 {
			t.Fatalf("mkfs must never overwrite a non-zero device")
		}
	})

	t.Run("brand new blank device formats cleanly", func(t *testing.T) {
		p := &fakeFormatProbes{
			blkidExit: 2,
			blkidErr:  errors.New("exit status 2"),
			header:    zeroHdr,
		}
		if err := formatIfNeededWithProbes(ctx, "/dev/ublkb14", "ext4", p); err != nil {
			t.Fatalf("expected blank device to format cleanly, got %v", err)
		}
		if p.mkfsCalls != 1 {
			t.Fatalf("expected exactly 1 mkfs call, got %d", p.mkfsCalls)
		}
	})

	t.Run("transient blkid SIGKILL retries once and succeeds without formatting", func(t *testing.T) {
		p := &fakeFormatProbes{
			blkidFailOnce: true,
			blkidFS:       "ext4",
			blkidExit:     0,
		}
		if err := formatIfNeededWithProbes(ctx, "/dev/ublkb21", "ext4", p); err != nil {
			t.Fatalf("expected retry to detect ext4 cleanly, got %v", err)
		}
		if p.blkidCalls != 2 || p.mkfsCalls != 0 {
			t.Fatalf("expected 2 blkid calls and 0 mkfs calls, got blkid=%d mkfs=%d", p.blkidCalls, p.mkfsCalls)
		}
	})

	t.Run("persistent blkid SIGKILL fails closed as transient error without formatting", func(t *testing.T) {
		p := &fakeFormatProbes{
			blkidExit: -1,
			blkidErr:  errors.New("signal: killed"),
			header:    zeroHdr,
		}
		err := formatIfNeededWithProbes(ctx, "/dev/ublkb21", "ext4", p)
		if !errors.Is(err, errBlkidTransient) {
			t.Fatalf("expected errBlkidTransient, got %v", err)
		}
		if p.blkidCalls != 2 || p.mkfsCalls != 0 {
			t.Fatalf("expected 2 blkid attempts and 0 mkfs calls, got blkid=%d mkfs=%d", p.blkidCalls, p.mkfsCalls)
		}
	})
}

func TestFindDeviceMount(t *testing.T) {
	dir := t.TempDir()
	mounts := filepath.Join(dir, "mounts")
	content := strings.Join([]string{
		"overlay / overlay rw 0 0",
		"/dev/ublkb14 /var/lib/kubelet/plugins/ichor/globalmount ext4 rw,relatime,discard 0 0",
	}, "\n") + "\n"
	if err := os.WriteFile(mounts, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}

	mp, err := findDeviceMount(mounts, "/dev/ublkb14")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if mp != "/var/lib/kubelet/plugins/ichor/globalmount" {
		t.Fatalf("expected mountpoint match, got %q", mp)
	}

	mp2, err := findDeviceMount(mounts, "/dev/ublkb99")
	if err != nil || mp2 != "" {
		t.Fatalf("expected empty mountpoint for unmounted device, got mp=%q err=%v", mp2, err)
	}
}
