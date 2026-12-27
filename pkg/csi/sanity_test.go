package csi_test

import (
	"context"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/kubernetes-csi/csi-test/v5/pkg/sanity"

	"github.com/janpuc/ichor/pkg/api/v1alpha1"
	"github.com/janpuc/ichor/pkg/csi"
	"github.com/janpuc/ichor/pkg/engineclient"
)

func buildEngineBinary(t *testing.T) string {
	t.Helper()
	if bin := os.Getenv("ICHOR_ENGINE_BIN"); bin != "" {
		return bin
	}
	out := filepath.Join(t.TempDir(), "ichor-engine")
	repoRoot, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatalf("resolve repo root: %v", err)
	}
	cmd := exec.Command("blood", "build", "ichor_engine.main", "-o", out)
	cmd.Dir = repoRoot
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build ichor-engine: %v\n%s", err, string(output))
	}
	return out
}

func TestCSISanityAgainstRealBloodEngine(t *testing.T) {
	engineBin := buildEngineBinary(t)
	workDir := t.TempDir()
	poolDir := filepath.Join(workDir, "pool")
	engineSock := filepath.Join(workDir, "engine.sock")
	csiSock := filepath.Join(workDir, "csi.sock")

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Start the real Blood ichor-engine daemon
	engCmd := exec.CommandContext(
		ctx,
		engineBin,
		"daemon",
		"--pool", poolDir,
		"--sock", engineSock,
		"--repl-addr", "127.0.0.1:0",
		"--metrics-addr", "127.0.0.1:0",
		"--node-name", "sanity-node",
	)
	engCmd.Stdout = os.Stdout
	engCmd.Stderr = os.Stderr
	if err := engCmd.Start(); err != nil {
		t.Fatalf("start ichor-engine: %v", err)
	}
	defer func() {
		_ = engCmd.Process.Signal(os.Interrupt)
		_ = engCmd.Wait()
	}()

	engCli := engineclient.NewUnix(engineSock)
	ready := false
	for i := 0; i < 60; i++ {
		if _, err := engCli.Ping(ctx); err == nil {
			ready = true
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if !ready {
		t.Fatalf("ichor-engine failed to become ready on %s", engineSock)
	}

	// Verify HTTP node agent bridge works cleanly too
	agentSrv := httptest.NewServer(csi.NewNodeAgentHandler(map[string]*engineclient.Client{"default": engCli}))
	defer agentSrv.Close()

	drv := csi.NewDriver(csi.Config{
		Endpoint:      "unix://" + csiSock,
		NodeID:        "sanity-node",
		Mode:          "all",
		EngineSock:    engineSock,
		SimulateMount: true,
		StaticPeers: []csi.NodePeer{
			{
				NodeName:     "sanity-node",
				AgentAddress: agentSrv.URL,
				ReplHost:     "127.0.0.1",
				ReplPort:     7420,
				Client:       engineclient.NewHTTP(agentSrv.URL),
			},
		},
	})
	go func() {
		_ = drv.Run(ctx)
	}()
	defer drv.Stop()

	for i := 0; i < 40; i++ {
		if _, err := os.Stat(csiSock); err == nil {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}

	cfg := sanity.NewTestConfig()
	cfg.Address = "unix://" + csiSock
	cfg.TargetPath = filepath.Join(workDir, "target")
	cfg.StagingPath = filepath.Join(workDir, "staging")
	cfg.TestVolumeSize = 16 * 1024 * 1024
	cfg.TestVolumeExpandSize = 32 * 1024 * 1024
	cfg.RemoveTargetPath = func(p string) error { return os.RemoveAll(p) }
	cfg.RemoveStagingPath = func(p string) error { return os.RemoveAll(p) }

	sanity.Test(t, cfg)
}

func TestZeroChurnCRDStoreNoOpWithoutDyn(t *testing.T) {
	store := v1alpha1.NewStore(nil, "ichor-system")
	if err := store.UpsertVolume(context.Background(), "vol-1", v1alpha1.IchorVolumeSpec{VolumeID: "vol-1"}, v1alpha1.IchorVolumeStatus{Phase: "Ready"}); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if store.PatchWrites != 0 {
		t.Fatalf("expected 0 patch writes with nil dyn, got %d", store.PatchWrites)
	}
}
