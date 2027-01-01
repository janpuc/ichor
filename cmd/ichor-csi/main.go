package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/leaderelection"
	"k8s.io/client-go/tools/leaderelection/resourcelock"

	"github.com/janpuc/ichor/pkg/api/v1alpha1"
	"github.com/janpuc/ichor/pkg/csi"
	"github.com/janpuc/ichor/pkg/engineclient"
	"github.com/janpuc/ichor/pkg/rwx"
)

type poolSpec struct {
	Name     string
	SockPath string
	ReplPort int
	PoolPath string
	PoolMode string
}

func main() {
	var (
		mode        = flag.String("mode", "node", "driver mode: controller, node, share-server, or all")
		endpoint    = flag.String("endpoint", "unix:///csi/csi.sock", "CSI gRPC endpoint")
		nodeID      = flag.String("node-id", os.Getenv("NODE_NAME"), "Kubernetes node name")
		podIP       = flag.String("pod-ip", os.Getenv("POD_IP"), "Node agent pod IP address")
		replHost    = flag.String("repl-host", os.Getenv("HOST_IP"), "Node replication IP address advertised to peers")
		engineSock  = flag.String("engine-sock", "/var/run/ichor/engine.sock", "Blood ichor-engine Unix socket path")
		poolsFlag   = flag.String("pools", "", "Comma-separated named pools: name=sock:replPort:poolPath:poolMode")
		poolPath    = flag.String("pool-path", "/var/lib/ichor/pool", "Configured pool path for IchorNode registration")
		poolMode    = flag.String("pool-mode", "auto", "Configured pool mode (auto, dir, block)")
		agentAddr   = flag.String("agent-addr", ":7421", "Node HTTP RPC bridge listen address")
		replPort    = flag.Int("repl-port", 7420, "Engine TCP replication port advertised to peers")
		metricsAddr = flag.String("metrics-addr", ":9421", "Prometheus metrics HTTP listen address")
		namespace   = flag.String("namespace", "ichor-system", "Namespace for ichor resources")
		shareImage               = flag.String("share-image", os.Getenv("ICHOR_SHARE_IMAGE"), "Container image for RWX NFS share-manager pods")
		simMount                 = flag.Bool("simulate-mount", false, "Simulate mount/ublk for unprivileged testing")
		autoLocalize             = flag.Bool("auto-localize", true, "Automatically hydrate and live-localize persistent remote-attached volumes")
		autoLocalizeAfter        = flag.Duration("auto-localize-after", 10*time.Minute, "Dwell time a volume must stay remote-attached before background localization starts")
		autoLocalizeTrim         = flag.Bool("auto-localize-trim", true, "Automatically trim excess standby replicas after localization cooldown")
		autoLocalizeTrimAfter    = flag.Duration("auto-localize-trim-after", 1*time.Hour, "Cooldown after live localization before trimming an excess standby replica")
		autoLocalizeMaxPoolUsage = flag.Float64("auto-localize-max-pool-usage", 0.75, "Maximum projected pool usage ratio (0-1) allowed when auto-localizing onto a node")
		autoLocalizeMaxConc      = flag.Int("auto-localize-max-concurrent", 1, "Maximum concurrent background auto-localize transfers cluster-wide")

		// share-server flags (used when --mode=share-server for RWX PVCs)
		volID      = flag.String("volume-id", "", "Backing ichor volume ID for share-server mode")
		poolName   = flag.String("pool", "default", "Backing ichor pool name for share-server mode")
		sizeBytes  = flag.Uint64("size-bytes", 0, "Backing volume size in bytes for share-server mode")
		fsType     = flag.String("fs-type", "ext4", "Filesystem type for share-server mode")
		remoteHost = flag.String("remote-host", "", "Fallback primary host for remote attach")
		remotePort = flag.Int("remote-port", 7420, "Fallback primary replication port")
		exportDir  = flag.String("export-dir", "/export", "Mount and NFS export directory")
		nfsAddr    = flag.String("nfs-addr", ":2049", "NFSv3 TCP listen address")
	)
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if *mode == "share-server" {
		if *volID == "" {
			log.Fatal("ichor-share: --volume-id is required in share-server mode")
		}
		err := rwx.RunShareServer(ctx, rwx.ServerConfig{
			VolumeID:   *volID,
			Pool:       *poolName,
			SizeBytes:  *sizeBytes,
			FSType:     *fsType,
			EngineSock: *engineSock,
			RemoteHost: *remoteHost,
			RemotePort: uint16(*remotePort),
			ExportDir:  *exportDir,
			ListenAddr: *nfsAddr,
		})
		if err != nil {
			log.Fatalf("ichor-share: %v", err)
		}
		return
	}

	if *nodeID == "" {
		if h, err := os.Hostname(); err == nil {
			*nodeID = h
		} else {
			*nodeID = "local"
		}
	}

	var dyn dynamic.Interface
	var kubeClient kubernetes.Interface
	if cfg, err := rest.InClusterConfig(); err == nil {
		if c, err := dynamic.NewForConfig(cfg); err == nil {
			dyn = c
		} else {
			log.Printf("ichor-csi: dynamic client init failed (continuing without CRDs): %v", err)
		}
		if kc, err := kubernetes.NewForConfig(cfg); err == nil {
			kubeClient = kc
		}
	}
	crdStore := v1alpha1.NewStore(dyn, *namespace)

	var shareMgr *rwx.ShareManager
	if (*mode == "controller" || *mode == "all") && dyn != nil {
		shareMgr = rwx.NewShareManager(dyn, *namespace, *shareImage)
	}

	poolSpecs := parsePools(*poolsFlag, *engineSock, *replPort, *poolPath, *poolMode)
	poolSockets := make(map[string]string, len(poolSpecs))
	for _, ps := range poolSpecs {
		poolSockets[ps.Name] = ps.SockPath
	}

	engSock := *engineSock
	if len(poolSpecs) > 0 && poolSpecs[0].SockPath != "" {
		engSock = poolSpecs[0].SockPath
	}
	if *mode == "controller" {
		engSock = ""
		poolSockets = nil
	}
	drv := csi.NewDriver(csi.Config{
		Endpoint:      *endpoint,
		NodeID:        *nodeID,
		Mode:          *mode,
		EngineSock:    engSock,
		PoolSockets:   poolSockets,
		SimulateMount: *simMount,
		CRDStore:     crdStore,
		ShareManager: shareMgr,
		AutoLocalize: csi.AutoLocalizeConfig{
			Enabled:         *autoLocalize,
			DwellAfter:      *autoLocalizeAfter,
			TrimEnabled:     *autoLocalizeTrim,
			TrimAfter:       *autoLocalizeTrimAfter,
			MaxPoolUsage:    *autoLocalizeMaxPoolUsage,
			MaxConcurrent:   *autoLocalizeMaxConc,
			MaxDeltaExtents: 512,
		},
	})

	// Expose Prometheus metrics and healthz
	if *metricsAddr != "" {
		mux := http.NewServeMux()
		mux.Handle("/metrics", drv.Metrics())
		mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte("ok\n"))
		})
		srv := &http.Server{Addr: *metricsAddr, Handler: mux}
		go func() {
			log.Printf("ichor-csi: metrics listening on %s", *metricsAddr)
			if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
				log.Printf("ichor-csi: metrics server error: %v", err)
			}
		}()
		defer func() {
			sctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			_ = srv.Shutdown(sctx)
		}()
	}

	// In node mode, expose multi-pool HTTP bridge to local Blood ichor-engine daemons and register IchorNode once
	if *mode == "node" || *mode == "all" {
		poolClients := make(map[string]*engineclient.Client, len(poolSpecs))
		for _, ps := range poolSpecs {
			c := engineclient.NewUnix(ps.SockPath)
			poolClients[ps.Name] = c
			waitForEngine(ctx, c)
		}

		if *agentAddr != "" {
			agentSrv := &http.Server{
				Addr:    *agentAddr,
				Handler: csi.NewNodeAgentHandler(poolClients),
			}
			go func() {
				log.Printf("ichor-csi: node HTTP agent bridge listening on %s (pools=%d)", *agentAddr, len(poolClients))
				if err := agentSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
					log.Printf("ichor-csi: agent HTTP error: %v", err)
				}
			}()
			defer func() {
				sctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
				defer cancel()
				_ = agentSrv.Shutdown(sctx)
			}()
		}

		// Zero-churn node registration: register once on startup and only re-patch on real state change
		go registerNodeLoop(ctx, kubeClient, crdStore, poolClients, poolSpecs, *nodeID, *podIP, *replHost)

		// Maintain /var/run/ichor/node-draining while Kubernetes Node.Spec.Unschedulable
		// is true (e.g. during talosctl upgrade / kubectl drain) so ichor-engine deletes
		// ublk devices on SIGTERM instead of leaving them quiesced during OS unmount.
		if kubeClient != nil {
			go watchNodeDrainMarker(ctx, kubeClient, *nodeID, "/var/run/ichor/node-draining")
		}
	}

	if *mode == "controller" {
		_ = drv.RefreshPeersFromCRDs(ctx)
		_ = drv.HydrateFromCRDs(ctx)
		go runWitnessWithLeaderElection(ctx, kubeClient, *namespace, *nodeID, drv)
	}

	log.Printf("ichor-csi: starting mode=%s node=%s endpoint=%s", *mode, *nodeID, *endpoint)
	if err := drv.Run(ctx); err != nil {
		log.Fatalf("ichor-csi: server failed: %v", err)
	}
}

func parsePools(raw, defaultSock string, defaultPort int, defaultPath, defaultMode string) []poolSpec {
	if strings.TrimSpace(raw) == "" {
		return []poolSpec{{
			Name:     csi.DefaultPoolName,
			SockPath: defaultSock,
			ReplPort: defaultPort,
			PoolPath: defaultPath,
			PoolMode: defaultMode,
		}}
	}
	var out []poolSpec
	for _, entry := range strings.Split(raw, ",") {
		entry = strings.TrimSpace(entry)
		if entry == "" {
			continue
		}
		kv := strings.SplitN(entry, "=", 2)
		if len(kv) != 2 {
			continue
		}
		parts := strings.Split(kv[1], ":")
		ps := poolSpec{
			Name:     strings.TrimSpace(kv[0]),
			SockPath: parts[0],
			ReplPort: defaultPort,
			PoolPath: defaultPath,
			PoolMode: defaultMode,
		}
		if len(parts) >= 2 {
			if p, err := strconv.Atoi(parts[1]); err == nil && p > 0 {
				ps.ReplPort = p
			}
		}
		if len(parts) >= 3 && parts[2] != "" {
			ps.PoolPath = parts[2]
		}
		if len(parts) >= 4 && parts[3] != "" {
			ps.PoolMode = parts[3]
		}
		out = append(out, ps)
	}
	if len(out) == 0 {
		return []poolSpec{{
			Name:     csi.DefaultPoolName,
			SockPath: defaultSock,
			ReplPort: defaultPort,
			PoolPath: defaultPath,
			PoolMode: defaultMode,
		}}
	}
	return out
}

func waitForEngine(ctx context.Context, eng *engineclient.Client) {
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := eng.Ping(ctx); err == nil {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(250 * time.Millisecond):
		}
	}
	log.Printf("ichor-csi: warning: ichor-engine did not answer ping within 30s, continuing")
}

func registerNodeLoop(
	ctx context.Context,
	kc kubernetes.Interface,
	crds *v1alpha1.Store,
	poolClients map[string]*engineclient.Client,
	poolSpecs []poolSpec,
	nodeID, podIP, replHost string,
) {
	if podIP == "" {
		podIP = "127.0.0.1"
	}
	if replHost == "" {
		replHost = podIP
	}
	first := poolSpecs[0]
	nodePools := make([]v1alpha1.IchorNodePool, 0, len(poolSpecs))
	for _, ps := range poolSpecs {
		nodePools = append(nodePools, v1alpha1.IchorNodePool{
			Name:        ps.Name,
			PoolPath:    ps.PoolPath,
			PoolMode:    ps.PoolMode,
			ReplAddress: fmt.Sprintf("%s:%d", replHost, ps.ReplPort),
		})
	}
	spec := v1alpha1.IchorNodeSpec{
		NodeName:     nodeID,
		PoolPath:     first.PoolPath,
		PoolMode:     first.PoolMode,
		AgentAddress: fmt.Sprintf("http://%s:7421", podIP),
		ReplAddress:  fmt.Sprintf("%s:%d", replHost, first.ReplPort),
		Pools:        nodePools,
	}
	primaryEng := poolClients[first.Name]
	syncOnce := func() bool {
		attemptCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		curSpec := spec
		if kc != nil {
			if node, err := kc.CoreV1().Nodes().Get(attemptCtx, nodeID, metav1.GetOptions{}); err == nil && node != nil {
				var disabled []string
				if strings.EqualFold(node.Labels["ichor.janpuc.com/localize"], "false") {
					disabled = append(disabled, "*")
				} else {
					for _, ps := range poolSpecs {
						if strings.EqualFold(node.Labels["ichor.janpuc.com/localize-"+ps.Name], "false") {
							disabled = append(disabled, ps.Name)
						}
					}
				}
				curSpec.LocalizeDisabledPools = disabled
			}
		}
		ping, pingErr := primaryEng.Ping(attemptCtx)
		var totalCap uint64
		var lastErr error
		for _, cli := range poolClients {
			info, err := cli.PoolInfo(attemptCtx)
			if err != nil {
				lastErr = err
				continue
			}
			totalCap += info.CapacityBytes
		}
		st := v1alpha1.IchorNodeStatus{
			Ready:         pingErr == nil && lastErr == nil,
			UblkAvailable: ping.UblkAvailable,
			// Quantize capacity to 1 GiB steps to prevent zero-churn drift writes
			CapacityBytes: (totalCap >> 30) << 30,
		}
		if pingErr != nil {
			st.Message = pingErr.Error()
		} else if lastErr != nil {
			st.Message = lastErr.Error()
		}
		if err := crds.UpsertNode(attemptCtx, nodeID, curSpec, st); err != nil {
			log.Printf("ichor-csi: upsert IchorNode %s: %v", nodeID, err)
			return false
		}
		return pingErr == nil && lastErr == nil
	}

	const (
		initialBackoff = 3 * time.Second
		maxBackoff     = 15 * time.Second
		steadyInterval = 300 * time.Second
	)
	backoff := initialBackoff
	nextDelay := func(ok bool) time.Duration {
		if ok {
			backoff = initialBackoff
			return steadyInterval
		}
		d := backoff
		backoff *= 2
		if backoff > maxBackoff {
			backoff = maxBackoff
		}
		return d
	}

	timer := time.NewTimer(nextDelay(syncOnce()))
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
			timer.Reset(nextDelay(syncOnce()))
		}
	}
}

func watchNodeDrainMarker(ctx context.Context, kc kubernetes.Interface, nodeID, markerPath string) {
	syncMarker := func() {
		gctx, cancel := context.WithTimeout(ctx, 3*time.Second)
		node, err := kc.CoreV1().Nodes().Get(gctx, nodeID, metav1.GetOptions{})
		cancel()
		if err != nil {
			return
		}
		if node.Spec.Unschedulable {
			if _, err := os.Stat(markerPath); os.IsNotExist(err) {
				tmp := markerPath + ".tmp"
				if werr := os.WriteFile(tmp, []byte("unschedulable\n"), 0o644); werr == nil {
					if rerr := os.Rename(tmp, markerPath); rerr == nil {
						log.Printf("ichor-csi: node %s is unschedulable; wrote drain marker %s", nodeID, markerPath)
					} else {
						_ = os.Remove(tmp)
					}
				}
			}
		} else {
			if err := os.Remove(markerPath); err == nil {
				log.Printf("ichor-csi: node %s is schedulable; cleared drain marker %s", nodeID, markerPath)
			}
		}
	}

	syncMarker()
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			syncMarker()
		}
	}
}

func runWitnessWithLeaderElection(
	ctx context.Context,
	kc kubernetes.Interface,
	namespace, identity string,
	drv *csi.Driver,
) {
	if kc == nil {
		drv.StartWitnessLoop(ctx)
		return
	}
	if podName := os.Getenv("POD_NAME"); podName != "" {
		identity = podName
	}
	lock := &resourcelock.LeaseLock{
		LeaseMeta: metav1.ObjectMeta{
			Name:      "ichor-witness-leader",
			Namespace: namespace,
		},
		Client: kc.CoordinationV1(),
		LockConfig: resourcelock.ResourceLockConfig{
			Identity: identity,
		},
	}
	for ctx.Err() == nil {
		leaderelection.RunOrDie(ctx, leaderelection.LeaderElectionConfig{
			Lock:            lock,
			ReleaseOnCancel: true,
			LeaseDuration:   15 * time.Second,
			RenewDeadline:   10 * time.Second,
			RetryPeriod:     3 * time.Second,
			Callbacks: leaderelection.LeaderCallbacks{
				OnStartedLeading: func(lctx context.Context) {
					log.Printf("ichor-witness: acquired leader lease (%s)", identity)
					drv.StartWitnessLoop(lctx)
				},
				OnStoppedLeading: func() {
					log.Printf("ichor-witness: lost leader lease (%s)", identity)
				},
				OnNewLeader: func(newLeader string) {
					if newLeader != "" && newLeader != identity {
						log.Printf("ichor-witness: standby (leader is %s)", newLeader)
					}
				},
			},
		})
		select {
		case <-ctx.Done():
			return
		case <-time.After(2 * time.Second):
		}
	}
}
