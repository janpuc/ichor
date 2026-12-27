package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/rest"

	"github.com/janpuc/ichor/pkg/api/v1alpha1"
	"github.com/janpuc/ichor/pkg/csi"
	"github.com/janpuc/ichor/pkg/engineclient"
)

func main() {
	var (
		mode        = flag.String("mode", "node", "driver mode: controller, node, or all")
		endpoint    = flag.String("endpoint", "unix:///csi/csi.sock", "CSI gRPC endpoint")
		nodeID      = flag.String("node-id", os.Getenv("NODE_NAME"), "Kubernetes node name")
		podIP       = flag.String("pod-ip", os.Getenv("POD_IP"), "Node agent pod IP address")
		replHost    = flag.String("repl-host", os.Getenv("HOST_IP"), "Node replication IP address advertised to peers")
		engineSock  = flag.String("engine-sock", "/var/run/ichor/engine.sock", "Blood ichor-engine Unix socket path")
		poolPath    = flag.String("pool-path", "/var/lib/ichor/pool", "Configured pool path for IchorNode registration")
		poolMode    = flag.String("pool-mode", "auto", "Configured pool mode (auto, dir, block)")
		agentAddr   = flag.String("agent-addr", ":7421", "Node HTTP RPC bridge listen address")
		replPort    = flag.Int("repl-port", 7420, "Engine TCP replication port advertised to peers")
		metricsAddr = flag.String("metrics-addr", ":9421", "Prometheus metrics HTTP listen address")
		namespace   = flag.String("namespace", "ichor-system", "Namespace for ichor resources")
		simMount    = flag.Bool("simulate-mount", false, "Simulate mount/ublk for unprivileged testing")
	)
	flag.Parse()

	if *nodeID == "" {
		if h, err := os.Hostname(); err == nil {
			*nodeID = h
		} else {
			*nodeID = "local"
		}
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	var dyn dynamic.Interface
	if cfg, err := rest.InClusterConfig(); err == nil {
		if c, err := dynamic.NewForConfig(cfg); err == nil {
			dyn = c
		} else {
			log.Printf("ichor-csi: dynamic client init failed (continuing without CRDs): %v", err)
		}
	}
	crdStore := v1alpha1.NewStore(dyn, *namespace)

	engSock := *engineSock
	if *mode == "controller" {
		engSock = ""
	}
	drv := csi.NewDriver(csi.Config{
		Endpoint:      *endpoint,
		NodeID:        *nodeID,
		Mode:          *mode,
		EngineSock:    engSock,
		SimulateMount: *simMount,
		CRDStore:      crdStore,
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

	// In node mode, expose HTTP bridge to local Blood ichor-engine and register IchorNode once
	if *mode == "node" || *mode == "all" {
		eng := engineclient.NewUnix(*engineSock)
		waitForEngine(ctx, eng)

		if *agentAddr != "" {
			agentSrv := &http.Server{
				Addr:    *agentAddr,
				Handler: csi.NewNodeAgentHandler(eng),
			}
			go func() {
				log.Printf("ichor-csi: node HTTP agent bridge listening on %s", *agentAddr)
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
		go registerNodeLoop(ctx, crdStore, eng, *nodeID, *podIP, *replHost, *poolPath, *poolMode, *replPort)
	}

	if *mode == "controller" {
		_ = drv.RefreshPeersFromCRDs(ctx)
		_ = drv.HydrateFromCRDs(ctx)
	}

	log.Printf("ichor-csi: starting mode=%s node=%s endpoint=%s", *mode, *nodeID, *endpoint)
	if err := drv.Run(ctx); err != nil {
		log.Fatalf("ichor-csi: server failed: %v", err)
	}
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
	crds *v1alpha1.Store,
	eng *engineclient.Client,
	nodeID, podIP, replHost, poolPath, poolMode string,
	replPort int,
) {
	if podIP == "" {
		podIP = "127.0.0.1"
	}
	if replHost == "" {
		replHost = podIP
	}
	spec := v1alpha1.IchorNodeSpec{
		NodeName:     nodeID,
		PoolPath:     poolPath,
		PoolMode:     poolMode,
		AgentAddress: fmt.Sprintf("http://%s:7421", podIP),
		ReplAddress:  fmt.Sprintf("%s:%d", replHost, replPort),
	}
	syncOnce := func() {
		ping, pingErr := eng.Ping(ctx)
		info, infoErr := eng.PoolInfo(ctx)
		st := v1alpha1.IchorNodeStatus{
			Ready:         pingErr == nil && infoErr == nil,
			UblkAvailable: ping.UblkAvailable,
			// Quantize capacity to 1 GiB steps to prevent zero-churn drift writes
			CapacityBytes: (info.CapacityBytes >> 30) << 30,
		}
		if pingErr != nil {
			st.Message = pingErr.Error()
		} else if infoErr != nil {
			st.Message = infoErr.Error()
		}
		if err := crds.UpsertNode(ctx, nodeID, spec, st); err != nil {
			log.Printf("ichor-csi: upsert IchorNode %s: %v", nodeID, err)
		}
	}

	syncOnce()
	ticker := time.NewTicker(60 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			// UpsertNode skips etcd write completely unless Ready, UblkAvailable, or quantized capacity changed
			syncOnce()
		}
	}
}
