package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"sync"
	"text/tabwriter"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"

	"github.com/janpuc/ichor/pkg/api/v1alpha1"
	"github.com/janpuc/ichor/pkg/csi"
	"github.com/janpuc/ichor/pkg/engineclient"
)

func commandTimeout(cmd string, override time.Duration) time.Duration {
	if override < 0 {
		return 0
	}
	if override > 0 {
		return override
	}
	switch cmd {
	case "add-replica", "resync", "evacuate", "drain", "scrub", "gc", "migrate-pv":
		return 30 * time.Minute
	default:
		return 180 * time.Second
	}
}

func main() {
	sock := flag.String("sock", "", "Local ichor-engine Unix socket path (default /var/run/ichor/engine.sock if present)")
	agent := flag.String("agent", "", "Remote ichor node agent HTTP URL (for example http://10.42.0.5:7421)")
	pool := flag.String("pool", "", "Target named storage pool on multi-pool nodes (for example fast, slow)")
	kubeconfig := flag.String("kubeconfig", "", "Path to kubeconfig for cluster-wide commands")
	namespace := flag.String("namespace", "ichor-system", "Namespace containing ichor CRDs")
	timeout := flag.Duration("timeout", 0, "Command timeout (0 = auto: 3m fast / 30m data-transfer, negative = unlimited)")
	asJSON := flag.Bool("json", false, "Output raw JSON")
	flag.Parse()

	args := flag.Args()
	if len(args) == 0 {
		usage()
		os.Exit(2)
	}

	cmd := args[0]
	sub := args[1:]

	ctx := context.Background()
	var cancel context.CancelFunc
	if d := commandTimeout(cmd, *timeout); d > 0 {
		ctx, cancel = context.WithTimeout(ctx, d)
		defer cancel()
	}

	// Cluster-wide management commands always use Kubernetes CRDs + node agents.
	switch cmd {
	case "status":
		store := mustClusterStore(*kubeconfig, *namespace)
		cmdClusterPools(ctx, store, *pool, *asJSON)
		return
	case "add-replica":
		store := mustClusterStore(*kubeconfig, *namespace)
		cmdAddReplica(ctx, store, sub)
		return
	case "remove-replica":
		store := mustClusterStore(*kubeconfig, *namespace)
		cmdRemoveReplica(ctx, store, sub)
		return
	case "evacuate":
		store := mustClusterStore(*kubeconfig, *namespace)
		cmdEvacuateNode(ctx, store, sub)
		return
	case "migrate-pv":
		store, kc := mustClusterClients(*kubeconfig, *namespace)
		cmdMigratePV(ctx, store, kc, sub)
		return
	}

	// Auto-detect cluster mode for pools/volumes when neither --agent nor --sock
	// was passed and no local engine socket exists.
	if *agent == "" && *sock == "" {
		if _, err := os.Stat("/var/run/ichor/engine.sock"); err != nil {
			if store, kerr := tryClusterStore(*kubeconfig, *namespace); kerr == nil && store != nil {
				switch cmd {
				case "pools", "pool":
					cmdClusterPools(ctx, store, *pool, *asJSON)
					return
				case "volumes", "vol":
					cmdClusterVolumes(ctx, store, *asJSON)
					return
				}
			}
		}
	}

	var cli *engineclient.Client
	if *agent != "" {
		cli = engineclient.NewHTTP(*agent).ForPool(*pool)
	} else {
		s := *sock
		if s == "" {
			s = "/var/run/ichor/engine.sock"
		}
		cli = engineclient.NewUnix(s)
	}

	switch cmd {
	case "pools", "pool":
		poolsMap, err := cli.ListPools(ctx)
		must(err)
		if *asJSON {
			printJSON(poolsMap)
			return
		}
		names := make([]string, 0, len(poolsMap))
		for k := range poolsMap {
			names = append(names, k)
		}
		sort.Strings(names)
		tw := tabwriter.NewWriter(os.Stdout, 0, 4, 2, ' ', 0)
		fmt.Fprintln(tw, "NODE\tPOOL\tMODE\tEXTENT\tCAPACITY\tAVAILABLE\tLOGICAL\tPHYSICAL\tRATIO\tVOLS\tSNAPS\tUBLK\tHEALS\tCKSUM_ERR")
		for _, name := range names {
			info := poolsMap[name]
			printPoolRow(tw, info.Node, name, info)
		}
		_ = tw.Flush()

	case "volumes", "vol":
		vols, err := cli.ListVolumes(ctx)
		must(err)
		if *asJSON {
			printJSON(vols)
			return
		}
		tw := tabwriter.NewWriter(os.Stdout, 0, 4, 2, ' ', 0)
		fmt.Fprintln(tw, "VOLUME\tSIZE\tMODE\tEPOCH\tLOGICAL\tPHYSICAL\tRATIO\tDEVICE")
		for _, v := range vols {
			ratio := 1.0
			if v.PhysicalBytes > 0 {
				ratio = float64(v.LogicalBytes) / float64(v.PhysicalBytes)
			}
			dev := v.DevicePath
			if dev == "" {
				dev = "-"
			}
			fmt.Fprintf(tw, "%s\t%s\t%s\t%d\t%s\t%s\t%.2fx\t%s\n",
				v.ID, humanBytes(v.SizeBytes), v.ReplMode, v.Epoch,
				humanBytes(v.LogicalBytes), humanBytes(v.PhysicalBytes), ratio, dev)
		}
		_ = tw.Flush()

	case "snapshots", "snap":
		snaps, err := cli.ListSnapshots(ctx)
		must(err)
		if *asJSON {
			printJSON(snaps)
			return
		}
		tw := tabwriter.NewWriter(os.Stdout, 0, 4, 2, ' ', 0)
		fmt.Fprintln(tw, "SNAPSHOT\tSOURCE_VOLUME\tSIZE\tCREATED_AT")
		for _, s := range snaps {
			ts := time.Unix(int64(s.CreatedAt), 0).UTC().Format(time.RFC3339)
			fmt.Fprintf(tw, "%s\t%s\t%s\t%s\n", s.ID, s.SourceVolume, humanBytes(s.SizeBytes), ts)
		}
		_ = tw.Flush()

	case "scrub":
		rep, err := cli.Scrub(ctx)
		must(err)
		if *asJSON {
			printJSON(rep)
			return
		}
		fmt.Printf("scrub complete: extents=%d bytes=%s errors=%d\n",
			rep.ExtentsChecked, humanBytes(rep.BytesChecked), rep.ErrorsFound)
		if rep.ErrorsFound > 0 {
			os.Exit(1)
		}

	case "gc":
		fs := flag.NewFlagSet("gc", flag.ExitOnError)
		minDead := fs.Uint64("min-dead-pct", 40, "Minimum dead percentage for segment compaction")
		_ = fs.Parse(sub)
		rep, err := cli.GC(ctx, *minDead)
		must(err)
		if *asJSON {
			printJSON(rep)
			return
		}
		fmt.Printf("gc complete: segments=%d relocated=%d reclaimed=%s\n",
			rep.SegmentsCompacted, rep.ExtentsRelocated, humanBytes(rep.BytesReclaimed))

	case "lag":
		info, err := cli.PoolInfo(ctx)
		must(err)
		if *asJSON {
			printJSON(map[string]any{
				"node":        info.Node,
				"lag_extents": info.ReplLagExtents,
				"lag_ms":      info.ReplLagMs,
				"bytes_sent":  info.ReplBytesSent,
				"errors":      info.ReplErrors,
			})
			return
		}
		fmt.Printf("node=%s lag_extents=%d lag_ms=%d bytes_sent=%s errors=%d\n",
			info.Node, info.ReplLagExtents, info.ReplLagMs, humanBytes(info.ReplBytesSent), info.ReplErrors)

	case "drain":
		if len(sub) < 1 {
			fmt.Fprintln(os.Stderr, "usage: ichorctl drain <volume-id>")
			os.Exit(2)
		}
		n, err := cli.DrainVolume(ctx, sub[0])
		must(err)
		fmt.Printf("drained %d pending async extents for %s\n", n, sub[0])

	case "resync":
		if len(sub) < 2 {
			fmt.Fprintln(os.Stderr, "usage: ichorctl resync <volume-id> <peer-host:port>")
			os.Exit(2)
		}
		rep, err := cli.ResyncPeer(ctx, sub[0], sub[1])
		must(err)
		if *asJSON {
			printJSON(rep)
			return
		}
		fmt.Printf("delta resync complete: volume=%s peer=%s extents=%d bytes=%s\n",
			sub[0], sub[1], rep.ExtentsRebuilt, humanBytes(rep.BytesSent))

	case "failover":
		fs := flag.NewFlagSet("failover", flag.ExitOnError)
		epoch := fs.Uint64("epoch", 0, "New monotonic fencing epoch (must exceed current epoch)")
		peers := fs.String("peers", "", "Comma-separated replica peer endpoints host:port")
		degraded := fs.Bool("degraded", false, "Allow surviving primary to accept sync writes while peer is offline")
		_ = fs.Parse(sub)
		if fs.NArg() < 1 || *epoch == 0 {
			fmt.Fprintln(os.Stderr, "usage: ichorctl failover --epoch <N> [--peers host:port] [--degraded] <volume-id>")
			os.Exit(2)
		}
		volID := fs.Arg(0)
		must(cli.SetEpoch(ctx, volID, *epoch))
		var peerList []string
		if strings.TrimSpace(*peers) != "" {
			peerList = strings.Split(*peers, ",")
		}
		must(cli.SetPeers(ctx, volID, peerList))
		if *degraded {
			must(cli.SetDegraded(ctx, volID, true))
		}
		fmt.Printf("failover complete: volume=%s epoch=%d peers=%v degraded=%v\n", volID, *epoch, peerList, *degraded)

	default:
		usage()
		os.Exit(2)
	}
}

func loadRestConfig(kubeconfigPath string) (*rest.Config, error) {
	if kubeconfigPath != "" {
		return clientcmd.BuildConfigFromFlags("", kubeconfigPath)
	}
	cfg, err := rest.InClusterConfig()
	if err != nil {
		rules := clientcmd.NewDefaultClientConfigLoadingRules()
		return clientcmd.NewNonInteractiveDeferredLoadingClientConfig(rules, &clientcmd.ConfigOverrides{}).ClientConfig()
	}
	return cfg, nil
}

func tryClusterStore(kubeconfigPath, namespace string) (*v1alpha1.Store, error) {
	cfg, err := loadRestConfig(kubeconfigPath)
	if err != nil {
		return nil, err
	}
	dyn, err := dynamic.NewForConfig(cfg)
	if err != nil {
		return nil, err
	}
	return v1alpha1.NewStore(dyn, namespace), nil
}

func mustClusterClients(kubeconfigPath, namespace string) (*v1alpha1.Store, kubernetes.Interface) {
	cfg, err := loadRestConfig(kubeconfigPath)
	if err != nil {
		must(fmt.Errorf("load kubernetes config: %w", err))
	}
	dyn, err := dynamic.NewForConfig(cfg)
	if err != nil {
		must(fmt.Errorf("init dynamic client: %w", err))
	}
	kc, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		must(fmt.Errorf("init kubernetes client: %w", err))
	}
	return v1alpha1.NewStore(dyn, namespace), kc
}

func mustClusterStore(kubeconfigPath, namespace string) *v1alpha1.Store {
	s, err := tryClusterStore(kubeconfigPath, namespace)
	if err != nil {
		must(fmt.Errorf("load kubernetes config: %w", err))
	}
	return s
}

func nodeReplAddr(n v1alpha1.IchorNodeSpec, poolName string) string {
	for _, p := range n.Pools {
		if p.Name == poolName && p.ReplAddress != "" {
			return p.ReplAddress
		}
	}
	return n.ReplAddress
}

func cmdClusterPools(ctx context.Context, store *v1alpha1.Store, filterPool string, asJSON bool) {
	nodes, err := store.ListNodes(ctx)
	must(err)
	sort.Slice(nodes, func(i, j int) bool { return nodes[i].NodeName < nodes[j].NodeName })

	type nodePoolRow struct {
		Node string
		Pool string
		Info engineclient.PoolInfo
		Err  string
	}
	var (
		mu   sync.Mutex
		wg   sync.WaitGroup
		rows []nodePoolRow
	)
	for _, n := range nodes {
		wg.Add(1)
		go func(ns v1alpha1.IchorNodeSpec) {
			defer wg.Done()
			pctx, cancel := context.WithTimeout(ctx, 5*time.Second)
			defer cancel()
			pm, perr := engineclient.NewHTTP(ns.AgentAddress).ListPools(pctx)
			mu.Lock()
			defer mu.Unlock()
			if perr != nil {
				rows = append(rows, nodePoolRow{Node: ns.NodeName, Pool: "-", Err: perr.Error()})
				return
			}
			for pname, info := range pm {
				if filterPool != "" && pname != filterPool {
					continue
				}
				rows = append(rows, nodePoolRow{Node: ns.NodeName, Pool: pname, Info: info})
			}
		}(n)
	}
	wg.Wait()
	sort.Slice(rows, func(i, j int) bool {
		if rows[i].Node != rows[j].Node {
			return rows[i].Node < rows[j].Node
		}
		return rows[i].Pool < rows[j].Pool
	})

	if asJSON {
		printJSON(rows)
		return
	}
	tw := tabwriter.NewWriter(os.Stdout, 0, 4, 2, ' ', 0)
	fmt.Fprintln(tw, "NODE\tPOOL\tMODE\tEXTENT\tCAPACITY\tAVAILABLE\tLOGICAL\tPHYSICAL\tRATIO\tVOLS\tSNAPS\tUBLK\tHEALS\tCKSUM_ERR")
	var totCap, totAvail, totLog, totPhys, totVols, totSnaps, totUblk, totHeals, totErr uint64
	for _, r := range rows {
		if r.Err != "" {
			fmt.Fprintf(tw, "%s\t%s\tOFFLINE\t-\t-\t-\t-\t-\t-\t-\t-\t-\t-\t%s\n", r.Node, r.Pool, r.Err)
			continue
		}
		printPoolRow(tw, r.Node, r.Pool, r.Info)
		totCap += r.Info.CapacityBytes
		totAvail += r.Info.AvailableBytes
		totLog += r.Info.LogicalBytes
		totPhys += r.Info.PhysicalBytes
		totVols += r.Info.VolumeCount
		totSnaps += r.Info.SnapshotCount
		totUblk += r.Info.UblkActive
		totHeals += r.Info.BitrotHeals
		totErr += r.Info.ChecksumErrors
	}
	totRatio := 1.0
	if totPhys > 0 {
		totRatio = float64(totLog) / float64(totPhys)
	}
	fmt.Fprintf(tw, "TOTAL\t-\t-\t-\t%s\t%s\t%s\t%s\t%.2fx\t%d\t%d\t%d\t%d\t%d\n",
		humanBytes(totCap), humanBytes(totAvail), humanBytes(totLog), humanBytes(totPhys),
		totRatio, totVols, totSnaps, totUblk, totHeals, totErr)
	_ = tw.Flush()
}

func cmdClusterVolumes(ctx context.Context, store *v1alpha1.Store, asJSON bool) {
	vols, err := store.ListVolumes(ctx)
	must(err)
	nodes, err := store.ListNodes(ctx)
	must(err)
	nodeMap := make(map[string]v1alpha1.IchorNodeSpec, len(nodes))
	for _, n := range nodes {
		nodeMap[n.NodeName] = n
	}

	// Probe live logical/physical/device metrics from every node in parallel.
	var (
		mu      sync.Mutex
		wg      sync.WaitGroup
		liveMap = make(map[string]map[string]engineclient.VolumeInfo)
	)
	for _, n := range nodes {
		wg.Add(1)
		go func(ns v1alpha1.IchorNodeSpec) {
			defer wg.Done()
			pctx, cancel := context.WithTimeout(ctx, 5*time.Second)
			defer cancel()
			lv, lerr := engineclient.NewHTTP(ns.AgentAddress).ListVolumes(pctx)
			if lerr != nil {
				return
			}
			m := make(map[string]engineclient.VolumeInfo, len(lv))
			for _, v := range lv {
				m[v.ID] = v
			}
			mu.Lock()
			liveMap[ns.NodeName] = m
			mu.Unlock()
		}(n)
	}
	wg.Wait()

	sort.Slice(vols, func(i, j int) bool { return vols[i].Spec.VolumeID < vols[j].Spec.VolumeID })
	if asJSON {
		printJSON(vols)
		return
	}
	tw := tabwriter.NewWriter(os.Stdout, 0, 4, 2, ' ', 0)
	fmt.Fprintln(tw, "VOLUME\tMODE\tPRIMARY\tREPLICAS\tEPOCH\tSIZE\tLOGICAL\tPHYSICAL\tRATIO\tPHASE\tDEVICE")
	for _, ve := range vols {
		live := liveMap[ve.Spec.PrimaryNode][ve.Spec.VolumeID]
		ratio := 1.0
		if live.PhysicalBytes > 0 {
			ratio = float64(live.LogicalBytes) / float64(live.PhysicalBytes)
		}
		reps := strings.Join(ve.Spec.ReplicaNodes, ",")
		if reps == "" {
			reps = "-"
		}
		dev := live.DevicePath
		if dev == "" {
			dev = "-"
		}
		phase := ve.Status.Phase
		if ve.Status.Degraded {
			phase = "Degraded"
		}
		fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%d\t%s\t%s\t%s\t%.2fx\t%s\t%s\n",
			ve.Spec.VolumeID, ve.Spec.ReplMode, ve.Spec.PrimaryNode, reps, ve.Spec.Epoch,
			humanBytes(ve.Spec.SizeBytes), humanBytes(live.LogicalBytes), humanBytes(live.PhysicalBytes),
			ratio, phase, dev)
	}
	_ = tw.Flush()
}

func cmdAddReplica(ctx context.Context, store *v1alpha1.Store, args []string) {
	if len(args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: ichorctl add-replica <volume-id> <target-node>")
		os.Exit(2)
	}
	must(addReplica(ctx, store, args[0], args[1]))
}

func addReplica(ctx context.Context, store *v1alpha1.Store, volID, targetNode string) error {
	ve, err := store.GetVolume(ctx, volID)
	if err != nil {
		return err
	}
	if ve == nil {
		return fmt.Errorf("volume %s not found", volID)
	}
	if ve.Spec.PrimaryNode == targetNode {
		return fmt.Errorf("node %s is already primary for %s", targetNode, volID)
	}
	alreadyListed := false
	for _, rn := range ve.Spec.ReplicaNodes {
		if rn == targetNode {
			alreadyListed = true
			break
		}
	}
	if alreadyListed {
		fmt.Printf("node %s is already listed as a replica for %s, resuming delta-resync and peer sync...\n", targetNode, volID)
	}

	nodes, err := store.ListNodes(ctx)
	if err != nil {
		return err
	}
	nodeMap := make(map[string]v1alpha1.IchorNodeSpec, len(nodes))
	for _, n := range nodes {
		nodeMap[n.NodeName] = n
	}
	primSpec, ok := nodeMap[ve.Spec.PrimaryNode]
	if !ok {
		return fmt.Errorf("primary node %s not found in IchorNodes", ve.Spec.PrimaryNode)
	}
	targetSpec, ok := nodeMap[targetNode]
	if !ok {
		return fmt.Errorf("target node %s not found in IchorNodes", targetNode)
	}
	pool := ve.Spec.Pool
	if pool == "" {
		pool = "default"
	}

	primCli := engineclient.NewHTTP(primSpec.AgentAddress).ForPool(pool)
	targetCli := engineclient.NewHTTP(targetSpec.AgentAddress).ForPool(pool)
	newMode := ve.Spec.ReplMode
	if newMode == "local" {
		newMode = "async"
	}

	fmt.Printf("ensuring replica of %s on %s (pool=%s size=%s)...\n", volID, targetNode, pool, humanBytes(ve.Spec.SizeBytes))
	if err := targetCli.CreateVolumeExt(ctx, volID, ve.Spec.SizeBytes, newMode, ve.Spec.Compression, ve.Spec.Encrypted); err != nil {
		if engineclient.IsCode(err, "exists") {
			fmt.Printf("replica %s already exists on %s, resuming delta-resync...\n", volID, targetNode)
		} else {
			return err
		}
	}
	if err := targetCli.SetEpoch(ctx, volID, ve.Spec.Epoch); err != nil {
		return err
	}

	targetAddr := nodeReplAddr(targetSpec, pool)
	fmt.Printf("delta-resyncing %s (%s -> %s)...\n", volID, ve.Spec.PrimaryNode, targetAddr)
	rep, err := primCli.ResyncPeer(ctx, volID, targetAddr)
	if err != nil {
		return err
	}

	newReplicas := append([]string(nil), ve.Spec.ReplicaNodes...)
	if !alreadyListed {
		newReplicas = append(newReplicas, targetNode)
	}
	peerAddrs := make([]string, 0, len(newReplicas))
	for _, rn := range newReplicas {
		if ns, exists := nodeMap[rn]; exists {
			peerAddrs = append(peerAddrs, nodeReplAddr(ns, pool))
		}
	}
	if err := primCli.SetPeers(ctx, volID, peerAddrs); err != nil {
		return err
	}

	ve.Spec.ReplMode = newMode
	ve.Spec.ReplicaNodes = newReplicas
	ve.Spec.Replicas = 1 + len(newReplicas)
	ve.Status.HealthyReplicas = append([]string{ve.Spec.PrimaryNode}, newReplicas...)
	if err := store.UpsertVolume(ctx, volID, ve.Spec, ve.Status); err != nil {
		return err
	}

	fmt.Printf("replica %s ready for %s (extents=%d bytes=%s replicas=%d)\n",
		targetNode, volID, rep.ExtentsRebuilt, humanBytes(rep.BytesSent), ve.Spec.Replicas)
	return nil
}

func cmdRemoveReplica(ctx context.Context, store *v1alpha1.Store, args []string) {
	if len(args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: ichorctl remove-replica <volume-id> <node>")
		os.Exit(2)
	}
	must(removeReplica(ctx, store, args[0], args[1]))
}

func removeReplica(ctx context.Context, store *v1alpha1.Store, volID, targetNode string) error {
	ve, err := store.GetVolume(ctx, volID)
	if err != nil {
		return err
	}
	if ve == nil {
		return fmt.Errorf("volume %s not found", volID)
	}
	if ve.Spec.PrimaryNode == targetNode {
		return fmt.Errorf("cannot remove active primary %s (run 'ichorctl evacuate %s' first)", targetNode, targetNode)
	}
	var newReplicas []string
	found := false
	for _, rn := range ve.Spec.ReplicaNodes {
		if rn == targetNode {
			found = true
			continue
		}
		newReplicas = append(newReplicas, rn)
	}
	if !found {
		return fmt.Errorf("node %s is not a replica of %s", targetNode, volID)
	}

	nodes, err := store.ListNodes(ctx)
	if err != nil {
		return err
	}
	nodeMap := make(map[string]v1alpha1.IchorNodeSpec, len(nodes))
	for _, n := range nodes {
		nodeMap[n.NodeName] = n
	}
	pool := ve.Spec.Pool
	if pool == "" {
		pool = "default"
	}

	peerAddrs := make([]string, 0, len(newReplicas))
	for _, rn := range newReplicas {
		if ns, exists := nodeMap[rn]; exists {
			peerAddrs = append(peerAddrs, nodeReplAddr(ns, pool))
		}
	}
	if primSpec, ok := nodeMap[ve.Spec.PrimaryNode]; ok {
		if err := engineclient.NewHTTP(primSpec.AgentAddress).ForPool(pool).SetPeers(ctx, volID, peerAddrs); err != nil {
			return err
		}
	}
	if targetSpec, ok := nodeMap[targetNode]; ok {
		_ = engineclient.NewHTTP(targetSpec.AgentAddress).ForPool(pool).DeleteVolume(ctx, volID)
	}

	ve.Spec.ReplicaNodes = newReplicas
	ve.Spec.Replicas = 1 + len(newReplicas)
	if len(newReplicas) == 0 {
		ve.Spec.ReplMode = "local"
	}
	ve.Status.HealthyReplicas = append([]string{ve.Spec.PrimaryNode}, newReplicas...)
	if err := store.UpsertVolume(ctx, volID, ve.Spec, ve.Status); err != nil {
		return err
	}
	fmt.Printf("removed replica %s from %s (remaining replicas=%d)\n", targetNode, volID, ve.Spec.Replicas)
	return nil
}

func cmdMigratePV(ctx context.Context, store *v1alpha1.Store, kc kubernetes.Interface, args []string) {
	fs := flag.NewFlagSet("migrate-pv", flag.ExitOnError)
	addRep := fs.String("add-replica", "", "Optional target node to add/resume a replica on before updating PV affinity")
	remRep := fs.String("remove-replica", "", "Optional old non-primary replica node to remove after updating PV affinity")
	pinReplicas := fs.Bool("pin-replicas", false, "Pin PV spec.nodeAffinity to current replica nodes instead of clearing affinity")
	force := fs.Bool("force", false, "Proceed even if pods or VolumeAttachments still reference the volume")
	dryRun := fs.Bool("dry-run", false, "Print planned actions without mutating Kubernetes or engine state")
	_ = fs.Parse(args)
	if fs.NArg() < 1 {
		fmt.Fprintln(os.Stderr, "usage: ichorctl migrate-pv [--add-replica NODE] [--remove-replica NODE] [--pin-replicas] [--force] [--dry-run] <namespace/pvc | pv-name>")
		os.Exit(2)
	}
	must(migratePV(ctx, store, kc, fs.Arg(0), *addRep, *remRep, *pinReplicas, *force, *dryRun))
}

func buildReplicaNodeAffinity(nodes []string) *corev1.VolumeNodeAffinity {
	uniq := make([]string, 0, len(nodes))
	seen := make(map[string]bool, len(nodes))
	for _, n := range nodes {
		if n != "" && !seen[n] {
			seen[n] = true
			uniq = append(uniq, n)
		}
	}
	if len(uniq) == 0 {
		return nil
	}
	sort.Strings(uniq)
	return &corev1.VolumeNodeAffinity{
		Required: &corev1.NodeSelector{
			NodeSelectorTerms: []corev1.NodeSelectorTerm{
				{
					MatchExpressions: []corev1.NodeSelectorRequirement{
						{
							Key:      csi.TopologyNodeKey,
							Operator: corev1.NodeSelectorOpIn,
							Values:   uniq,
						},
					},
				},
			},
		},
	}
}

func migratePV(
	ctx context.Context,
	store *v1alpha1.Store,
	kc kubernetes.Interface,
	target, addRepNode, remRepNode string,
	pinReplicas, force, dryRun bool,
) error {
	var pv *corev1.PersistentVolume
	var pvc *corev1.PersistentVolumeClaim
	var err error

	if strings.Contains(target, "/") {
		parts := strings.SplitN(target, "/", 2)
		pvc, err = kc.CoreV1().PersistentVolumeClaims(parts[0]).Get(ctx, parts[1], metav1.GetOptions{})
		if err != nil {
			return fmt.Errorf("get pvc %s: %w", target, err)
		}
		if pvc.Spec.VolumeName == "" {
			return fmt.Errorf("pvc %s is not bound to a PV", target)
		}
		pv, err = kc.CoreV1().PersistentVolumes().Get(ctx, pvc.Spec.VolumeName, metav1.GetOptions{})
		if err != nil {
			return fmt.Errorf("get pv %s: %w", pvc.Spec.VolumeName, err)
		}
	} else {
		pv, err = kc.CoreV1().PersistentVolumes().Get(ctx, target, metav1.GetOptions{})
		if err != nil {
			return fmt.Errorf("get pv %s: %w", target, err)
		}
		if pv.Spec.ClaimRef != nil && pv.Spec.ClaimRef.Namespace != "" && pv.Spec.ClaimRef.Name != "" {
			if c, cerr := kc.CoreV1().PersistentVolumeClaims(pv.Spec.ClaimRef.Namespace).Get(ctx, pv.Spec.ClaimRef.Name, metav1.GetOptions{}); cerr == nil {
				pvc = c
			}
		}
	}

	if pv.Spec.CSI == nil || pv.Spec.CSI.Driver != csi.DriverName {
		return fmt.Errorf("PV %s is not managed by CSI driver %s", pv.Name, csi.DriverName)
	}
	volID := pv.Spec.CSI.VolumeHandle
	if volID == "" {
		return fmt.Errorf("PV %s has empty CSI volumeHandle", pv.Name)
	}

	// Step 1: Optional resumable add-replica BEFORE mutating PV/PVC objects.
	if addRepNode != "" {
		if dryRun {
			fmt.Printf("[dry-run] add-replica %s %s\n", volID, addRepNode)
		} else {
			if err := addReplica(ctx, store, volID, addRepNode); err != nil {
				return fmt.Errorf("add-replica %s %s: %w", volID, addRepNode, err)
			}
		}
	}

	// Step 2: Safety checks against active pods and VolumeAttachments.
	if !force {
		if pvc != nil {
			pods, err := kc.CoreV1().Pods(pvc.Namespace).List(ctx, metav1.ListOptions{})
			if err != nil {
				return fmt.Errorf("list pods in %s: %w", pvc.Namespace, err)
			}
			var mountedBy []string
			for _, pod := range pods.Items {
				if pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed {
					continue
				}
				for _, v := range pod.Spec.Volumes {
					if v.PersistentVolumeClaim != nil && v.PersistentVolumeClaim.ClaimName == pvc.Name {
						mountedBy = append(mountedBy, fmt.Sprintf("%s/%s (%s)", pod.Namespace, pod.Name, pod.Status.Phase))
						break
					}
				}
			}
			if len(mountedBy) > 0 {
				return fmt.Errorf("PVC %s/%s is still referenced by active pod(s): %s (scale workload to 0 first or pass --force)",
					pvc.Namespace, pvc.Name, strings.Join(mountedBy, ", "))
			}
		}
		vas, err := kc.StorageV1().VolumeAttachments().List(ctx, metav1.ListOptions{})
		if err != nil {
			return fmt.Errorf("list VolumeAttachments: %w", err)
		}
		for _, va := range vas.Items {
			if va.Spec.Source.PersistentVolumeName != nil && *va.Spec.Source.PersistentVolumeName == pv.Name {
				return fmt.Errorf("PV %s still has active VolumeAttachment %s on node %s (wait for detach or pass --force)",
					pv.Name, va.Name, va.Spec.NodeName)
			}
		}
	}

	// Step 3: Compute desired NodeAffinity.
	var desiredAffinity *corev1.VolumeNodeAffinity
	if pinReplicas {
		ve, err := store.GetVolume(ctx, volID)
		if err != nil {
			return fmt.Errorf("get IchorVolume %s: %w", volID, err)
		}
		if ve == nil {
			return fmt.Errorf("IchorVolume %s not found", volID)
		}
		nodes := append([]string{ve.Spec.PrimaryNode}, ve.Spec.ReplicaNodes...)
		if dryRun && addRepNode != "" {
			nodes = append(nodes, addRepNode)
		}
		desiredAffinity = buildReplicaNodeAffinity(nodes)
	}

	if reflect.DeepEqual(pv.Spec.NodeAffinity, desiredAffinity) {
		fmt.Printf("PV %s (%s) already has desired nodeAffinity; skipping PV recreation\n", pv.Name, volID)
	} else if dryRun {
		fmt.Printf("[dry-run] recreate PV %s (volume=%s, reclaimPolicy=%s -> Retain -> recreate -> %s, pinReplicas=%v)\n",
			pv.Name, volID, pv.Spec.PersistentVolumeReclaimPolicy, pv.Spec.PersistentVolumeReclaimPolicy, pinReplicas)
	} else {
		// Save full PV backup JSON before any destructive Kubernetes API call.
		backupPath := filepath.Join(os.TempDir(), fmt.Sprintf("ichor-pv-backup-%s.json", pv.Name))
		if raw, merr := json.MarshalIndent(pv, "", "  "); merr == nil {
			if werr := os.WriteFile(backupPath, raw, 0o600); werr == nil {
				fmt.Printf("saved PV backup to %s\n", backupPath)
			}
		}

		origPolicy := pv.Spec.PersistentVolumeReclaimPolicy
		if origPolicy != corev1.PersistentVolumeReclaimRetain {
			patch := []byte(`{"spec":{"persistentVolumeReclaimPolicy":"Retain"}}`)
			updated, err := kc.CoreV1().PersistentVolumes().Patch(ctx, pv.Name, types.MergePatchType, patch, metav1.PatchOptions{})
			if err != nil {
				return fmt.Errorf("patch PV %s reclaimPolicy=Retain: %w", pv.Name, err)
			}
			if updated.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimRetain {
				return fmt.Errorf("PV %s reclaimPolicy did not switch to Retain", pv.Name)
			}
			fmt.Printf("set PV %s persistentVolumeReclaimPolicy=Retain (was %s)\n", pv.Name, origPolicy)
		}

		if err := kc.CoreV1().PersistentVolumes().Delete(ctx, pv.Name, metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
			return fmt.Errorf("delete old PV %s: %w", pv.Name, err)
		}

		// Wait for old PV deletion; strip pv-protection finalizer if it is the only
		// blocker keeping the Retained PV in Terminating while the bound PVC stays alive.
		waitDeadline := time.Now().Add(30 * time.Second)
		for {
			cur, gerr := kc.CoreV1().PersistentVolumes().Get(ctx, pv.Name, metav1.GetOptions{})
			if apierrors.IsNotFound(gerr) {
				break
			}
			if gerr != nil {
				return fmt.Errorf("wait for old PV %s deletion: %w", pv.Name, gerr)
			}
			if cur.DeletionTimestamp != nil && len(cur.Finalizers) > 0 {
				var remaining []string
				stripped := false
				for _, f := range cur.Finalizers {
					if f == "kubernetes.io/pv-protection" {
						stripped = true
						continue
					}
					remaining = append(remaining, f)
				}
				if stripped {
					fp, _ := json.Marshal(map[string]any{"metadata": map[string]any{"finalizers": remaining}})
					_, _ = kc.CoreV1().PersistentVolumes().Patch(ctx, pv.Name, types.MergePatchType, fp, metav1.PatchOptions{})
				}
			}
			if time.Now().After(waitDeadline) {
				return fmt.Errorf("timed out waiting for old PV %s deletion (backup at %s)", pv.Name, backupPath)
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(250 * time.Millisecond):
			}
		}

		newSpec := *pv.Spec.DeepCopy()
		newSpec.NodeAffinity = desiredAffinity
		newSpec.PersistentVolumeReclaimPolicy = corev1.PersistentVolumeReclaimRetain
		if pvc != nil {
			newSpec.ClaimRef = &corev1.ObjectReference{
				APIVersion: "v1",
				Kind:       "PersistentVolumeClaim",
				Namespace:  pvc.Namespace,
				Name:       pvc.Name,
				UID:        pvc.UID,
			}
		} else if newSpec.ClaimRef != nil {
			newSpec.ClaimRef.ResourceVersion = ""
		}

		newAnns := make(map[string]string, len(pv.Annotations))
		for k, v := range pv.Annotations {
			if k == "kubectl.kubernetes.io/last-applied-configuration" {
				continue
			}
			newAnns[k] = v
		}
		newPV := &corev1.PersistentVolume{
			ObjectMeta: metav1.ObjectMeta{
				Name:        pv.Name,
				Labels:      pv.Labels,
				Annotations: newAnns,
			},
			Spec: newSpec,
		}
		if _, err := kc.CoreV1().PersistentVolumes().Create(ctx, newPV, metav1.CreateOptions{}); err != nil {
			return fmt.Errorf("recreate PV %s (backup saved at %s): %w", pv.Name, backupPath, err)
		}
		fmt.Printf("recreated PV %s with updated nodeAffinity (pinReplicas=%v)\n", pv.Name, pinReplicas)

		// Wait for pv-controller to rebind the existing PVC to the recreated PV.
		bindDeadline := time.Now().Add(30 * time.Second)
		for {
			curPV, perr := kc.CoreV1().PersistentVolumes().Get(ctx, pv.Name, metav1.GetOptions{})
			if perr == nil && curPV.Status.Phase == corev1.VolumeBound {
				if pvc == nil {
					break
				}
				curPVC, cerr := kc.CoreV1().PersistentVolumeClaims(pvc.Namespace).Get(ctx, pvc.Name, metav1.GetOptions{})
				if cerr == nil && curPVC.Status.Phase == corev1.ClaimBound {
					break
				}
			}
			if time.Now().After(bindDeadline) {
				return fmt.Errorf("timed out waiting for PV %s to return to Bound phase (reclaimPolicy kept as Retain)", pv.Name)
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(250 * time.Millisecond):
			}
		}

		if origPolicy != "" && origPolicy != corev1.PersistentVolumeReclaimRetain {
			patch, _ := json.Marshal(map[string]any{"spec": map[string]any{"persistentVolumeReclaimPolicy": origPolicy}})
			if _, err := kc.CoreV1().PersistentVolumes().Patch(ctx, pv.Name, types.MergePatchType, patch, metav1.PatchOptions{}); err != nil {
				return fmt.Errorf("restore PV %s reclaimPolicy=%s: %w", pv.Name, origPolicy, err)
			}
			fmt.Printf("restored PV %s persistentVolumeReclaimPolicy=%s\n", pv.Name, origPolicy)
		}
		fmt.Printf("migrated PV %s (%s) successfully and confirmed Bound\n", pv.Name, volID)
	}

	// Step 4: Optional remove-replica after PV migration.
	if remRepNode != "" {
		if dryRun {
			fmt.Printf("[dry-run] remove-replica %s %s\n", volID, remRepNode)
		} else {
			if err := removeReplica(ctx, store, volID, remRepNode); err != nil {
				return fmt.Errorf("remove-replica %s %s: %w", volID, remRepNode, err)
			}
		}
	}
	return nil
}

func cmdEvacuateNode(ctx context.Context, store *v1alpha1.Store, args []string) {
	if len(args) < 1 {
		fmt.Fprintln(os.Stderr, "usage: ichorctl evacuate <node>")
		os.Exit(2)
	}
	sourceNode := args[0]
	vols, err := store.ListVolumes(ctx)
	must(err)
	nodes, err := store.ListNodes(ctx)
	must(err)
	nodeMap := make(map[string]v1alpha1.IchorNodeSpec, len(nodes))
	for _, n := range nodes {
		nodeMap[n.NodeName] = n
	}
	srcSpec, ok := nodeMap[sourceNode]
	if !ok {
		must(fmt.Errorf("node %s not found in IchorNodes", sourceNode))
	}

	moved := 0
	skippedLocal := 0
	for _, ve := range vols {
		if ve.Spec.PrimaryNode != sourceNode {
			continue
		}
		if len(ve.Spec.ReplicaNodes) == 0 {
			fmt.Printf("SKIP %s: single-replica local volume (run 'ichorctl add-replica %s <other-node>' first)\n",
				ve.Spec.VolumeID, ve.Spec.VolumeID)
			skippedLocal++
			continue
		}
		targetNode := ve.Spec.ReplicaNodes[0]
		targetSpec, exists := nodeMap[targetNode]
		if !exists {
			fmt.Printf("SKIP %s: replica node %s not found\n", ve.Spec.VolumeID, targetNode)
			continue
		}
		pool := ve.Spec.Pool
		if pool == "" {
			pool = "default"
		}
		srcCli := engineclient.NewHTTP(srcSpec.AgentAddress).ForPool(pool)
		dstCli := engineclient.NewHTTP(targetSpec.AgentAddress).ForPool(pool)

		_, _ = srcCli.DrainVolume(ctx, ve.Spec.VolumeID)
		rep, rerr := srcCli.ResyncPeer(ctx, ve.Spec.VolumeID, nodeReplAddr(targetSpec, pool))
		if rerr != nil {
			fmt.Printf("FAIL %s: resync %s -> %s failed: %v\n", ve.Spec.VolumeID, sourceNode, targetNode, rerr)
			continue
		}
		newEpoch := ve.Spec.Epoch + 1
		newReplicas := append([]string{sourceNode}, ve.Spec.ReplicaNodes[1:]...)
		peerAddrs := make([]string, 0, len(newReplicas))
		for _, rn := range newReplicas {
			if ns, ok := nodeMap[rn]; ok {
				peerAddrs = append(peerAddrs, nodeReplAddr(ns, pool))
			}
		}
		must(dstCli.SetEpoch(ctx, ve.Spec.VolumeID, newEpoch))
		_ = srcCli.SetPeers(ctx, ve.Spec.VolumeID, nil)
		must(dstCli.SetPeers(ctx, ve.Spec.VolumeID, peerAddrs))

		ve.Spec.PrimaryNode = targetNode
		ve.Spec.ReplicaNodes = newReplicas
		ve.Spec.Epoch = newEpoch
		ve.Status.HealthyReplicas = append([]string{targetNode}, newReplicas...)
		ve.Status.Message = fmt.Sprintf("evacuated primary from %s to %s", sourceNode, targetNode)
		must(store.UpsertVolume(ctx, ve.Spec.VolumeID, ve.Spec, ve.Status))
		fmt.Printf("EVACUATED %s: %s -> %s (epoch=%d extents=%d bytes=%s)\n",
			ve.Spec.VolumeID, sourceNode, targetNode, newEpoch, rep.ExtentsRebuilt, humanBytes(rep.BytesSent))
		moved++
	}
	fmt.Printf("evacuation complete for %s: moved=%d skipped_local=%d\n", sourceNode, moved, skippedLocal)
}

func printPoolRow(tw *tabwriter.Writer, node, pool string, info engineclient.PoolInfo) {
	ratio := 1.0
	if info.PhysicalBytes > 0 {
		ratio = float64(info.LogicalBytes) / float64(info.PhysicalBytes)
	}
	mode := "dir"
	if info.PoolMode == 1 {
		mode = "block"
	}
	fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%.2fx\t%d\t%d\t%d\t%d\t%d\n",
		node, pool, mode, humanBytes(info.ExtentSize),
		humanBytes(info.CapacityBytes), humanBytes(info.AvailableBytes),
		humanBytes(info.LogicalBytes), humanBytes(info.PhysicalBytes),
		ratio, info.VolumeCount, info.SnapshotCount,
		info.UblkActive, info.BitrotHeals, info.ChecksumErrors)
}

func usage() {
	fmt.Fprintln(os.Stderr, "usage: ichorctl [--sock PATH | --agent URL | --kubeconfig PATH] [--namespace NS] [--pool NAME] [--timeout DUR] [--json] <command>")
	fmt.Fprintln(os.Stderr, "cluster commands: status, pools, volumes, add-replica <vol> <node>, remove-replica <vol> <node>, evacuate <node>, migrate-pv <ns/pvc|pv>")
	fmt.Fprintln(os.Stderr, "node commands:    pools, volumes, snapshots, scrub, gc, lag, drain, resync, failover")
}

func must(err error) {
	if err != nil {
		fmt.Fprintf(os.Stderr, "error: %v\n", err)
		os.Exit(1)
	}
}

func printJSON(v any) {
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	_ = enc.Encode(v)
}

func humanBytes(b uint64) string {
	const (
		kib = 1024
		mib = kib * 1024
		gib = mib * 1024
		tib = gib * 1024
	)
	switch {
	case b >= tib:
		return fmt.Sprintf("%.1f TiB", float64(b)/float64(tib))
	case b >= gib:
		return fmt.Sprintf("%.1f GiB", float64(b)/float64(gib))
	case b >= mib:
		return fmt.Sprintf("%.1f MiB", float64(b)/float64(mib))
	case b >= kib:
		return fmt.Sprintf("%.1f KiB", float64(b)/float64(kib))
	default:
		return fmt.Sprintf("%d B", b)
	}
}
