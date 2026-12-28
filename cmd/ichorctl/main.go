package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"sort"
	"strings"
	"sync"
	"text/tabwriter"
	"time"

	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"

	"github.com/janpuc/ichor/pkg/api/v1alpha1"
	"github.com/janpuc/ichor/pkg/engineclient"
)

func main() {
	sock := flag.String("sock", "", "Local ichor-engine Unix socket path (default /var/run/ichor/engine.sock if present)")
	agent := flag.String("agent", "", "Remote ichor node agent HTTP URL (for example http://10.42.0.5:7421)")
	pool := flag.String("pool", "", "Target named storage pool on multi-pool nodes (for example fast, slow)")
	kubeconfig := flag.String("kubeconfig", "", "Path to kubeconfig for cluster-wide commands")
	namespace := flag.String("namespace", "ichor-system", "Namespace containing ichor CRDs")
	asJSON := flag.Bool("json", false, "Output raw JSON")
	flag.Parse()

	args := flag.Args()
	if len(args) == 0 {
		usage()
		os.Exit(2)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 180*time.Second)
	defer cancel()

	cmd := args[0]
	sub := args[1:]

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

func tryClusterStore(kubeconfigPath, namespace string) (*v1alpha1.Store, error) {
	var cfg *rest.Config
	var err error
	if kubeconfigPath != "" {
		cfg, err = clientcmd.BuildConfigFromFlags("", kubeconfigPath)
	} else {
		cfg, err = rest.InClusterConfig()
		if err != nil {
			rules := clientcmd.NewDefaultClientConfigLoadingRules()
			cfg, err = clientcmd.NewNonInteractiveDeferredLoadingClientConfig(rules, &clientcmd.ConfigOverrides{}).ClientConfig()
		}
	}
	if err != nil {
		return nil, err
	}
	dyn, err := dynamic.NewForConfig(cfg)
	if err != nil {
		return nil, err
	}
	return v1alpha1.NewStore(dyn, namespace), nil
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
	volID, targetNode := args[0], args[1]
	ve, err := store.GetVolume(ctx, volID)
	must(err)
	if ve == nil {
		must(fmt.Errorf("volume %s not found", volID))
	}
	if ve.Spec.PrimaryNode == targetNode {
		must(fmt.Errorf("node %s is already primary for %s", targetNode, volID))
	}
	for _, rn := range ve.Spec.ReplicaNodes {
		if rn == targetNode {
			must(fmt.Errorf("node %s is already a replica for %s", targetNode, volID))
		}
	}

	nodes, err := store.ListNodes(ctx)
	must(err)
	nodeMap := make(map[string]v1alpha1.IchorNodeSpec, len(nodes))
	for _, n := range nodes {
		nodeMap[n.NodeName] = n
	}
	primSpec, ok := nodeMap[ve.Spec.PrimaryNode]
	if !ok {
		must(fmt.Errorf("primary node %s not found in IchorNodes", ve.Spec.PrimaryNode))
	}
	targetSpec, ok := nodeMap[targetNode]
	if !ok {
		must(fmt.Errorf("target node %s not found in IchorNodes", targetNode))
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

	fmt.Printf("creating replica of %s on %s (pool=%s size=%s)...\n", volID, targetNode, pool, humanBytes(ve.Spec.SizeBytes))
	must(targetCli.CreateVolumeExt(ctx, volID, ve.Spec.SizeBytes, newMode, ve.Spec.Compression, ve.Spec.Encrypted))
	must(targetCli.SetEpoch(ctx, volID, ve.Spec.Epoch))

	targetAddr := nodeReplAddr(targetSpec, pool)
	fmt.Printf("delta-resyncing %s (%s -> %s)...\n", volID, ve.Spec.PrimaryNode, targetAddr)
	rep, err := primCli.ResyncPeer(ctx, volID, targetAddr)
	must(err)

	newReplicas := append(append([]string(nil), ve.Spec.ReplicaNodes...), targetNode)
	peerAddrs := make([]string, 0, len(newReplicas))
	for _, rn := range newReplicas {
		if ns, exists := nodeMap[rn]; exists {
			peerAddrs = append(peerAddrs, nodeReplAddr(ns, pool))
		}
	}
	must(primCli.SetPeers(ctx, volID, peerAddrs))

	ve.Spec.ReplMode = newMode
	ve.Spec.ReplicaNodes = newReplicas
	ve.Spec.Replicas = 1 + len(newReplicas)
	ve.Status.HealthyReplicas = append([]string{ve.Spec.PrimaryNode}, newReplicas...)
	must(store.UpsertVolume(ctx, volID, ve.Spec, ve.Status))

	fmt.Printf("added replica %s to %s (extents=%d bytes=%s replicas=%d)\n",
		targetNode, volID, rep.ExtentsRebuilt, humanBytes(rep.BytesSent), ve.Spec.Replicas)
}

func cmdRemoveReplica(ctx context.Context, store *v1alpha1.Store, args []string) {
	if len(args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: ichorctl remove-replica <volume-id> <node>")
		os.Exit(2)
	}
	volID, targetNode := args[0], args[1]
	ve, err := store.GetVolume(ctx, volID)
	must(err)
	if ve == nil {
		must(fmt.Errorf("volume %s not found", volID))
	}
	if ve.Spec.PrimaryNode == targetNode {
		must(fmt.Errorf("cannot remove active primary %s (run 'ichorctl evacuate %s' first)", targetNode, targetNode))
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
		must(fmt.Errorf("node %s is not a replica of %s", targetNode, volID))
	}

	nodes, err := store.ListNodes(ctx)
	must(err)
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
		must(engineclient.NewHTTP(primSpec.AgentAddress).ForPool(pool).SetPeers(ctx, volID, peerAddrs))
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
	must(store.UpsertVolume(ctx, volID, ve.Spec, ve.Status))
	fmt.Printf("removed replica %s from %s (remaining replicas=%d)\n", targetNode, volID, ve.Spec.Replicas)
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
	fmt.Fprintln(os.Stderr, "usage: ichorctl [--sock PATH | --agent URL | --kubeconfig PATH] [--namespace NS] [--pool NAME] [--json] <command>")
	fmt.Fprintln(os.Stderr, "cluster commands: status, pools, volumes, add-replica <vol> <node>, remove-replica <vol> <node>, evacuate <node>")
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
