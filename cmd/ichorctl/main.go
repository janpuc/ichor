package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"sort"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/janpuc/ichor/pkg/engineclient"
)

func main() {
	sock := flag.String("sock", "/var/run/ichor/engine.sock", "Local ichor-engine Unix socket path")
	agent := flag.String("agent", "", "Remote ichor node agent HTTP URL (for example http://10.42.0.5:7421)")
	pool := flag.String("pool", "", "Target named storage pool on multi-pool nodes (for example fast, slow)")
	asJSON := flag.Bool("json", false, "Output raw JSON")
	flag.Parse()

	args := flag.Args()
	if len(args) == 0 {
		usage()
		os.Exit(2)
	}

	var cli *engineclient.Client
	if *agent != "" {
		cli = engineclient.NewHTTP(*agent).ForPool(*pool)
	} else {
		cli = engineclient.NewUnix(*sock)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	cmd := args[0]
	sub := args[1:]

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
		fmt.Fprintln(tw, "NODE\tPOOL\tMODE\tEXTENT\tCAPACITY\tAVAILABLE\tLOGICAL\tPHYSICAL\tRATIO\tVOLS\tSNAPS\tUBLK\tRECOVERIES\tCKSUM_ERR")
		for _, name := range names {
			info := poolsMap[name]
			ratio := 1.0
			if info.PhysicalBytes > 0 {
				ratio = float64(info.LogicalBytes) / float64(info.PhysicalBytes)
			}
			mode := "dir"
			if info.PoolMode == 1 {
				mode = "block"
			}
			fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%.2fx\t%d\t%d\t%d\t%d\t%d\n",
				info.Node, name, mode, humanBytes(info.ExtentSize),
				humanBytes(info.CapacityBytes), humanBytes(info.AvailableBytes),
				humanBytes(info.LogicalBytes), humanBytes(info.PhysicalBytes),
				ratio, info.VolumeCount, info.SnapshotCount,
				info.UblkActive, info.UblkRecoveries, info.ChecksumErrors)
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

func usage() {
	fmt.Fprintln(os.Stderr, "usage: ichorctl [--sock PATH | --agent URL] [--pool NAME] [--json] <command>")
	fmt.Fprintln(os.Stderr, "commands: pools, volumes, snapshots, scrub, gc, lag, drain, resync, failover")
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
	const unit = 1024
	if b < unit {
		return fmt.Sprintf("%d B", b)
	}
	div, exp := uint64(unit), 0
	for n := b / unit; n >= unit; n /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.1f %ciB", float64(b)/float64(div), "KMGTPE"[exp])
}
