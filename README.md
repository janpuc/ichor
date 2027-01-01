# ichor

**ichor** is a high-performance, crash-isolated Kubernetes CSI block and shared filesystem storage engine written in **Blood** (`v0.0.22+`) on Linux **`ublk` (`io_uring`)**.

It runs on stock Linux `6.18+` (including stock Talos Linux) with **zero out-of-tree kernel modules** (no DRBD, no LVM thin-pool, no custom kernel extensions) while delivering inline Zstandard compression, end-to-end bitrot checksums, authenticated ChaCha20-Poly1305 encryption, automatic delta rebuilds, live online resize, O(1) snapshots, multi-tier pools, and native `ReadWriteMany` (`RWX`) support in **under 40 MiB of RAM across a 3-node cluster**.

---

## Why ichor

Most Kubernetes storage options force a painful trade-off on compact clusters (3 to 12 nodes, 16 to 64 GiB RAM, 1 to 10 GbE LAN):

| Capability | **ichor** (`v0.3.0`) | LVM + DRBD (`miroir` / LINSTOR) | Rook-Ceph |
| :--- | :--- | :--- | :--- |
| **Out-of-tree kernel modules** | **None** (stock in-tree `ublk_drv` + `io_uring`) | Required (DRBD kernel extension) | None (in-tree `rbd` / `cephfs`) |
| **Crash isolation** | Userspace daemon with `UBLK_F_USER_RECOVERY` | In-kernel DRBD | Userspace OSDs |
| **3-node idle footprint** | **~38 MiB RAM / ~8 mCores CPU** | ~300 MiB RAM / ~123 mCores CPU | 4 to 12+ GiB RAM / 2 to 6 CPU cores |
| **Access modes** | `RWO`, `RWOP`, `Block`, **native `RWX`** | `RWO`, `RWOP`, `Block` (no `RWX`) | `RWO`, `Block`, `RWX`, S3 |
| **Inline compression** | **Yes** (SIMD `libzstd`, ~2.3x to 3.0x) | No | Optional (BlueStore) |
| **Bitrot protection** | **Yes** (SSE4.2 `CRC32C` + `xxHash64` + transparent replica self-heal + weekly scrub) | No | Yes (per-object + deep scrub) |
| **Encryption** | **ChaCha20-Poly1305** in transit + optional at rest | None by default | msgr2 + optional LUKS |
| **1 GbE replicated writes** | **1.7x to 6.4x faster than DRBD** | Uncompressed wire traffic | Recovery storms saturate 1 GbE |
| **O(1) snapshots and clones** | **Yes** (`VolumeSnapshot` CSI) | Yes (LVM thin) | Yes |
| **Live online resize** | **Yes** (Linux `6.16+` `UBLK_CMD_UPDATE_SIZE`) | Yes | Yes |
| **Multi-tier pools** | **Yes** (isolated `fast` NVMe + `slow` HDD daemons) | Yes | Yes (CRUSH classes) |
| **Control plane etcd churn** | **Zero-churn** (patches CRDs only on real transitions) | Moderate | High |

---

## Measured NVMe Benchmarks

Measured on a live 3-node Talos Linux `6.18.67` cluster (`16 GiB` RAM per node, `1 GbE` LAN) with both `ichor v0.2.3` (raw NVMe block pool, `16 KiB` extents, SSE4.2 `CRC32C` + `xxHash64` + SIMD `libzstd` + ChaCha20-Poly1305 wire encryption) and `miroir` (LVM / DRBD) backed by the exact same physical NVMe and `ext4`:

| Workload (`fio`, `ext4`, `k8s-2`) | `miroir-fast-local` (1x LVM) | `miroir-fast` (2x DRBD sync) | `ichor-local` (1x, `zstd=ON`) | `ichor-async` (2x 1GbE AEAD) | `ichor-sync` (2x 1GbE AEAD) |
| :--- | :---: | :---: | :---: | :---: | :---: |
| **Rand 4K Read (QD1)** | 10,224 IOPS (0.09 ms) | 10,056 IOPS (0.09 ms) | **16,269 IOPS (0.06 ms)** | **16,516 IOPS (0.05 ms)** | **16,147 IOPS (0.06 ms)** |
| **Rand 4K Read (4 jobs)** | 39,525 IOPS (0.10 ms) | 39,199 IOPS (0.10 ms) | **37,389 IOPS (0.10 ms)** | **33,803 IOPS (0.11 ms)** | **36,762 IOPS (0.10 ms)** |
| **Rand 4K Write (QD1)** | 22,035 IOPS (0.04 ms) | 392 IOPS (2.54 ms) | **6,376 IOPS (0.15 ms)** | **2,516 IOPS (0.39 ms)** | **1,362 IOPS (0.72 ms)** |
| **Sync 4K `fdatasync`** | 254 IOPS (0.04 ms) | 86 IOPS (0.05 ms) | **839 IOPS (0.02 ms)** | **199 IOPS (0.04 ms)** | **88 IOPS (0.05 ms)** |
| **Seq 64K Write (direct)** | 460.4 MiB/s (0.12 ms) | 11.9 MiB/s (5.23 ms) | **144.1 MiB/s (0.41 ms)** | **35.0 to 62.4 MiB/s** | **19.7 MiB/s (3.15 ms)** |
| **Seq 64K Read (direct)** | 853.3 MiB/s (0.07 ms) | 888.9 MiB/s (0.06 ms) | **524.6 MiB/s (0.11 ms)** | **520.3 MiB/s (0.11 ms)** | **481.2 MiB/s (0.12 ms)** |
| **On-Disk Compression** | 1.00x | 1.00x | **2.32x** | **2.51x** | **2.62x** |
| **Full Scrub (`21,525` extents)** | N/A | N/A | **0 errors** | **0 errors** | **0 errors** |

---

## Architecture

```
+-----------------------------------------------------------------------+
|                       Kubernetes Control Plane                        |
|  ichor-controller (HA Deployment, 2 replicas, zero-churn CRDs)        |
|  - CSI Provisioner / Attacher / Resizer / Snapshotter                 |
|  - Witness auto-failover (epoch fencing + degraded/rebuild loop)      |
|  - On-demand RWX NFSv3 Share Manager orchestrator                     |
+----------------------------------+------------------------------------+
                                   | HTTP JSON-RPC (:7421)
           +-----------------------+-----------------------+
           v                                               v
+----------------------+                        +----------------------+
| Node A (DaemonSets)  |   ChaCha20-Poly1305    | Node B (DaemonSets)  |
| - ichor-node (CSI)   | <==== TCP :7420 ====>  | - ichor-node (CSI)   |
| - ichor-engine (ublk)|   Compressed Extents   | - ichor-engine (ublk)|
|   Blood + io_uring   |                        |   Blood + io_uring   |
|   Dir or Raw Block   |                        |   Dir or Raw Block   |
+----------------------+                        +----------------------+
```

### Split DaemonSet Design for Zero-Disruption Upgrades
`ichor-engine` (the Blood `ublk` data plane) and `ichor-node` (the CSI mount/unmount daemon) run as separate DaemonSets. When `ichor-engine` upgrades or restarts, `/dev/ublkbN` devices quiesce in the kernel (`UBLK_F_USER_RECOVERY` + `UBLK_F_USER_RECOVERY_REISSUE`) while pods keep their mounts open, then reconnect cleanly in milliseconds when the new `ichor-engine` pod starts.

### Storage Engine Design (`engine/`)
- **Copy-on-Write Extent Store**: Configurable `4` to `64 KiB` extents (default `16 KiB`), append-only segments, bounded write-back dirty extent cache (strictly flushed in data-then-WAL `fdatasync` order on every `REQ_OP_FLUSH` and `REQ_OP_FUA`), ring-evicted clean read cache, and automatic `ext4`/`xfs` `discard` TRIM reclamation into online GC compaction.
- **Native SIMD Fast Path & Self-Healing Integrity**: Runtime-detected SSE4.2 hardware `crc32q` framing, native `xxHash64` payload verification, runtime-loaded SIMD `libzstd` level 1 compression with incompressible block bypass and zero-extent collapse, pure RFC 8439 ChaCha20-Poly1305 AEAD, transparent replica bitrot self-healing on corrupt reads, and weekly background bitrot scrubbing (`--scrub-interval-secs`).
- **Dual Pool Backends**:
  - **Directory-backed pools** (`poolMode: dir`, e.g. `/var/lib/ichor/pool`) for side-by-side adoption on existing nodes without repartitioning.
  - **Raw block device pools** (`poolMode: block`, e.g. `/dev/disk/by-partlabel/ichor-nvme`) with free-slot tracking, proactive compaction before slot reuse, and automatic WAL checkpointing.
- **Replication & Self-Healing**:
  - `local` (1x): zero network overhead.
  - `async` (2x or 3x): batched compressed TCP shipping with zero-data-loss drain on graceful pod moves and automatic dirty-peer delta rebuild (`REPL_OP_LIST_LBA_HASHES`) after peer outages.
  - `sync` (2x or 3x): majority quorum writes + flush barriers with monotonic epoch fencing. 3-replica volumes survive any single node crash seamlessly with RPO=0. 2-replica volumes support controller witness auto-failover (`quorumPolicy: auto-failover`) and automatic delta rebuild on node return.
  - **Remote attach fallback**: if a pod lands on a node without a local replica, `ichor` transparently serves blocks over the encrypted peer channel from the primary.

### Native `ReadWriteMany` (`RWX`)
When a PVC requests `ReadWriteMany` (such as with the `ichor-rwx` StorageClass), `ichor-controller` provisions a normal replicated, compressed, checksummed `ichor` block volume and launches a tiny dedicated `ichor-share-<volID>` Deployment (~16 MiB RAM) running an embedded NFSv3 server (`go-nfs`) over a ClusterIP Service. Consumer pods on any number of nodes mount it concurrently via the stock Linux kernel NFS client, while `VolumeSnapshot` continues to take O(1) snapshots of the underlying `ichor` block volume.

---

## Prerequisites

- Linux kernel **`6.12+`** (`6.16+` recommended for instant live online `UBLK_CMD_UPDATE_SIZE` resize) with `ublk_drv` loaded (`CONFIG_BLK_DEV_UBLK=m` or `y`).
- On **Talos Linux** (`v1.14+` / Linux `6.18+`), load the in-tree `ublk_drv` module via `KernelModuleConfig`:

```yaml
apiVersion: v1alpha1
kind: KernelModuleConfig
name: ublk_drv
```

---

## Quick Start (Helm OCI)

Install directly from GHCR:

```bash
helm upgrade --install ichor oci://ghcr.io/janpuc/charts/ichor \
  --version 0.3.0 \
  --namespace ichor-system \
  --create-namespace \
  --set node.poolPath=/var/lib/ichor/pool \
  --set node.poolMode=dir
```

### Flux GitOps (`OCIRepository` + `HelmRelease`)

```yaml
apiVersion: source.toolkit.fluxcd.io/v1
kind: OCIRepository
metadata:
  name: ichor
  namespace: ichor-system
spec:
  interval: 15m
  layerSelector:
    mediaType: application/vnd.cncf.helm.chart.content.v1.tar+gzip
    operation: copy
  ref:
    tag: 0.3.0
  url: oci://ghcr.io/janpuc/charts/ichor
---
apiVersion: helm.toolkit.fluxcd.io/v2
kind: HelmRelease
metadata:
  name: ichor
  namespace: ichor-system
spec:
  chartRef:
    kind: OCIRepository
    name: ichor
  interval: 1h
  install:
    crds: CreateReplace
  upgrade:
    crds: CreateReplace
  values:
    encryption:
      enabled: true
    node:
      poolPath: /var/lib/ichor/pool
      poolMode: dir
      extentKiB: 16
    monitoring:
      serviceMonitor:
        enabled: true
      prometheusRule:
        enabled: true
```

---

## Multi-Pool Configuration (`fast` NVMe + `slow` HDD)

Each named pool runs in its own crash-isolated `ichor-engine-<name>` container (~3 MiB idle RAM) so slow HDD fsyncs never stall NVMe I/O:

```yaml
node:
  pools:
    - name: fast
      poolPath: /dev/disk/by-partlabel/ichor-nvme
      poolMode: block
      extentKiB: 16
      segmentMiB: 64
      replPort: 7420
      metricsPort: 9420
    - name: slow
      poolPath: /dev/disk/by-partlabel/ichor-hdd
      poolMode: block
      extentKiB: 64
      segmentMiB: 64
      replPort: 7422
      metricsPort: 9422

storageClasses:
  classes:
    - name: ichor-fast-local
      pool: fast
      replication: local
      replicas: "1"
    - name: ichor-fast-sync
      pool: fast
      replication: sync
      replicas: "2"
    - name: ichor-slow-async
      pool: slow
      replication: async
      replicas: "2"
```

---

## Built-In StorageClasses & Parameters

By default the chart creates five `StorageClass`es and one `VolumeSnapshotClass` (`ichor-snapshot`):

| StorageClass | Access Modes | Replication | Replicas | Encryption | Best For |
| :--- | :---: | :---: | :---: | :--- | :--- |
| `ichor-local` | `RWO` / `Block` | `local` | 1 | In-transit N/A | Caches, scratch, CNPG Postgres (app-replicated) |
| `ichor-async` | `RWO` / `Block` | `async` | 2 | AEAD in transit | App state, media metadata, low-latency writes |
| `ichor-sync` | `RWO` / `Block` | `sync` | 2 (auto-failover) | AEAD in transit | Small SQLite / state DBs needing RPO=0 |
| `ichor-encrypted` | `RWO` / `Block` | `sync` | 2 (auto-failover) | **AEAD in transit + at rest** | Secrets, auth DBs, sensitive user data |
| `ichor-rwx` | **`RWX`** | `async` | 2 | AEAD in transit | Shared configs, multi-pod media/model caches |

### Supported `StorageClass` Parameters
- `ichor.janpuc.com/pool`: named pool (`default`, `fast`, `slow`)
- `ichor.janpuc.com/replication`: `local`, `async`, or `sync`
- `ichor.janpuc.com/replicas`: `"1"`, `"2"`, or `"3"` (3-replica `sync` uses 2-of-3 majority quorum)
- `ichor.janpuc.com/quorumPolicy`: `auto-failover` or `strict`
- `ichor.janpuc.com/topologyMode`: `any` (default for replicated and RWX classes, omits immutable PV `spec.nodeAffinity` so pods can move to newly added nodes via remote-attach) or `strict` (default for single-replica `local` classes, pins PV `spec.nodeAffinity` to replica nodes)
- `ichor.janpuc.com/remoteAttachPolicy`: `auto-localize` (default for replicated `any` classes, automatically hydrates and live-cuts over persistent remote-attached volumes to local disk with zero pod restart after `controller.autoLocalize.dwellAfter`, then trims excess standby replicas after `trimAfter`), `fallback`, or `none`. Opt out an incomplete node or pool with `kubectl label node <node> ichor.janpuc.com/localize-<pool>=false` (or `ichor.janpuc.com/localize=false`)
- `ichor.janpuc.com/compression`: `"true"` (default) or `"false"`
- `ichor.janpuc.com/encrypted`: `"true"` or `"false"` (at-rest ChaCha20-Poly1305 using the cluster key Secret)
- `csi.storage.k8s.io/fstype`: `ext4` (default) or `xfs`

---

## CLI (`ichorctl`)

`ichorctl` is bundled inside the container image and auto-discovers cluster nodes via kubeconfig / in-cluster config for cluster-wide operations, or targets a specific node via `--sock` or `--agent http://<pod-ip>:7421`:

```bash
# Cluster-wide pool summary across all nodes (capacity, compression, heals, checksum errors)
ichorctl status

# Cluster-wide volume inventory (primary, replicas, epoch, logical/physical bytes, ratio)
ichorctl volumes

# Live replica management and PV node-affinity migration (resumable, 30m default timeout, override via --timeout)
ichorctl --timeout 1h add-replica <volume-id> <target-node>
ichorctl remove-replica <volume-id> <node>
ichorctl evacuate <node>
ichorctl migrate-pv --add-replica <target-node> <namespace/pvc>

# Node-level diagnostics and maintenance
ichorctl --agent http://10.42.1.14:7421 --pool fast pools
ichorctl --agent http://10.42.1.14:7421 scrub
ichorctl --agent http://10.42.1.14:7421 gc --min-dead-pct 40
ichorctl --agent http://10.42.1.14:7421 lag
ichorctl --agent http://10.42.1.14:7421 resync <volume-id> <peer-host:7420>
ichorctl --agent http://10.42.1.14:7421 failover --epoch 3 --degraded <volume-id>
```

---

## Observability

Both `ichor-engine` (`:9420/metrics`) and `ichor-csi` (`:9421/metrics`) expose Prometheus metrics, with an opt-in `ServiceMonitor`, `PrometheusRule`, and bundled Grafana dashboard (`monitoring.dashboards.enabled: true`, supporting both Grafana sidecar ConfigMaps and `grafana.integreatly.org/v1beta1` `GrafanaDashboard` via `monitoring.dashboards.grafanaOperator.enabled: true`) included in the Helm chart:

- Pool capacity, logical vs physical bytes, compression ratio, plus per-volume metrics (`ichor_volume_logical_bytes`, `ichor_volume_physical_bytes`, `ichor_volume_size_bytes`, `ichor_volume_epoch`)
- Read/write/flush/discard counters and latency histograms (`ichor_io_read_latency_seconds`, `ichor_io_write_latency_seconds`)
- Checksum errors (`ichor_checksum_errors_total`), transparent replica self-heals (`ichor_bitrot_heals_total`), background scrubs (`ichor_scrubs_total`), and torn WAL recoveries (`ichor_wal_torn_recovered_total`)
- Replication lag, bytes sent, fenced stale writes, dirty peers, and completed delta rebuilds (`ichor_replication_rebuilds_total`)
- Active `ublk` devices and successful `UBLK_F_USER_RECOVERY` reconnects (`ichor_ublk_recoveries_total`)
- Zero-churn CRD status patch counter (`ichor_csi_crd_status_patches_total`)

---

## Building and Testing Locally

Requirements: [Blood `v0.0.22+`](https://github.com/anomalyco/blood), `clang`, `lld`, `go 1.25+`, `helm`.

```bash
# 1. Check, unit-test, and crash-fuzz the Blood storage engine
blood check
blood test --show-output
blood test --seeds 0:32

# 2. Build the release data-plane binary (~880 KiB) and run the built-in benchmark
blood build ichor_engine.main --release -o ichor-engine
./ichor-engine bench --pool /tmp/ichor-bench --size-mb 32

# 3. Run Go tests and official Kubernetes csi-sanity against the live Blood engine
ICHOR_ENGINE_BIN="$PWD/ichor-engine" go test -v -race ./...

# 4. Lint the Helm chart
helm lint charts/ichor
```

---

## License

Apache 2.0
