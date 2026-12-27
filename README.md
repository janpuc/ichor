# ichor

Crash-isolated Kubernetes CSI block storage engine written in Blood (`v0.0.22+`) on Linux `ublk` and `io_uring`, requiring zero out-of-tree kernel modules on stock Talos Linux `6.18+`.

## Architecture

- **Data Plane (`engine/`)**: Single-node Blood daemon (`ichor-engine`, ~2.3 MiB idle RSS) exposing local block devices via Linux `ublk` (`io_uring` `SQE128`/`CQE32`) with `UBLK_F_USER_RECOVERY` and `UBLK_F_USER_RECOVERY_REISSUE` so running pods survive daemon restarts without I/O errors.
- **Extent Store & WAL**: 64 KiB append-only Copy-on-Write extents with inline `zstd` compression (automatic incompressible skip and zero-block collapse), per-extent `xxHash64` + `CRC32C` silent-bitrot verification, crash-consistent WAL with strict data-then-WAL `fdatasync` ordering on `FLUSH`/`FUA`, `DISCARD`/`WRITE_ZEROES`, online GC compaction, and O(1) CoW snapshots and clones.
- **Dual Pool Backends**: Supports both directory-backed extent pools (such as `/var/lib/ichor/pool` on `/var`) and raw block device pools (`/dev/disk/by-partlabel/...`).
- **Per-Volume Replication**:
  - `local`: 1 replica, zero network overhead
  - `async`: 2 replicas, batched compressed TCP shipping with zero-data-loss drain on graceful unmount or pod move
  - `sync`: 2 replicas, quorum write + strict flush ack with monotonic epoch fencing against split-brain
  - Remote attach fallback with optional background local hydration
- **Control Plane (`cmd/ichor-csi`, `cmd/ichorctl`)**: Kubernetes CSI v1.9+ driver (`ichor.janpuc.com`), zero-churn `ichor.janpuc.com/v1alpha1` CRDs (`IchorNode`, `IchorVolume`, `IchorSnapshot`), Prometheus `/metrics`, and `ichorctl` operator CLI.

## Local Verification

```bash
blood check
blood test --show-output
blood test --seeds 0:32
go test -v -race ./...
helm lint charts/ichor
```

## Installing with Helm OCI

```bash
helm install ichor oci://ghcr.io/janpuc/charts/ichor \
  --namespace ichor-system \
  --create-namespace
```
