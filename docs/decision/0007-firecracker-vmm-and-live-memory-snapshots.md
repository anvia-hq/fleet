# 0007: Firecracker VMM Backend (Apache-2.0) and Tier 3 Live Memory-State Snapshots

- **Date:** 2026-11-29
- **Status:** Accepted
- **Supersedes:** None
- **Superseded by:** None
- **Related:** [0002: Per-VM shim and libkrun default VMM](./0002-per-vm-shim-and-libkrun-default-vmm.md), [0003: Versioned vsock guest control plane](./0003-vsock-versioned-guest-control-plane.md), [0004: CoW disk snapshots and tiered restore](./0004-cow-disk-snapshots-and-tiered-restore.md), [0006: Host-mediated egress and secret injection](./0006-host-mediated-egress-and-secret-injection.md)

## Context

`fleet` uses upstream `libkrun` (Apache-2.0) as its default cross-platform VMM on macOS (Apple Silicon HVF) and Linux (KVM), delivering fast cold boots and Tier 1 CoW disk snapshots + Tier 2 `WarmPool` checkout.

However, upstream `libkrun` does not expose C APIs to pause vCPUs, serialize guest RAM and device state to files, and resume from a memory snapshot. Maintaining a private fork of `libkrun` would introduce heavy ongoing hypervisor maintenance burden and break compatibility with standard packaged `libkrun` libraries.

At the same time, coding-agent workflows on Linux KVM hosts benefit enormously from **Tier 3 live memory-state snapshots** (sub-20ms suspend/resume and live branching with warm language servers, loaded Python/Node runtimes, and in-memory state preserved).

## Decision

1. **Add Firecracker (Apache-2.0) as a pluggable Linux KVM `VmDriver` backend (`--driver firecracker`):**
   - Preserve per-VM process isolation ([ADR 0002](./0002-per-vm-shim-and-libkrun-default-vmm.md)): `fleet-engine` spawns `fleet-shim --driver firecracker`, which supervises the `firecracker` child process inside a private `0o700` per-sandbox working directory (`<base>.d/`) over a `0o600` Unix domain API socket.
   - Configure canonical **relative** device paths inside each sandbox's working directory (`vsock.sock` for `PUT /vsock`, `rootfs.ext4` for `PUT /drives/rootfs` CoW-cloned from the base image with `0o600` permissions). Because `vmstate.bin` records these relative paths, any number of concurrent forks can restore from the same immutable snapshot into their own private working directories without `EADDRINUSE`, shared-RW ext4 corruption, or cross-sandbox proxy hijacking.
   - Communicate with guest `fleet-agent` over Firecracker's standard hybrid `virtio-vsock` Unix socket:
     - Host → guest control/exec/PTY connections initiate with `CONNECT <port>\n` / `OK <host_port>\n` on `<vm_workdir>/vsock.sock` before framing `fleet-proto`.
     - Guest → host egress proxy connections (`fleet-net`) bind `<vm_workdir>/vsock.sock_<proxy_port>` so the guest agent and host egress proxy remain unchanged.
   - Propagate sandbox `guest_env` (user env, `HTTP_PROXY`/`HTTPS_PROXY`, `SSL_CERT_FILE`, and opaque secret placeholders) as baseline defaults on forwarded `Exec` and `PtyOpen` requests, and push each sandbox's fresh ephemeral MITM CA certificate into guest `/etc/fleet/ca.pem` over vsock (`AgentRequest::FsWrite`) on both cold boot and Tier 3 memory restore.
   - Keep `libkrun` as the default cross-platform backend on macOS and Linux (especially where `virtiofs` host workspace mounting and zero-kernel-setup operation are desired).

2. **Capability-Gated Tier 3 Live Memory Snapshots:**
   - Gate memory snapshots via `VmDriver::capabilities().live_memory_snapshot` and `VmDriver::backend_abi()`.
   - Calling `snapshot(..., include_memory = true)` on a driver without `live_memory_snapshot` fails explicitly with `CoreError::UnsupportedCapability` (HTTP `501 Not Implemented`).
   - On Firecracker, `ShimRequest::MemorySnapshot` executes:
     1. Guest `SyncFs` flush (from `fleet-engine`).
     2. `PATCH /vm` (`{"state":"Paused"}`).
     3. `PUT /snapshot/create` (`{"snapshot_type":"Full","snapshot_path":...,"mem_file_path":...}`) **and**, while still paused, CoW-clones `<vm_workdir>/rootfs.ext4` into the same staging directory so guest RAM and block-device disk capture the exact same crash-consistent instant (zero RAM-vs-disk time-skew).
     4. Unconditional `PATCH /vm` (`{"state":"Resumed"}`) on both success and failure so a failed snapshot never leaves a live VM wedged in `Paused` state.
   - Commit the staged memory snapshot directory atomically via a single directory rename into `<data_dir>/snapshots/<snapshot_id>/memory/{vmstate.bin, mem.bin, rootfs.ext4}` with private `0o700` directory, `0o400` read-only `vmstate.bin`/`mem.bin`, and `0o600` `rootfs.ext4`, recording a domain-separated SHA-256 digest (full `vmstate.bin` bytes + exact byte lengths and 64 KiB head/middle/tail samples of `mem.bin` and `rootfs.ext4`), total size, and `backend_abi` in `Snapshot.memory`.

3. **ABI-Checked Restore and Zero-Copy Memory / CoW Disk Isolation on Fork:**
   - When forking from a snapshot containing `memory: Some(_)`:
     - If the active driver reports `live_memory_snapshot == true` and matching `backend_abi`, `fleet-storage` verifies the snapshot digest (failing closed on missing files, symlinks, or corruption), shares the immutable `0o400` `mem.bin` zero-copy across forks (Firecracker maps guest RAM via `MAP_PRIVATE` kernel CoW and never mutates the backing file), CoW-clones writable `rootfs.ext4` once into the new sandbox's private directory (linked into `<vm_workdir>/rootfs.ext4` without a redundant copy), and `fleet-shim` boots Firecracker via `PUT /snapshot/load` (`resume_vm: true`).
     - If the active driver lacks `live_memory_snapshot` or has a mismatched `backend_abi`, `fork` gracefully falls back to Tier 1 CoW disk boot unless the caller sets `require_memory = true` (which fails closed with `CoreError::UnsupportedCapability`).

4. **Zero-Leak Secret Invariant Preserved:**
   - Because raw host secrets never enter guest memory or environment ([ADR 0006](./0006-host-mediated-egress-and-secret-injection.md)), guest RAM snapshots (`mem.bin`) contain at most opaque placeholders and never raw credentials. Restored forks attach to fresh per-sandbox `fleet-net` proxy instances and receive their own fresh ephemeral CA cert over vsock.

## Alternatives Considered

- **Fork and maintain a custom `libkrun` with RAM snapshot patches:** High maintenance burden across kernel/HVF/KVM updates and breaks system-installed `libkrun` packages.
- **Replace `libkrun` entirely with Firecracker:** Breaks macOS Apple Silicon local execution (Firecracker is Linux KVM only).
- **Use QEMU for memory snapshots:** Heavier attack surface, slower boot/restore latency, and higher per-VM memory overhead than Firecracker.

## Consequences

- **Positive:** Apache-2.0 licensing end-to-end; live memory+vCPU+disk snapshots and isolated concurrent forks on Linux KVM; upstream `libkrun` stays clean and unpatched for macOS + Linux; one unified `Snapshot` / CLI / HTTP API model across Tier 1, Tier 2, and Tier 3.
- **Negative / Trade-offs:**
  - Firecracker requires a Linux KVM host, an uncompressed Linux kernel (`vmlinux`), and a block-device rootfs image (`ext4`) rather than `virtiofs` directory roots; live Firecracker execution is verified on Linux KVM while macOS tests exercise the full Firecracker HTTP-over-UDS and vsock `CONNECT` protocol against in-process UDS harnesses.
  - Sampled SHA-256 verification (full `vmstate.bin` + exact sizes and head/middle/tail windows of `mem.bin`/`rootfs.ext4`) keeps Tier 3 RAM forks around ~57ms end-to-end on Linux KVM while detecting truncation and boundary corruption; full interior bit-rot detection across multi-hundred-MiB RAM images would require fs-verity or chunked Merkle trees if desired for untrusted storage backends.
