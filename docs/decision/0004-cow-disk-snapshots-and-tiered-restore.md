# 0004: Copy-on-write disk snapshots, workspace forks, and tiered fast restore

- **Date:** 2026-11-29
- **Status:** Accepted
- **Supersedes:** None
- **Superseded by:** None
- **Related:** [0002: Per-VM shim and libkrun default VMM](./0002-per-vm-shim-and-libkrun-default-vmm.md), [0003: Versioned vsock guest control plane](./0003-vsock-versioned-guest-control-plane.md)

## Context

`fleet` serves a single workspace shared by multiple users and multiple concurrent coding-agent sandboxes, with a core priority that snapshots and forks be **as fast as possible** on both macOS and Linux.

Two constraints must be solved simultaneously:
1. Multiple concurrent agents must not corrupt each other's workspace files when editing or building the same project.
2. Snapshot creation and restore/fork latency must be minimal today on macOS + Linux, while leaving a clean architectural path to sub-20ms live memory snapshots in the future.

## Decision

1. **Content-Addressed Immutable Base Store:**
   - Pull OCI images and unpack immutable base layers into a content-addressed store using atomic write-to-temp + `rename` commits so concurrent users share cached layers safely without read locks.
2. **Per-Sandbox CoW Workspace & Rootfs Forking:**
   - By default, never attach the host workspace directly read-write to multiple sandboxes. Instead, fork a per-sandbox writable copy using OS-native copy-on-write:
     - **macOS (APFS):** `clonefile` (~1–5ms, zero initial extra space).
     - **Linux:** `overlayfs` or `FICLONE` reflinks (with clean fallback when the underlying filesystem lacks reflink support).
   - Provide explicit host-side `diff` and `export`/`apply` workflows to bring reviewed agent changes back into the workspace.
3. **Three-Tier Fast Snapshot Architecture:**
   - **Tier 1 (v1):** Instant CoW disk snapshots (`fleet-agent` flushes guest buffers via `SyncFs`, host CoW-clones the writable diff/workspace layer) paired with sub-100ms cold boot.
   - **Tier 2 (v1.5):** Optional **Warm VM Pool** of pre-booted idle sandboxes per base image/snapshot for <20ms agent checkout.
   - **Tier 3 (Future):** Capability-gated **Live Memory + vCPU Snapshots** (e.g., Firecracker on Linux, Virtualization.framework on macOS).
   - Model snapshots in `fleet-core` as `{ id, parent_id, disk_ref, workspace_ref, memory_ref: Option<MemorySnapshotRef>, backend_abi }` so all three tiers share one unified API and CLI model.

## Alternatives Considered

- **Shared read-write bind mount of the workspace:** Causes race conditions, corrupted build caches (`target/`, `node_modules/`), and broken git state when multiple users or agents run concurrently.
- **Full directory copies (`cp -r`) per sandbox/snapshot:** Too slow (seconds to tens of seconds) and wastes gigabytes of disk space on large repositories.
- **Block v1 on full live RAM snapshots across macOS + Linux:** Significantly delays delivery and forces two distinct hypervisor backends immediately.

## Consequences

- **Positive:** Near-instant (~5–20ms) disk snapshots and workspace forks on macOS APFS and modern Linux filesystems; safe concurrent multi-agent operation on a single workspace; clean upgrade path to warm pools and live memory snapshots without breaking APIs.
- **Negative / Trade-offs:** Platform-specific CoW code paths (`clonefile` vs `FICLONE`/`overlayfs`) must be well-tested, and Linux filesystems without reflink support will need an `overlayfs` or sparse-image strategy to avoid slow full copies.
