# Architecture Decision Records

This directory contains numbered Architecture Decision Records (ADRs) for `fleet`.

Before making an architectural, storage, protocol, security, or tooling change, inspect existing ADRs here so new work aligns with active decisions—or explicitly supersedes them with bidirectional links.

## Index

| ID | Decision | Status | Date |
| --- | --- | --- | --- |
| [0001](./0001-layered-cargo-workspace-architecture.md) | Layered Cargo workspace architecture (CLI-first, API-later) | Accepted | 2026-11-29 |
| [0002](./0002-per-vm-shim-and-libkrun-default-vmm.md) | Per-VM shim process and `libkrun` as default cross-platform VMM | Accepted | 2026-11-29 |
| [0003](./0003-vsock-versioned-guest-control-plane.md) | Versioned `virtio-vsock` control plane with static `fleet-agent` PID 1 | Accepted | 2026-11-29 |
| [0004](./0004-cow-disk-snapshots-and-tiered-restore.md) | Copy-on-write disk snapshots, workspace forks, and tiered fast restore | Accepted | 2026-11-29 |
| [0005](./0005-sqlite-wal-state-and-reconciler.md) | SQLite WAL metadata store and crash-recovery reconciler | Accepted | 2026-11-29 |
| [0006](./0006-host-mediated-egress-and-secret-injection.md) | Host-mediated egress proxy and placeholder-based secret injection | Accepted | 2026-11-29 |
| [0007](./0007-firecracker-vmm-and-live-memory-snapshots.md) | Firecracker VMM backend (Apache-2.0) and Tier 3 live memory-state snapshots | Accepted | 2026-11-29 |
| [0008](./0008-mcp-stdio-server-over-in-process-router.md) | MCP stdio server as a thin adapter over the in-process `fleet-server` router | Accepted | 2026-11-29 |
| [0009](./0009-opt-in-egress-modes-and-operator-internal-allowlist.md) | Opt-in unrestricted egress, long-lived tunnels, and an operator internal-host allowlist | Accepted | 2026-11-29 |
| [0010](./0010-sandbox-provider-lifecycle-primitives.md) | Restartable sandboxes, lease updates, independent snapshots, and fail-closed images | Accepted | 2026-11-29 |
| [0011](./0011-fleet-top-read-only-tui-monitor.md) | `fleet top` read-only terminal monitor | Accepted | 2026-11-29 |
| [0012](./0012-activity-event-log.md) | Append-only activity event log | Accepted | 2026-11-29 |
| [0013](./0013-versioned-compare-and-swap-for-sandbox-rows.md) | Versioned compare-and-swap for sandbox row writes | Accepted | 2026-12-03 |
| [0014](./0014-shim-self-registration-and-sandbox-directory-lock.md) | Shim self-registration and exclusive lock in the sandbox directory | Accepted | 2026-12-03 |

## Lifecycle Rules

- Sequence numbers are 4-digit zero-padded (`NNNN-kebab-case-slug.md`) and never reused.
- Valid statuses: `Proposed`, `Accepted`, `Superseded`, `Deprecated`, `Canceled`.
- Historical ADRs are never deleted; when replaced, update both the new ADR (`Supersedes`) and the prior ADR (`Status` + `Superseded by`).
