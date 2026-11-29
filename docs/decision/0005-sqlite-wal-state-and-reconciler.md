# 0005: SQLite WAL metadata store and crash-recovery reconciler

- **Date:** 2026-11-29
- **Status:** Accepted
- **Supersedes:** None
- **Superseded by:** None
- **Related:** [0002: Per-VM shim and libkrun default VMM](./0002-per-vm-shim-and-libkrun-default-vmm.md), [0004: CoW disk snapshots and tiered restore](./0004-cow-disk-snapshots-and-tiered-restore.md)

## Context

In a CLI-first, daemonless architecture where multiple users and coding agents concurrently create, snapshot, fork, and destroy sandboxes against a single workspace, state must remain consistent across parallel CLI invocations. Additionally, coding agents frequently crash, time out, or get canceled, leaving behind orphaned shim processes, stale Unix sockets, and unreferenced disk layers.

## Decision

1. **Use embedded SQLite in WAL mode (`PRAGMA journal_mode=WAL`, bounded `busy_timeout`, foreign keys enabled)** as the single source of truth for local workspace metadata:
   - Sandboxes (including explicit lifecycle state, `workspace_id`, `owner_id`, shim PID, socket path, `ttl`, `idle_timeout`, timestamps).
   - Snapshots (parent lineage, disk/workspace/memory refs, retention pins).
   - Image/layer reference tracking for safe garbage collection.
2. **Enforce an explicit Sandbox Lifecycle State Machine** in `fleet-core` persisted transactionally:
   `Creating -> Starting -> Running -> Stopping -> Stopped | Failed` (plus `Snapshotting` / `Destroyed` transitions).
3. **Implement an idempotent Reconciler & Reaper** inside `fleet-engine`:
   - Triggered opportunistically on CLI commands (lightweight check), via explicit `fleet reap` / `fleet prune`, and periodically when `fleet-server` runs.
   - Detects dead shim PIDs, enforces expired TTLs and idle timeouts, cleans leaked sockets/temp dirs, and respects `owner_id` scoping on user-initiated cleanup.

## Alternatives Considered

- **Flat JSON files per sandbox:** Prone to race conditions, partial writes, and slow scans when listing/filtering sandboxes across concurrent CLI calls.
- **External database (PostgreSQL / Redis):** Completely unnecessary operational dependency for a local single-host runtime.
- **In-memory state in a mandatory daemon:** Contradicts the CLI-first, daemonless v1 model and loses state on daemon restart unless persisted anyway.

## Consequences

- **Positive:** Zero external infrastructure; ACID transactions across concurrent CLI invocations; clean lineage queries for snapshot trees and garbage collection; self-healing cleanup of crashed agent sandboxes.
- **Negative / Trade-offs:** Requires schema migrations from day one and careful handling of filesystem permissions when multiple OS users access a shared workspace database directory.
