# 0010: Restartable sandboxes, lease updates, independent snapshots, and fail-closed images

- **Date:** 2026-11-29
- **Status:** Accepted
- **Supersedes:** None
- **Superseded by:** None
- **Related:** [0004: CoW disk snapshots and tiered restore](./0004-cow-disk-snapshots-and-tiered-restore.md), [0005: SQLite WAL metadata store and reconciler](./0005-sqlite-wal-state-and-reconciler.md), [0006: Host-mediated egress and secret injection](./0006-host-mediated-egress-and-secret-injection.md), [0009: Opt-in egress modes and operator internal allowlist](./0009-opt-in-egress-modes-and-operator-internal-allowlist.md)

## Context

External orchestrators drive `fleet-server` as a sandbox provider. They stop sandboxes to save resources and need to start them again, they hold leases for sandboxes whose activity the host cannot see (a guest-initiated WebSocket), they fork snapshots into networked sandboxes, and they delete old snapshots without tracking every fork. They also hit two sharp edges: an unpulled image silently produced an empty rootfs, and single-owner clients had to send an owner header on every call.

## Decision

1. **`Stopped -> Starting -> Running` is implemented as `FleetEngine::start`** (`POST /v1/sandboxes/{id}/start`, `fleet start`, MCP `sandbox_start`). Schema v3 persists the non-secret runtime config (`limits`, `egress`, `env`, creation TTL). Start reuses the preserved rootfs and workspace fork, re-attaches networking from the stored egress policy, and grants a fresh TTL window and activity timestamp. A failed start marks the sandbox `Failed` but never deletes its disk. **Sandboxes that had secret bindings cannot be restarted**: real secret values live only in host memory and are dropped on stop (ADR 0006), and persisting them would break "secrets never touch disk". Callers create a new sandbox instead.
2. **Firecracker keeps a persistent writable `rootfs.ext4`** under the sandbox's storage directory (`StorageDriver::persistent_disk_path`). The shim seeds it from the base image on first boot and links the VM workdir to it; `stop` removes only the link, and `destroy` removes the file with the sandbox directory.
3. **Leases are editable** (`PATCH /v1/sandboxes/{id}`, `fleet extend`, MCP `sandbox_extend`): a new TTL measured from now, a new idle timeout or `null` to disable idle reaping, and a `touch` heartbeat. The change is one atomic SQL transaction, so a concurrent state transition cannot be clobbered, and `reconcile` reads the persisted deadlines. TTL still always applies (capped at one year), so a sandbox can never become immortal; "externally managed" means only that idle reaping is off.
4. **Disk snapshots are independent copies**, so deleting one never fails because of forks or child snapshots: they only lose their lineage link (`parent_snapshot`/`parent_id` become `NULL`). A snapshot with **memory** state stays protected (`409 snapshot_in_use`) while any sandbox with a live VM was restored from it, because Firecracker maps its `mem.bin`. Disk-only snapshots of Firecracker sandboxes capture the `rootfs.ext4` (running after `sync_fs`, or stopped), and forks boot an independent CoW copy of it.
5. **Fork requests accept `egress`, `env`, and `secrets`** and run through the same validation, reserved-env checks, operator gates (ADR 0009), and secret rollback as create (one shared helper).
6. **Images fail closed.** Creating from an unpulled image returns `404 image_not_found` and leaves no record or empty rootfs behind. `--auto-pull-images` (`FLEET_AUTO_PULL_IMAGES`) opts into pulling on demand. The default image is operator-configured (`--default-image`, default `alpine:3.20`), not a hardcoded registry path.
7. **`--default-owner` is a convenience for authenticated single-owner clients.** It applies only when the server enforces a Bearer token (it refuses to start otherwise) and only when `X-Fleet-Owner` is absent; an explicit header always wins, so isolation between owners is unchanged. It is never applied to an unauthenticated server.

## Alternatives Considered

- **Storing secrets to allow restart:** rejected; it would write credentials to SQLite or disk.
- **Reference-counting snapshots so deletion waits for forks:** rejected for disk snapshots because forks already hold full CoW clones, so the counting only produced 409s with no safety benefit.
- **A `detached` exec flag:** not needed. The agent already spawns commands in their own process group and only kills the direct child, so `nohup ... >> log 2>&1 < /dev/null &` survives exec completion (covered by a test); a command that keeps the exec pipes open still blocks until its timeout, which is documented.
- **`fs/write` into the guest rootfs through the agent's `FsWrite`:** deferred. It needs a new driver and shim RPC path; workspace-backed `fs` and `exec` cover current use.

## Consequences

- **Positive:** orchestrators can stop/start, lease, fork, and delete without bookkeeping, and misconfigured images surface immediately.
- **Negative / Trade-offs:** restart needs a fresh egress attach, so a stopped sandbox's proxy port changes; a restarted sandbox cold-boots (no live memory resume); `start` grants the most recently requested TTL window (the creation TTL unless a lease update changed it); the API record's `idle_timeout_ms` is now nullable.
