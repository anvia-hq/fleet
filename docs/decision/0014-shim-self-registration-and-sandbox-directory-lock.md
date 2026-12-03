# 0014: Shim self-registration and exclusive lock in the sandbox directory

- **Date:** 2026-12-03
- **Status:** Accepted
- **Supersedes:** None
- **Superseded by:** None
- **Related:** [0002: Per-VM shim and libkrun default VMM](./0002-per-vm-shim-and-libkrun-default-vmm.md), [0004: CoW disk snapshots and tiered restore](./0004-cow-disk-snapshots-and-tiered-restore.md), [0005: SQLite WAL state and reconciler](./0005-sqlite-wal-state-and-reconciler.md), [0013: Versioned compare-and-swap for sandbox rows](./0013-versioned-compare-and-swap-for-sandbox-rows.md)

## Context

ADR 0002 runs each VM in its own `fleet-shim` process. `ShimVmDriver` spawns it with `process_group(0)` so that it survives the CLI exiting. The engine learns the shim's pid and socket only when `driver.start` returns, and it persists them only in its next row write. The sandbox's disk lives at `<storage_root>/sandboxes/<id>/{rootfs,workspace}`, and the socket lives at `<run_dir>/<id>.sock`.

The Quint model in [`specs/sandbox_lifecycle.qnt`](../../specs/sandbox_lifecycle.qnt) found that the database row alone cannot track every running VM. With versioned CAS from ADR 0013 in place, the model still finds these failures (see [`specs/README.md`](../../specs/README.md)):

- **F3:** two VMs boot on the same rootfs and workspace when a `start` races a `create` that is still booting. `driver.start` also unlinks any existing socket at the path before spawning, so the first shim becomes unreachable.
- **F5:** when `driver.stop` errors, the handle is cleared while the VM may still be running. `destroy` of the `Failed` row then deletes the disk under it.
- **F6:** if the engine process dies (Ctrl-C, OOM, crash) between spawning the shim and writing the handle, the VM runs with nothing recording it. The reconciler later fails the stale `Starting` row, and `destroy` deletes the disk under the still-running VM.
- **F7:** a stale `create` whose row was failed and destroyed boots its VM on the fresh disk of a new sandbox that reused the same id. The new sandbox's failed-create cleanup then deletes that disk.

Each of these happens in a window where only the shim knows it is alive. The fix is to have the shim record itself in a place every deleter must check.

## Decision

1. **The shim registers itself in the sandbox directory before it boots the VM.**
   - `fleet-shim --sandbox-dir <dir>` opens `<dir>/shim.lock` (`SHIM_LOCK_FILE` in `fleet-core`). It never creates the directory itself, so it cannot register in a directory `destroy` already deleted.
   - It takes an exclusive, non-blocking `flock` and writes `{pid, control_socket, started_at_ms}` (`fleet_vmm::registration::ShimRegistration`), then fsyncs. Only then does it boot the VM.
   - The lock's descriptor is made inheritable, so the VM child process (`--enter-krun`, `firecracker`) holds the lock too. Because `flock` belongs to the open file, the lock is released only when both the shim and its VM child have exited, including on `SIGKILL`. A held lock therefore means a live VM.
2. **The lock makes a sandbox directory single-VM.**
   - **Refusal:** a shim that cannot take the lock exits with status 75 (`SHIM_EXIT_SANDBOX_LOCKED`) before booting, and `driver.start` returns `CoreError::ConcurrentModification` (ADR 0013).
   - **Socket:** `ShimVmDriver` no longer unlinks an existing socket when it has a sandbox directory. The shim removes a stale socket after it holds the lock. While the socket still answers for another pid, the driver keeps waiting for its own shim instead of killing it.
3. **Storage takes the same lock before it deletes or rewrites anything in the directory.**
   - `cleanup_sandbox` deletes the directory while holding the lock, and refuses while a VM holds it. A shim cannot register while the directory is being removed.
   - `prepare_rootfs`, `fork_workspace` and `anchor_snapshot_workspace` also hold the lock while they clear and re-clone. A reused id's leftover VM therefore makes `create` fail rather than rewriting the disk under that VM.
   - This needs no `unsafe`: both `fleet-storage` and `fleet-vmm` use `rustix::fs::flock`.
4. **Whoever deletes a sandbox directory first stops every VM registered in it.**
   - `FleetEngine::release_storage` calls `VmDriver::stop_registered(sandbox_dir)` before `cleanup_sandbox`. `destroy`, `mark_create_failed` and the losing-writer path from ADR 0013 all go through it.
   - For `ShimVmDriver`, `stop_registered` sends `Stop` over the registered socket, then `SIGTERM`, then `SIGKILL` to the shim's process group, until the lock is free (at most 12 s).
   - The mock driver holds real lock files, so engine tests exercise the same rules.
5. **The reconciler stops registered VMs only after its versioned write to `Failed` wins (ADR 0013)**, for dead `Running` rows and for stale transitional rows. It never does so on a stale read.
6. **An interrupted `destroy` is finished by the reconciler.** If deleting storage fails after `destroy` claimed `Destroyed` (for example, a VM would not stop), the row stays `Destroyed`. Once that claim is older than `STALE_TRANSITION_MS`, the reconciler retries the stop, cleanup and removal.
7. **A failed `driver.stop` keeps the sandbox recoverable.** The row may still move to `Failed` with its handle cleared. The registration remains while the VM runs, so the later `destroy` stops it before any disk is deleted.

**Not done: scanning for orphaned directories.** The proposal also had the reconciler scan for directories whose row is gone but whose lock is held. The paths above never remove a row before its storage is released, so no such orphan can arise from them. A directory scan is left for when another deletion path needs it.

## Alternatives Considered

- **Persist the handle in the row before `driver.start` returns** (two-phase: reserve, then spawn). This narrows the window but cannot close it: the engine can still die between the spawn and the write. It also does not prevent a second VM on the same disk.
- **Lock files under `<run_dir>`, keyed by sandbox id.** A deleter of the sandbox directory might not look there. If the id is reused, the lock describes the wrong incarnation unless it also carries a nonce. Putting the registration inside the directory being deleted makes "check before delete" structural.
- **Per-incarnation storage directories (`sandboxes/<id>-<nonce>/`).** This removes F7 entirely, because a stale create can never see a new incarnation's disk. It does not address F3, F5 or F6 on its own. It is compatible with this decision and worth adopting later. It changes the storage layout and every path helper, so it is left out here.
- **A long-running supervisor daemon that owns all VMs.** This contradicts the daemonless, CLI-first model in ADR 0001 and ADR 0005.

## Consequences

- **Positive:**
  - A running VM is always discoverable from its sandbox directory, whatever the engine process did. This closes the engine-crash leak (F6).
  - Exclusive ownership of rootfs and workspace is enforced by the kernel rather than by engine bookkeeping (F3).
  - No disk is deleted under a live VM (F5, F7).
  - Together with ADR 0013, the six lifecycle invariants in `specs/sandbox_lifecycle.qnt` hold under exhaustive TLC exploration at the model's scope.
- **Negative / Trade-offs:**
  - The on-disk contract changes: a new `shim.lock` file in every sandbox directory.
  - `fleet-shim` must take the lock before booting. The mock driver emulates the lock with real files so engine tests exercise it.
  - Every engine path that deletes storage must go through `release_storage`. A path that skips the sweep cannot delete under a live VM, because `cleanup_sandbox` refuses, but it fails instead of cleaning up.
  - The inherited lock descriptor for libkrun/Firecracker children is not covered by CI, which has no VMM. It is covered only by the mock backend's tests and by manual runs.
  - `flock` semantics differ on network filesystems. The storage root must be on a local filesystem, which ADR 0004's CoW requirements (APFS/reflink) already imply.
