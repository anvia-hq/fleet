# 0013: Versioned compare-and-swap for sandbox row writes

- **Date:** 2026-12-03
- **Status:** Accepted
- **Supersedes:** None
- **Superseded by:** None
- **Related:** [0005: SQLite WAL state and reconciler](./0005-sqlite-wal-state-and-reconciler.md), [0010: Sandbox provider lifecycle primitives](./0010-sandbox-provider-lifecycle-primitives.md), [0014: Shim self-registration and exclusive lock in the sandbox directory](./0014-shim-self-registration-and-sandbox-directory-lock.md)

## Context

`FleetEngine` operations span several `.await` points (storage preparation, `driver.start`, `driver.stop`, snapshotting), and several of them can run at once against the same sandbox: concurrent CLI invocations, the reconciler, and TTL reaping (ADR 0005). Each operation reads the sandbox row, does slow work, and then writes the row again.

Today these final writes use three different primitives:

- `store.update` overwrites the whole row with no check (`create_internal`'s `Starting` and `Running` writes, `mark_create_failed`).
- `store.update_if_state` and `transition_if_state` compare the **state only** (`start`, `fail_start`, `stop_inner`, snapshot completion, the reconciler).

`update` and `update_if_state` also skip `SandboxState::can_transition_to`.

The Quint model in [`specs/sandbox_lifecycle.qnt`](../../specs/sandbox_lifecycle.qnt) explores every interleaving of these operations. It found that the current code breaks the lifecycle state machine and the ADR 0010 secret rule (see [`specs/README.md`](../../specs/README.md)):

- **F1:** `create` writes `Starting` and then `Running` over a row that the reconciler failed and `destroy` then claimed, so a destroyed sandbox comes back. `mark_create_failed` can likewise write `Stopped -> Failed`.
- **F2:** a `stop` during boot is undone when `create` later writes `Running`. A sandbox with secret bindings then runs again after it stopped.
- **F4:** a state-only check cannot tell "still `Running`" from "`Running` again after a stop and restart". The reconciler fails a healthy sandbox on a stale `is_alive` result, and it calls `driver.stop` on the handle it listed *before* its CAS.

All three are lost updates: a writer acts on a row that changed after it last saw it.

## Decision

1. **Add a lifecycle version to every row.** Migration v5 adds `sandboxes.version` and a one-row `lifecycle_version` counter.
   - **When it changes:** every lifecycle write (`insert`, `transition_if_state`, `transition_if_version`) takes the next counter value in the same transaction.
   - **Why a store-wide counter:** the counter is shared by all rows, so a sandbox id that is destroyed and reused never repeats a version that a request on the old sandbox still holds. A per-row counter would restart and could match.
   - **What doesn't change it:** lease edits and activity touches, so a heartbeat during a boot does not make `create` or `start` lose.
   - **Why not `state_updated_at_ms`:** two writes in the same millisecond would get the same value.
2. **Every write that finishes or abandons a multi-step operation is a versioned CAS.** The store gets one primitive:
   ```rust
   async fn transition_if_version(
       &self, id: &SandboxId, expected_version: u64, expected: SandboxState,
       next: SandboxState, patch: RowPatch, now_ms: u64,
   ) -> Result<Option<StoredSandbox>, CoreError>;
   ```
   It applies `next` and `patch` (VM handle, storage paths, `last_active_at_ms`, `ttl_ms`) only when both the version and the state match. It validates with `SandboxState::transition_to`, and returns the new row (with its new version) or `None`.
3. **Each operation carries the version it last wrote or read.** The writes that change are `create_internal`'s two writes, `mark_create_failed`, `start`'s completion, `fail_start`, stop completion, snapshot completion, and every reconciler transition.
4. **A writer that loses the CAS gives up instead of retrying.** It stops any VM it booted. It cleans up storage only if the row no longer exists. Then it returns a new `CoreError::ConcurrentModification { sandbox_id }` error. The version check never overrides what another writer did.
5. **The reconciler acts only after its CAS wins.** It CASes `Running -> Failed` or `<transitional> -> Failed` on the version it listed. Only if that succeeds does it stop the VMs registered for the sandbox (ADR 0014). It never calls `driver.stop` on a handle it read before the CAS.
6. **Retire unconditional lifecycle writes.** `update_if_state` is removed. `update` remains for non-lifecycle fields, and the store refuses an `update` that changes `state` or the VM handle. `transition_if_state` (a state-only CAS) remains only for claiming a sandbox at the start of an operation, where the read and the write are one atomic call.

## Alternatives Considered

- **Keep state-only CAS and add more state checks.** This fixes F1 but not the ABA cases (F2, F4): `Stopped -> Starting -> Running` returns the row to a state an old writer expects.
- **Use `state_updated_at_ms` as the version.** It needs no migration, but it is not unique within a millisecond, and `FixedClock` in tests makes collisions certain.
- **Serialize all operations per sandbox with an engine mutex or a SQLite `BEGIN IMMEDIATE` held across the operation.** This doesn't work across processes in the daemonless CLI model. Holding a write lock across a multi-second VM boot would block every other sandbox.
- **Make `stop` refuse a `Starting` sandbox that has no handle yet.** The model checker showed this is redundant once the CAS is versioned, and it makes `stop` less useful during slow boots.

## Consequences

- **Positive:** The lifecycle state machine is enforced on every lifecycle write, so the `legalTransitions` invariant holds by construction. Stale writers and reconciler passes can no longer undo newer work. Together with ADR 0014, TLC exhaustively verifies the six lifecycle invariants at the model's scope.
- **Negative / Trade-offs:**
  - A schema migration (v5).
  - A new store method that both `InMemorySandboxStore` and `SqliteSandboxStore` must implement.
  - A new `CoreError::ConcurrentModification` variant: callers that lose a race now see it where they used to see a silent overwrite.
  - The model checker verifies only the design. Conformance of the implementation is checked by replaying traces generated from the spec against `FleetEngine` with the mock driver.
