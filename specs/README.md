# Formal specs (Quint)

Model-checked specifications of fleet's stateful, concurrent core. Each spec models
one part of the engine at the level of its `.await` points and checks safety
invariants over every interleaving of concurrent requests, the reconciler, VM
crashes and killed engine processes.

| Spec | Models | Status |
|---|---|---|
| [`sandbox_lifecycle.qnt`](./sandbox_lifecycle.qnt) | `FleetEngine` create / start / stop / snapshot / destroy / reconcile over the persisted `SandboxState` machine (ADR 0005, ADR 0010) | Invariants approved 2026-12-03. Current code: 5/6 invariants violated. Fixed model: exhaustively verified (TLC). Engine conforms on replayed traces |

`sandbox_lifecycle.qnt` is parameterised by `FIX_*` flags and the scope (`SIDS`, `TASKS`, `MAX_VMS`), and has three instances:

- [`sandbox_lifecycle_current.qnt`](./sandbox_lifecycle_current.qnt): the code as it is today (2 sandboxes, 3 concurrent requests). **Expected to fail**: its counterexamples are the findings below.
- [`sandbox_lifecycle_fixed.qnt`](./sandbox_lifecycle_fixed.qnt): with the proposed fixes, same scope, for tests and simulation.
- [`sandbox_lifecycle_fixed_exhaustive.qnt`](./sandbox_lifecycle_fixed_exhaustive.qnt): with the proposed fixes at a scope TLC explores completely (1 sandbox, 3 concurrent requests, 3 VMs, `MAX_GEN` writes per id). The invariants are per sandbox and sandboxes interact only through VM ids.

## Running

Requires `quint` (0.34+) and, for `quint verify`, a Java runtime (Apalache/TLC are downloaded on first use).

```sh
# Witness scenarios
quint test specs/sandbox_lifecycle_fixed.qnt --main=sandboxLifecycleFixed

# Randomized simulation: all invariants, all observations must be hit
quint run specs/sandbox_lifecycle_fixed.qnt --main=sandboxLifecycleFixed \
  --max-samples=20000 --max-steps=20

# Exhaustive model checking (TLC, ~10 min on 8 cores, ~3.2M distinct states)
quint verify specs/sandbox_lifecycle_fixed_exhaustive.qnt \
  --main=sandboxLifecycleFixedExhaustive --backend=tlc

# Reproduce a finding against today's code (expect a violation + trace)
quint run specs/sandbox_lifecycle_current.qnt --main=sandboxLifecycleCurrent \
  --invariant=inv_legalTransitions --max-samples=200000 --max-steps=8 --mbt
```

## Invariants (`sandbox_lifecycle`)

1. **`legalTransitions`**: every persisted state change follows `SandboxState::can_transition_to`; rows appear only as `Creating` and are removed only from `Destroyed`.
2. **`noUntrackedVm`**: every running VM is recorded on its sandbox's row, owned by an in-flight request that will record or stop it, or (with the shim-registration fix) registered in the directory of a sandbox whose row still exists.
3. **`noVmWithoutDisk`**: no VM runs after its sandbox's disk was deleted.
4. **`oneVmPerSandbox`**: at most one VM runs per sandbox (two VMs on one rootfs/workspace corrupt it).
5. **`noSecretRestart`**: a sandbox with secret bindings never runs again after it stopped (ADR 0010).
6. **`liveStateHasHandle`**: a `Running` or `Snapshotting` row always has a VM handle.

## Findings against the current code

Each was found by `quint run` on `sandbox_lifecycle_current.qnt`. Traces are minimal or close to it.

### F1: `create` resurrects a failed or destroyed sandbox (`legalTransitions`)

`create_internal` writes `Creating -> Starting` and `Starting -> Running` with the unconditional `store.update`, not a compare-and-swap.

1. `fleet create s1` inserts `Creating` and starts preparing storage (slow image pull/fork).
2. The reconciler sees `Creating` older than `STALE_TRANSITION_MS` and marks it `Failed`.
3. `fleet destroy s1` claims `Failed -> Destroyed`.
4. `create` finishes preparing and writes `Starting` over `Destroyed`, then later `Running`; `destroy` then removes the row of a running sandbox and deletes its disk.

`mark_create_failed` has the same flaw (it can write `Stopped -> Failed`).

### F2: a stop during boot is silently undone; secret sandboxes run again (`noSecretRestart`)

1. `create` (with secrets) has booted the VM but not yet written `Running`.
2. `fleet stop` moves `Starting -> Stopping -> Stopped`. The row has no handle yet, so nothing is stopped, and the network attachment carrying the secrets is detached.
3. `create` overwrites `Stopped` with `Running`. The user saw "stopped", the VM keeps running, and a secret-bound sandbox is running again after a stop.

### F3: two VMs boot on one sandbox's disk (`oneVmPerSandbox`)

Continuing F2: after the stop, `fleet start` moves `Stopped -> Starting` and boots a second VM while `create`'s VM is still booting. Both run on the same rootfs until one request loses. `start`'s state-only `update_if_state(Starting)` has the same ABA hole: a second `start` after a stop puts the row back in `Starting`.

### F4: reconciler fails a sandbox on a stale read (ABA)

`reconcile` checks `is_alive` on the handle it listed and then CASes on state alone. If the sandbox was stopped and restarted in between (new VM, `Running` again), the old handle is dead, the CAS still matches `Running`, and the healthy sandbox is marked `Failed` with its new VM's handle cleared. For stale transitional rows it also calls `driver.stop` on the handle it read **before** the CAS, so it can kill a VM the row no longer refers to.

### F5: a failed `driver.stop` orphans the VM and `destroy` deletes its disk (`noUntrackedVm`, `noVmWithoutDisk`)

`stop_inner` marks the row `Failed` with `clear_runtime = true` when `driver.stop` errors, so the VM (which may still be running) is forgotten. `destroy` of the `Failed` row then deletes its disk under it.

### F6: a killed engine process leaks its VM (`noUntrackedVm`, `noVmWithoutDisk`)

The VM handle is persisted only after `driver.start` returns. The shim runs in its own process group (`shim_client.rs`, `process_group(0)`), so if the engine process dies in that window (Ctrl-C on `fleet create`, OOM, crash), the VM keeps running with no row or request recording it. The reconciler later fails the stale `Starting` row and `destroy` deletes the disk under the still-running VM.

Also reachable without a crash: the reconciler fails a `Starting` row whose boot is slow, `destroy` deletes the disk, and only afterwards does `create` notice and stop its VM.

### F7: a stale `create` boots on a reused id's new disk (`noVmWithoutDisk`)

Found by TLC on an early version of the fixed model, after simulation passed. It shows why the cleanup rule has to cover every deletion path, not only `destroy`:

1. Create #1 for `s1` is stuck in `driver.start`. The reconciler fails the stale `Starting` row and `destroy` removes it.
2. Create #2 reuses id `s1` and prepares a fresh disk at the same path.
3. Create #1's VM comes up on create #2's disk.
4. Create #2's boot fails and `mark_create_failed` deletes the disk under create #1's VM.

The current code has the same window. Per-incarnation storage directories (id + creation nonce) would remove it entirely and are worth considering in the ADR.

## Proposed fixes (modelled by `sandbox_lifecycle_fixed.qnt`)

| Flag | Change | Fixes |
|---|---|---|
| `FIX_VERSIONED_CAS` | Add a row version (or reuse `state_updated_at_ms`) and make every write that completes a multi-step operation (`create`'s writes, `mark_create_failed`, `fail_start`, `start`'s `update_if_state`, snapshot completion, stop completion, reconciler) a compare-and-swap on the version it last wrote or read. A losing writer stops the VM it booted and cleans up storage only if the row is gone. | F1, F2, F4 |
| `FIX_SHIM_REGISTERS_IN_SANDBOX_DIR` | The shim records its pid/socket in the sandbox directory as it spawns, before booting, **under an exclusive lock** (a second shim for the same directory refuses to boot). **Whoever deletes a sandbox directory first stops every VM registered in it** (`destroy`, a failed create's cleanup); the reconciler stops them after its CAS to `Failed` wins (never on a stale read). | F3, F5, F6, F7 |

Each fix is necessary: with either one off, TLC finds a violation at the exhaustive scope (F1 without the CAS; F6 without registration). Two other candidates were checked and dropped because these two already cover them (TLC finds no violation without them): making `stop` refuse a `Starting` sandbox with no recorded handle, and keeping the handle on a `Failed` row after a failed `driver.stop`.

**Implementation status:** both fixes are implemented.

- **`FIX_VERSIONED_CAS`:** `SandboxStore::transition_if_version`, SQLite schema v5. Engine tests in `crates/fleet-engine/src/engine.rs` (`lifecycle_races`) reproduce F1-F4.
- **`FIX_SHIM_REGISTERS_IN_SANDBOX_DIR`:**
  - Code: `fleet_vmm::registration`, `fleet-shim --sandbox-dir`, `fleet_storage::dir_lock`, `VmDriver::stop_registered`, `FleetEngine::release_storage`.
  - Tests: `vm_registration` in `engine.rs` covers F3, F5 and F6. `bins/fleet-shim/tests/shim_e2e.rs` checks the lock against the real shim binary.

The fixes are specified in [ADR 0013](../docs/decision/0013-versioned-compare-and-swap-for-sandbox-rows.md) (`FIX_VERSIONED_CAS`, store schema) and [ADR 0014](../docs/decision/0014-shim-self-registration-and-sandbox-directory-lock.md) (`FIX_SHIM_REGISTERS_IN_SANDBOX_DIR`, shim on-disk contract and reconciler recovery).

## Conformance: replaying spec traces against the engine

TLC checks the design. `crates/fleet-engine/tests/spec_trace_replay.rs` checks that the engine implements it: it replays traces of `sandbox_lifecycle_fixed.qnt` against the real `FleetEngine` and fails at the first step where the engine's state differs from the spec's.

- **How a trace is driven:** each in-flight spec request is a real engine call (`create`, `start`, `stop`, `snapshot`, `destroy`, `reconcile`) in its own tokio task. The drivers it calls pause it where the spec splits that operation into steps (storage preparation, before and after the VM boots, `driver.stop`, networking detach, after the reconciler's read, `sync_fs`). The harness then releases requests, crashes VMs (`vmCrash`) and drops requests (`engineCrash`) in trace order, with the outcome (success or failure) that the trace picked.
- **What runs for real:** the engine, both stores (in-memory and SQLite, one test each), local storage with its directory lock, and the shim registration lock (`fleet_vmm::registration`). The test doubles are the VMs (a pid table whose entries hold a real registration lock) and a network driver that attaches nothing.
- **What is compared after every step:**
  - per sandbox, whether the row exists, and its state, VM handle and secret flag;
  - per sandbox, whether its version changed (the values differ because the engine's counter is shared by all rows, so only the fact of a change is compared);
  - per sandbox, whether its directory exists;
  - which VMs are running;
  - which requests are in flight, and where each is paused.

  The legal-transition, one-VM-per-sandbox, no-VM-without-disk and live-state-has-handle invariants are also checked on the engine's own state.
- **The corpus:** [`traces/`](./traces). Random runs rarely hit the races the fixes are for, so [`traces/generate.sh`](./traces/generate.sh) samples a large pool and keeps plain runs plus runs that contain one of three races, judged on the spec's own state:
  - `reconcile`: a stale reconcile loses its write while the listed VM still runs (F4);
  - `aba`: a versioned write loses although the row is back in the state the writer expects;
  - `sweep`: a VM that no row records and no request owns is stopped by a directory sweep.

**Mutation check.** With each fix undone in turn, the committed corpus finds the bug:

| Mutation | Traces that diverge (of 17) |
|---|---|
| Store ignores the version in `transition_if_version` | 5 |
| `stop_registered_vms` does nothing | 5 |
| Reconciler stops the listed VM before its write wins | 2 |
| An abandoned `create` deletes storage even when the row still exists | 5 |

```sh
# Replay the committed corpus (part of `cargo test`)
cargo test -p fleet-engine --test spec_trace_replay

# Regenerate the corpus (quint + jq; ~3 min)
specs/traces/generate.sh

# Replay a larger, throwaway corpus
specs/traces/generate.sh 3000 100 0x1234 /tmp/fleet-traces 50
FLEET_SPEC_TRACES=/tmp/fleet-traces cargo test -p fleet-engine --test spec_trace_replay
```

The spec changes first, the corpus is regenerated from it, and the replay must pass again.

## Not modelled yet

- TTL and idle deadlines and lease edits (reaping is modelled as an ordinary `stop`); planned as a separate lease spec.
- Memory-snapshot protection (`snapshot_in_use`), forks, the warm pool.
- Liveness ("every stale row is eventually failed", "every orphan is eventually stopped").
