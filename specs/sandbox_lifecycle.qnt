// Sandbox lifecycle, concurrent engine operations, and the reconciler.
//
// Models `fleet-engine` (crates/fleet-engine/src/engine.rs) as it persists the
// `SandboxState` machine from `fleet-core` (crates/fleet-core/src/state.rs) in the
// metadata store (ADR 0005, ADR 0010). Every engine operation is split at its
// `.await` points into separate steps so that concurrent requests (several CLI
// processes or server handlers sharing one SQLite file), the reconciler, VM crashes
// and killed engine processes can interleave between them.
//
// The `FIX_*` constants switch between the behaviour of the code today (all false)
// and proposed fixes; see `sandbox_lifecycle_current.qnt` and
// `sandbox_lifecycle_fixed.qnt` for the two instances.
module sandboxLifecycle {
  // ---------------------------------------------------------------------------
  // Parameters
  // ---------------------------------------------------------------------------

  // Every engine write that finishes a multi-step operation is a compare-and-swap
  // on the row's version (`gen`), not an unconditional `update` or a state-only
  // `transition_if_state` / `update_if_state`.
  const FIX_VERSIONED_CAS: bool
  // The shim registers itself (pid + control socket, under an exclusive lock, so a
  // second shim for the same directory refuses to boot) in its sandbox's directory
  // as it spawns, before the VM boots, so the VMs of a sandbox can be found even
  // when no row or request records them. Every path that deletes the directory
  // (destroy, a failed create) first stops every VM registered in it, and the
  // reconciler stops them when it fails a stale row (after its compare-and-swap
  // won, never on a stale read).
  const FIX_SHIM_REGISTERS_IN_SANDBOX_DIR: bool
  // An engine process (CLI invocation, server) may die between any two steps.
  // Shims run in their own process group, so their VMs survive it.
  const ENGINE_CAN_CRASH: bool
  // Sandbox ids and concurrent request slots (small-scope hypothesis).
  const SIDS: Set[str]
  const TASKS: Set[int]
  // VMs that can ever be booted.
  const MAX_VMS: int

  // ---------------------------------------------------------------------------
  // Types and small finite domains
  // ---------------------------------------------------------------------------

  type State =
    | Creating
    | Starting
    | Running
    | Snapshotting
    | Stopping
    | Stopped
    | Failed
    | Destroyed

  type Kind = Idle | Create | Start | Stop | Snap | Destroy | Reconcile

  // One persisted sandbox row. `present = false` means no row (never created or
  // removed by destroy). `vm = 0` means no VM handle. `gen` is a version that every
  // write increments; it survives removal so a reused id never repeats a version.
  type Row = { present: bool, state: State, vm: int, gen: int, secrets: bool }

  // One in-flight engine request. `pc` is the step it will run next. `vm` is the
  // VM it owns (create/start: the VM it booted; stop/destroy: the VM it will stop;
  // reconcile/snapshot: the handle it read). `gen` is the row version it last wrote
  // or read. `seen` is the state the reconciler read.
  type Task = { kind: Kind, sid: str, pc: int, vm: int, gen: int, seen: State, secrets: bool }

  pure val VMS: Set[int] = 1.to(MAX_VMS)
  pure val NO_VM: int = 0
  // Bound on writes per sandbox id: a new request may start only while the row's
  // version is below it. Like `--max-steps`, it bounds exploration so that TLC's
  // state space is finite; it is not a property of the system.
  pure val MAX_GEN: int = 12

  pure val IDLE: Task = { kind: Idle, sid: "s1", pc: 0, vm: NO_VM, gen: 0, seen: Creating, secrets: false }

  pure val TRANSITIONAL: Set[State] = Set(Creating, Starting, Stopping, Snapshotting)
  pure val VM_STATES: Set[State] = Set(Starting, Running, Snapshotting)

  // Mirrors `SandboxState::can_transition_to`.
  pure def canTransition(a: State, b: State): bool = or {
    a == Creating and Set(Starting, Failed, Destroyed).contains(b),
    a == Starting and Set(Running, Failed, Stopping).contains(b),
    a == Running and Set(Snapshotting, Stopping, Failed).contains(b),
    a == Snapshotting and Set(Running, Failed).contains(b),
    a == Stopping and Set(Stopped, Failed).contains(b),
    a == Stopped and Set(Starting, Destroyed).contains(b),
    a == Failed and Set(Destroyed).contains(b),
  }

  // ---------------------------------------------------------------------------
  // State
  // ---------------------------------------------------------------------------

  var rows: str -> Row
  var disk: str -> bool        // the sandbox's rootfs/workspace exists on the host
  var alive: Set[int]          // VMs whose shim process is running
  var vmSid: int -> str        // which sandbox a VM was booted for
  var nextVm: int              // last VM id handed out
  var tasks: int -> Task
  // Ghost state for invariants.
  var everStopped: str -> bool // this incarnation of the sandbox reached `Stopped`
  var illegal: Set[(str, State, State)] // persisted state changes outside the machine

  // ---------------------------------------------------------------------------
  // Store primitives (fleet-engine/src/store.rs)
  // ---------------------------------------------------------------------------

  // `transition_if_state(id, expected, next, clear_runtime)`: writes only if the row
  // exists, is still in `expected`, and the transition is legal (otherwise it
  // returns an error and writes nothing). With FIX_VERSIONED_CAS the caller also
  // passes the version it read.
  pure def casOk(r: Row, expected: State, target: State, gen: int, versioned: bool): bool = and {
    r.present,
    r.state == expected,
    canTransition(expected, target),
    not(versioned) or r.gen == gen,
  }

  pure def withState(r: Row, target: State, clear: bool): Row =
    r.with("state", target).with("vm", if (clear) NO_VM else r.vm).with("gen", r.gen + 1)

  // `update(entry)` (unconditional overwrite of an existing row) or, with
  // FIX_VERSIONED_CAS, a write guarded by the version the task last wrote.
  pure def engineWriteOk(r: Row, gen: int, versioned: bool): bool =
    r.present and (not(versioned) or r.gen == gen)

  pure def violations(old: str -> Row, new: str -> Row): Set[(str, State, State)] =
    SIDS.filter(s => {
      val o = old.get(s)
      val n = new.get(s)
      or {
        o.present and n.present and o.state != n.state and not(canTransition(o.state, n.state)),
        not(o.present) and n.present and n.state != Creating,
        o.present and not(n.present) and o.state != Destroyed,
      }
    }).map(s => (s, old.get(s).state, if (new.get(s).present) new.get(s).state else Destroyed))

  // Every action ends here so all variables are assigned exactly once and the
  // ghost variables are maintained uniformly.
  action commit(
    r2: str -> Row,
    d2: str -> bool,
    a2: Set[int],
    vs2: int -> str,
    nv2: int,
    t2: int -> Task,
  ): bool = all {
    rows' = r2,
    disk' = d2,
    alive' = a2,
    vmSid' = vs2,
    nextVm' = nv2,
    tasks' = t2,
    illegal' = illegal.union(violations(rows, r2)),
    everStopped' = SIDS.mapBy(s =>
      if (not(rows.get(s).present) and r2.get(s).present) r2.get(s).state == Stopped
      else everStopped.get(s) or (r2.get(s).present and r2.get(s).state == Stopped)
    ),
  }

  pure def owns(k: Task): bool = Set(Create, Start, Stop, Destroy).contains(k.kind) and k.vm != NO_VM

  // VMs a sweep of sandbox `s`'s directory finds (only with FIX_SHIM_REGISTERS_IN_SANDBOX_DIR).
  def registered(s: str): Set[int] =
    if (FIX_SHIM_REGISTERS_IN_SANDBOX_DIR and disk.get(s)) alive.filter(v => vmSid.get(v) == s) else Set()

  // With the fix, a shim cannot boot while another VM holds its sandbox directory's lock.
  def dirUnlocked(s: str): bool = registered(s) == Set()

  // Whoever deletes a sandbox's directory first stops every VM registered in it
  // (a no-op without FIX_SHIM_REGISTERS_IN_SANDBOX_DIR).
  def aliveAfterDelete(s: str, deleting: bool): Set[int] =
    if (deleting) alive.exclude(registered(s)) else alive

  // ---------------------------------------------------------------------------
  // Init
  // ---------------------------------------------------------------------------

  action init = all {
    rows' = SIDS.mapBy(s => { present: false, state: Destroyed, vm: NO_VM, gen: 0, secrets: false }),
    disk' = SIDS.mapBy(s => false),
    alive' = Set(),
    vmSid' = Map(),
    nextVm' = 0,
    tasks' = TASKS.mapBy(t => IDLE),
    everStopped' = SIDS.mapBy(s => false),
    illegal' = Set(),
  }

  // ---------------------------------------------------------------------------
  // create (FleetEngine::create_internal)
  // ---------------------------------------------------------------------------

  // `store.insert` of a `Creating` row; fails if the id exists.
  action createBegin(t: int, s: str, secrets: bool): bool = {
    val r = rows.get(s)
    all {
      tasks.get(t).kind == Idle,
      r.gen < MAX_GEN,
      not(r.present),
      commit(
        rows.set(s, { present: true, state: Creating, vm: NO_VM, gen: r.gen + 1, secrets: secrets }),
        disk, alive, vmSid, nextVm,
        tasks.set(t, { kind: Create, sid: s, pc: 1, vm: NO_VM, gen: r.gen + 1, seen: Creating, secrets: secrets }),
      )
    }
  }

  // `mark_create_failed`: cleans up storage, then writes `Failed` with the runtime
  // cleared via `update`. With FIX_VERSIONED_CAS it writes first, guarded by the
  // version, and cleans up only if that write won.
  action markCreateFailed(t: int, from: State): bool = {
    val k = tasks.get(t)
    val r = rows.get(k.sid)
    val wins = engineWriteOk(r, k.gen, FIX_VERSIONED_CAS)
    val failedRow = { present: true, state: Failed, vm: NO_VM, gen: r.gen + 1, secrets: k.secrets }
    commit(
      if (wins) rows.set(k.sid, failedRow) else rows,
      if (FIX_VERSIONED_CAS and not(wins)) disk else disk.set(k.sid, false),
      aliveAfterDelete(k.sid, not(FIX_VERSIONED_CAS and not(wins))),
      vmSid, nextVm,
      tasks.set(t, IDLE),
    )
  }

  // Storage preparation (rootfs + workspace fork), then `Creating -> Starting`.
  action createPrepare(t: int, ok: bool): bool = {
    val k = tasks.get(t)
    val r = rows.get(k.sid)
    all {
      k.kind == Create,
      k.pc == 1,
      if (not(ok)) markCreateFailed(t, Creating)
      else if (engineWriteOk(r, k.gen, FIX_VERSIONED_CAS))
        commit(
          rows.set(k.sid, { present: true, state: Starting, vm: NO_VM, gen: r.gen + 1, secrets: k.secrets }),
          disk.set(k.sid, true), alive, vmSid, nextVm,
          tasks.set(t, k.with("pc", 2).with("gen", r.gen + 1)),
        )
      else
        // The write failed: detach networking and clean up storage. With the fix a
        // row that still exists belongs to whoever changed it, so its disk is kept.
        commit(
          rows,
          if (FIX_VERSIONED_CAS and r.present) disk.set(k.sid, true) else disk.set(k.sid, false),
          aliveAfterDelete(k.sid, not(FIX_VERSIONED_CAS and r.present)),
          vmSid, nextVm,
          tasks.set(t, IDLE),
        ),
    }
  }

  // `driver.start`: boots a VM from the sandbox's disk (fails without one).
  action createBoot(t: int, ok: bool): bool = {
    val k = tasks.get(t)
    val v = nextVm + 1
    all {
      k.kind == Create,
      k.pc == 2,
      if (ok and disk.get(k.sid) and v <= MAX_VMS and dirUnlocked(k.sid))
        commit(
          rows, disk, alive.union(Set(v)), vmSid.put(v, k.sid), v,
          tasks.set(t, k.with("pc", 3).with("vm", v)),
        )
      else markCreateFailed(t, Starting),
    }
  }

  // `Starting -> Running` with the VM handle via `update`; if the row is gone the
  // VM is stopped and storage cleaned up.
  action createCommit(t: int): bool = {
    val k = tasks.get(t)
    val r = rows.get(k.sid)
    all {
      k.kind == Create,
      k.pc == 3,
      if (engineWriteOk(r, k.gen, FIX_VERSIONED_CAS))
        commit(
          rows.set(k.sid, { present: true, state: Running, vm: k.vm, gen: r.gen + 1, secrets: k.secrets }),
          disk, alive, vmSid, nextVm,
          tasks.set(t, IDLE),
        )
      else
        commit(
          rows,
          if (FIX_VERSIONED_CAS and r.present) disk else disk.set(k.sid, false),
          aliveAfterDelete(k.sid, not(FIX_VERSIONED_CAS and r.present)).exclude(Set(k.vm)),
          vmSid, nextVm,
          tasks.set(t, IDLE),
        ),
    }
  }

  // ---------------------------------------------------------------------------
  // start (FleetEngine::start): Stopped -> Starting -> Running
  // ---------------------------------------------------------------------------

  action startBegin(t: int, s: str): bool = {
    val r = rows.get(s)
    all {
      tasks.get(t).kind == Idle,
      r.gen < MAX_GEN,
      r.present,
      r.state == Stopped,
      not(r.secrets), // ADR 0010: sandboxes that had secrets cannot be restarted
      commit(
        rows.set(s, withState(r, Starting, false)),
        disk, alive, vmSid, nextVm,
        tasks.set(t, { kind: Start, sid: s, pc: 1, vm: NO_VM, gen: r.gen + 1, seen: Starting, secrets: false }),
      )
    }
  }

  action startBoot(t: int, ok: bool): bool = {
    val k = tasks.get(t)
    val r = rows.get(k.sid)
    val v = nextVm + 1
    all {
      k.kind == Start,
      k.pc == 1,
      if (ok and disk.get(k.sid) and v <= MAX_VMS and dirUnlocked(k.sid))
        commit(
          rows, disk, alive.union(Set(v)), vmSid.put(v, k.sid), v,
          tasks.set(t, k.with("pc", 2).with("vm", v)),
        )
      else
        // `fail_start`: `Starting -> Failed`, keeping the disk.
        commit(
          if (casOk(r, Starting, Failed, k.gen, FIX_VERSIONED_CAS)) rows.set(k.sid, withState(r, Failed, true)) else rows,
          disk, alive, vmSid, nextVm,
          tasks.set(t, IDLE),
        ),
    }
  }

  // `update_if_state(entry, Starting)`; if something else moved the row, the VM
  // that was just booted is stopped again.
  action startCommit(t: int): bool = {
    val k = tasks.get(t)
    val r = rows.get(k.sid)
    all {
      k.kind == Start,
      k.pc == 2,
      if (casOk(r, Starting, Running, k.gen, FIX_VERSIONED_CAS))
        commit(
          rows.set(k.sid, withState(r, Running, false).with("vm", k.vm)),
          disk, alive, vmSid, nextVm,
          tasks.set(t, IDLE),
        )
      else
        commit(rows, disk, alive.exclude(Set(k.vm)), vmSid, nextVm, tasks.set(t, IDLE)),
    }
  }

  // ---------------------------------------------------------------------------
  // stop (FleetEngine::stop_inner); the reaper also stops expired sandboxes this way
  // ---------------------------------------------------------------------------

  // `transition_if_state(current -> Stopping)`; legal only from Starting/Running.
  action stopBegin(t: int, s: str): bool = {
    val r = rows.get(s)
    all {
      tasks.get(t).kind == Idle,
      r.gen < MAX_GEN,
      casOk(r, r.state, Stopping, r.gen, false),
      commit(
        rows.set(s, withState(r, Stopping, false)),
        disk, alive, vmSid, nextVm,
        tasks.set(t, { kind: Stop, sid: s, pc: 1, vm: r.vm, gen: r.gen + 1, seen: Stopping, secrets: false }),
      )
    }
  }

  // `driver.stop(handle)` if the row had a handle. On failure the VM may or may not
  // still be running, and the row goes `Stopping -> Failed`.
  action stopDriver(t: int, ok: bool, vmSurvives: bool): bool = {
    val k = tasks.get(t)
    val r = rows.get(k.sid)
    all {
      k.kind == Stop,
      k.pc == 1,
      if (k.vm == NO_VM or ok)
        commit(rows, disk, alive.exclude(Set(k.vm)), vmSid, nextVm, tasks.set(t, k.with("pc", 2)))
      else
        commit(
          if (casOk(r, Stopping, Failed, k.gen, FIX_VERSIONED_CAS))
            rows.set(k.sid, withState(r, Failed, true))
          else rows,
          disk,
          if (vmSurvives) alive else alive.exclude(Set(k.vm)),
          vmSid, nextVm,
          tasks.set(t, IDLE),
        ),
    }
  }

  action stopCommit(t: int): bool = {
    val k = tasks.get(t)
    val r = rows.get(k.sid)
    all {
      k.kind == Stop,
      k.pc == 2,
      commit(
        if (casOk(r, Stopping, Stopped, k.gen, FIX_VERSIONED_CAS)) rows.set(k.sid, withState(r, Stopped, true)) else rows,
        disk, alive, vmSid, nextVm,
        tasks.set(t, IDLE),
      ),
    }
  }

  // ---------------------------------------------------------------------------
  // snapshot of a running sandbox (FleetEngine::snapshot_with_options)
  // ---------------------------------------------------------------------------

  action snapBegin(t: int, s: str): bool = {
    val r = rows.get(s)
    all {
      tasks.get(t).kind == Idle,
      r.gen < MAX_GEN,
      casOk(r, Running, Snapshotting, r.gen, false),
      commit(
        rows.set(s, withState(r, Snapshotting, false)),
        disk, alive, vmSid, nextVm,
        tasks.set(t, { kind: Snap, sid: s, pc: 1, vm: r.vm, gen: r.gen + 1, seen: Snapshotting, secrets: false }),
      )
    }
  }

  // Whether the snapshot work succeeded or not, `Snapshotting -> Running`.
  action snapEnd(t: int): bool = {
    val k = tasks.get(t)
    val r = rows.get(k.sid)
    all {
      k.kind == Snap,
      k.pc == 1,
      commit(
        if (casOk(r, Snapshotting, Running, k.gen, FIX_VERSIONED_CAS)) rows.set(k.sid, withState(r, Running, false)) else rows,
        disk, alive, vmSid, nextVm,
        tasks.set(t, IDLE),
      ),
    }
  }

  // ---------------------------------------------------------------------------
  // destroy (FleetEngine::destroy); `force` is a stop followed by this
  // ---------------------------------------------------------------------------

  action destroyBegin(t: int, s: str): bool = {
    val r = rows.get(s)
    all {
      tasks.get(t).kind == Idle,
      r.gen < MAX_GEN,
      r.present,
      Set(Stopped, Failed).contains(r.state),
      commit(
        rows.set(s, withState(r, Destroyed, true)),
        disk, alive, vmSid, nextVm,
        tasks.set(t, {
          kind: Destroy, sid: s, pc: 1,
          vm: NO_VM,
          gen: r.gen + 1, seen: Destroyed, secrets: false,
        }),
      )
    }
  }

  // Detach, `storage.cleanup_sandbox`, then `store.remove` (unconditional).
  action destroyEnd(t: int): bool = {
    val k = tasks.get(t)
    val r = rows.get(k.sid)
    all {
      k.kind == Destroy,
      k.pc == 1,
      commit(
        rows.set(k.sid, { present: false, state: Destroyed, vm: NO_VM, gen: r.gen + 1, secrets: false }),
        disk.set(k.sid, false),
        aliveAfterDelete(k.sid, true).exclude(Set(k.vm)),
        vmSid, nextVm,
        tasks.set(t, IDLE),
      ),
    }
  }

  // ---------------------------------------------------------------------------
  // reconcile (FleetEngine::reconcile), one listed entry at a time
  // ---------------------------------------------------------------------------

  // `store.list`: the reconciler acts later on what it read here.
  action reconcileRead(t: int, s: str): bool = {
    val r = rows.get(s)
    all {
      tasks.get(t).kind == Idle,
      r.gen < MAX_GEN,
      r.present,
      commit(
        rows, disk, alive, vmSid, nextVm,
        tasks.set(t, { kind: Reconcile, sid: s, pc: 1, vm: r.vm, gen: r.gen, seen: r.state, secrets: false }),
      )
    }
  }

  // Running: `is_alive(handle)`, and if dead `Running -> Failed`. Transitional:
  // if stale (abstracted as a nondeterministic choice: an operation can take longer
  // than STALE_TRANSITION_MS) or a dead snapshotting VM, `driver.stop(handle)` and
  // `seen -> Failed`. TTL/idle reaping is a `stop` and is modelled by stop tasks.
  action reconcileAct(t: int, stale: bool): bool = {
    val k = tasks.get(t)
    val r = rows.get(k.sid)
    val deadSnap = k.seen == Snapshotting and not(alive.contains(k.vm))
    all {
      k.kind == Reconcile,
      k.pc == 1,
      if (k.seen == Running)
        commit(
          if (not(alive.contains(k.vm)) and casOk(r, Running, Failed, k.gen, FIX_VERSIONED_CAS))
            rows.set(k.sid, withState(r, Failed, true))
          else rows,
          disk, alive, vmSid, nextVm,
          tasks.set(t, IDLE),
        )
      else if (TRANSITIONAL.contains(k.seen) and (stale or deadSnap)) {
        val wins = casOk(r, k.seen, Failed, k.gen, FIX_VERSIONED_CAS)
        commit(
          if (wins) rows.set(k.sid, withState(r, Failed, true)) else rows,
          disk,
          // Today `driver.stop(handle)` runs on the handle it read, before the CAS.
          if (not(FIX_SHIM_REGISTERS_IN_SANDBOX_DIR)) alive.exclude(Set(k.vm))
          else if (wins) alive.exclude(Set(k.vm)).exclude(registered(k.sid))
          else alive,
          vmSid, nextVm,
          tasks.set(t, IDLE),
        )
      }
      else
        commit(rows, disk, alive, vmSid, nextVm, tasks.set(t, IDLE)),
    }
  }

  // ---------------------------------------------------------------------------
  // Hostile environment
  // ---------------------------------------------------------------------------

  // A guest or shim dies on its own.
  action vmCrash(v: int): bool = all {
    alive.contains(v),
    commit(rows, disk, alive.exclude(Set(v)), vmSid, nextVm, tasks),
  }

  // The engine process running a request dies (Ctrl-C on the CLI, OOM, host
  // restart of the server); its in-flight work is lost, VMs keep running.
  action engineCrash(t: int): bool = all {
    ENGINE_CAN_CRASH,
    tasks.get(t).kind != Idle,
    commit(rows, disk, alive, vmSid, nextVm, tasks.set(t, IDLE)),
  }

  action step = {
    nondet t = TASKS.oneOf()
    nondet s = SIDS.oneOf()
    nondet v = VMS.oneOf()
    // A roll of 0 is the rare outcome (failure, secret bindings, stale deadline).
    // Every outcome stays reachable; this only biases `quint run` towards longer
    // successful lifecycles so restarts and races after them are sampled too.
    nondet roll = 0.to(3).oneOf()
    nondet b2 = Set(true, false).oneOf()
    val rare = roll == 0
    any {
      createBegin(t, s, rare),
      createPrepare(t, not(rare)),
      createBoot(t, not(rare)),
      createCommit(t),
      startBegin(t, s),
      startBoot(t, not(rare)),
      startCommit(t),
      stopBegin(t, s),
      stopDriver(t, not(rare), b2),
      stopCommit(t),
      snapBegin(t, s),
      snapEnd(t),
      destroyBegin(t, s),
      destroyEnd(t),
      reconcileRead(t, s),
      reconcileAct(t, rare),
      vmCrash(v),
      engineCrash(t),
    }
  }

  // ---------------------------------------------------------------------------
  // Safety invariants
  // ---------------------------------------------------------------------------

  // 1. Every persisted state change follows `SandboxState::can_transition_to`; rows
  //    appear only as `Creating` and disappear only from `Destroyed`.
  val legalTransitions: bool = illegal == Set()

  // 2. Every running VM is accounted for: recorded on its sandbox's row, owned by an
  //    in-flight request that will record or stop it, or registered in the directory
  //    of a sandbox that still has a row (so reconcile/destroy will sweep it).
  //    Otherwise nothing will ever stop it.
  val noUntrackedVm: bool = alive.forall(v =>
    SIDS.exists(s => rows.get(s).present and (rows.get(s).vm == v or registered(s).contains(v)))
      or TASKS.exists(t => owns(tasks.get(t)) and tasks.get(t).vm == v)
  )

  // 3. No VM runs on a deleted disk.
  val noVmWithoutDisk: bool = alive.forall(v => disk.get(vmSid.get(v)))

  // 4. At most one VM runs per sandbox: two VMs on one rootfs/workspace would
  //    corrupt it.
  val oneVmPerSandbox: bool = SIDS.forall(s => alive.filter(v => vmSid.get(v) == s).size() <= 1)

  // 5. ADR 0010: a sandbox that had secret bindings never runs again after it stopped
  //    (its secrets and proxy attachment were dropped on stop).
  val noSecretRestart: bool = SIDS.forall(s => {
    val r = rows.get(s)
    (r.present and r.secrets and everStopped.get(s)) implies not(VM_STATES.exclude(Set(Starting)).contains(r.state))
  })

  // 6. A Running or Snapshotting row always carries a VM handle.
  val liveStateHasHandle: bool = SIDS.forall(s => {
    val r = rows.get(s)
    (r.present and Set(Running, Snapshotting).contains(r.state)) implies r.vm != NO_VM
  })

  val allInvariants: bool = and {
    legalTransitions,
    noUntrackedVm,
    noVmWithoutDisk,
    oneVmPerSandbox,
    noSecretRestart,
    liveStateHasHandle,
  }

  // ---------------------------------------------------------------------------
  // Reachability witnesses (anti-vacuity)
  // ---------------------------------------------------------------------------

  pure def inState(rs: str -> Row, st: State): bool = SIDS.exists(s => rs.get(s).present and rs.get(s).state == st)

  val reachedRunning: bool = inState(rows, Running)
  val reachedSnapshotting: bool = inState(rows, Snapshotting)
  val reachedStopped: bool = inState(rows, Stopped)
  val reachedFailed: bool = inState(rows, Failed)
  val reachedDestroyedRemoved: bool = SIDS.exists(s => not(rows.get(s).present) and rows.get(s).gen > 0)
  val reachedRestart: bool = SIDS.exists(s => rows.get(s).present and rows.get(s).state == Running and everStopped.get(s))
  val reachedTwoRunning: bool = SIDS.forall(s => rows.get(s).present and rows.get(s).state == Running)
}
