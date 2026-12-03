// The code as it is today: every fix off.
module sandboxLifecycleCurrent {
  import sandboxLifecycle(
    FIX_VERSIONED_CAS = false,
    FIX_SHIM_REGISTERS_IN_SANDBOX_DIR = false,
    ENGINE_CAN_CRASH = true,
    SIDS = Set("s1", "s2"),
    TASKS = Set(1, 2, 3),
    MAX_VMS = 4,
  ).* from "./sandbox_lifecycle"

  invariant inv_legalTransitions = legalTransitions
  invariant inv_noUntrackedVm = noUntrackedVm
  invariant inv_noVmWithoutDisk = noVmWithoutDisk
  invariant inv_oneVmPerSandbox = oneVmPerSandbox
  invariant inv_noSecretRestart = noSecretRestart
  invariant inv_liveStateHasHandle = liveStateHasHandle

  observation obs_running = reachedRunning
  observation obs_snapshotting = reachedSnapshotting
  observation obs_stopped = reachedStopped
  observation obs_failed = reachedFailed
  observation obs_destroyed = reachedDestroyedRemoved
  observation obs_restart = reachedRestart
  observation obs_twoRunning = reachedTwoRunning

  // create -> running -> snapshot -> stop -> start -> force-destroy, one request at a time.
  run happyPathTest =
    init
      .then(createBegin(1, "s1", false))
      .then(createPrepare(1, true))
      .then(createBoot(1, true))
      .then(createCommit(1))
      .expect(rows.get("s1").state == Running and alive == Set(1))
      .then(snapBegin(1, "s1"))
      .then(snapEnd(1))
      .then(stopBegin(1, "s1"))
      .then(stopDriver(1, true, false))
      .then(stopCommit(1))
      .expect(rows.get("s1").state == Stopped and alive == Set())
      .then(startBegin(1, "s1"))
      .then(startBoot(1, true))
      .then(startCommit(1))
      .expect(rows.get("s1").state == Running and alive == Set(2))
      .then(stopBegin(1, "s1"))
      .then(stopDriver(1, true, false))
      .then(stopCommit(1))
      .then(destroyBegin(1, "s1"))
      .then(destroyEnd(1))
      .expect(not(rows.get("s1").present) and not(disk.get("s1")) and allInvariants)

  // The reconciler marks a sandbox whose VM died as Failed; destroy then cleans up.
  run reconcileDeadVmTest =
    init
      .then(createBegin(1, "s1", false))
      .then(createPrepare(1, true))
      .then(createBoot(1, true))
      .then(createCommit(1))
      .then(vmCrash(1))
      .then(reconcileRead(2, "s1"))
      .then(reconcileAct(2, false))
      .expect(rows.get("s1").state == Failed and rows.get("s1").vm == 0)
      .then(destroyBegin(1, "s1"))
      .then(destroyEnd(1))
      .expect(not(rows.get("s1").present) and allInvariants)

  // Secret-bound sandboxes refuse to restart.
  run secretsBlockRestartTest =
    init
      .then(createBegin(1, "s1", true))
      .then(createPrepare(1, true))
      .then(createBoot(1, true))
      .then(createCommit(1))
      .then(stopBegin(1, "s1"))
      .then(stopDriver(1, true, false))
      .then(stopCommit(1))
      .then(startBegin(1, "s1"))
      .fail()
}
