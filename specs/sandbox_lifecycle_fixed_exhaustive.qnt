// Proposed fixes on, at a scope small enough for TLC to explore every reachable
// state: one sandbox (the invariants are per sandbox; sandboxes interact only
// through VM ids), three concurrent requests, three VMs, MAX_GEN writes per id.
//
//   quint verify specs/sandbox_lifecycle_fixed_exhaustive.qnt \
//     --main=sandboxLifecycleFixedExhaustive --backend=tlc
module sandboxLifecycleFixedExhaustive {
  import sandboxLifecycle(
    FIX_VERSIONED_CAS = true,
    FIX_SHIM_REGISTERS_IN_SANDBOX_DIR = true,
    ENGINE_CAN_CRASH = true,
    SIDS = Set("s1"),
    TASKS = Set(1, 2, 3),
    MAX_VMS = 3,
  ).* from "./sandbox_lifecycle"

  invariant inv_legalTransitions = legalTransitions
  invariant inv_noUntrackedVm = noUntrackedVm
  invariant inv_noVmWithoutDisk = noVmWithoutDisk
  invariant inv_oneVmPerSandbox = oneVmPerSandbox
  invariant inv_noSecretRestart = noSecretRestart
  invariant inv_liveStateHasHandle = liveStateHasHandle
}
