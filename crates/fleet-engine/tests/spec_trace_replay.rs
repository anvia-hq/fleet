//! Model-based test: replays traces generated from the Quint model in
//! `specs/sandbox_lifecycle.qnt` (with both fixes on, `sandbox_lifecycle_fixed.qnt`) against the
//! real `FleetEngine`, and checks after every step that the engine's state equals the spec's.
//!
//! Each in-flight spec request (`tasks[t]`) is a real engine call (`create`, `start`, `stop`,
//! `snapshot`, `destroy`, `reconcile`) running in its own tokio task. The drivers it calls pause
//! it exactly where the spec splits that operation into steps (the `Point`s below), so the
//! harness can interleave requests, crash VMs and kill requests in the order the trace does.
//!
//! What runs for real: the engine, the store (in memory and SQLite), local storage with its
//! directory lock, and the shim registration protocol (`fleet_vmm::registration`). What is a test
//! double: the VMs themselves (a pid table whose entries hold a real registration lock) and the
//! network driver (it attaches nothing).
//!
//! After each step it compares, per sandbox: whether the row exists, its state, its VM handle,
//! whether it had secrets, and whether its version changed; whether its directory exists on
//! disk; which VMs are running; and which requests are in flight and where each one is paused.
//!
//! Traces live in `specs/traces/` (regenerate with `specs/traces/generate.sh`). Set
//! `FLEET_SPEC_TRACES` to a directory of other traces to replay those instead.

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use fleet_core::{
    Clock, CoreError, EgressPolicy, EventLog, ExecChunkSink, ExecOutcome, ImageSummary,
    MemoryRestoreSpec, MemorySnapshotRef, NetworkAttachment, NetworkDriver, NewEvent, PtySession,
    SandboxConfig, SandboxEvent, SandboxSource, SandboxState, SecretBinding, Snapshot,
    SnapshotDiskOutcome, SnapshotStore, StorageDriver, VmCapabilities, VmDriver, VmHandle,
    WorkspaceDiff,
};
use fleet_engine::store::RowPatch;
use fleet_engine::{
    FleetEngine, InMemorySandboxStore, LeaseChange, SandboxStore, SqliteSandboxStore, StoredSandbox,
};
use fleet_proto::{
    ExecRequest, ExecResult, FsEntry, OwnerId, PtyOpenRequest, SandboxId, SnapshotId, WorkspaceId,
};
use fleet_storage::LocalStorageDriver;
use fleet_vmm::registration::{LockState, RegisterError, ShimRegistration, probe, register};
use serde_json::Value;
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

const IMAGE: &str = "ghcr.io/fleet/trace:latest";
/// `MAX_VMS` of the `sandboxLifecycleFixed` instance the traces come from.
const MAX_VMS: i64 = 4;
/// How long a released request may run before it must pause or finish.
const STEP_TIMEOUT: Duration = Duration::from_secs(10);
const BASE_TIME_MS: u64 = 1_000_000;
/// Far past the engine's stale-transition deadline (60 s), but short of every TTL and idle
/// timeout, so a stale reconcile pass reaps nothing.
const STALE_TIME_MS: u64 = BASE_TIME_MS + 10 * 60_000;

fn fail(msg: impl Into<String>) -> Box<dyn std::error::Error + Send + Sync> {
    msg.into().into()
}

// -------------------------------------------------------------------------------------------
// Pause points
// -------------------------------------------------------------------------------------------

/// Where a request pauses so the harness can run the next spec step.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Point {
    /// `storage.prepare_rootfs` (create, before `createPrepare`).
    Prepare,
    /// `driver.start`, before the VM boots (`createBoot` / `startBoot`).
    Boot,
    /// `driver.start`, after the VM booted and before the engine records it (`*Commit`).
    Booted,
    /// `driver.stop` (`stopDriver`).
    DriverStop,
    /// `network.detach` (before `stopCommit` and `destroyEnd`).
    Detach,
    /// After `store.list` (the reconciler read its rows; before `reconcileAct`).
    Listed,
    /// `driver.sync_fs` (snapshot, before `snapEnd`).
    SyncFs,
}

/// What a paused call does when released.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Decision {
    Go,
    /// The call fails (for `driver.stop`: the VM exits but the stop reports an error).
    Fail,
    /// `driver.stop` fails and the VM keeps running.
    FailVmSurvives,
}

enum Event {
    Paused(Point, oneshot::Sender<Decision>),
    Finished,
}

#[derive(Clone)]
struct Request {
    task: i64,
    events: mpsc::UnboundedSender<(i64, Event)>,
}

tokio::task_local! {
    static REQUEST: Request;
}

/// Pauses the current request at `point` until the harness releases it. Calls made outside a
/// request (setup, inspection) pass straight through.
async fn pause(point: Point) -> Decision {
    let Ok(request) = REQUEST.try_with(Clone::clone) else {
        return Decision::Go;
    };
    let (tx, rx) = oneshot::channel();
    if request
        .events
        .send((request.task, Event::Paused(point, tx)))
        .is_err()
    {
        return Decision::Go;
    }
    rx.await.unwrap_or(Decision::Go)
}

// -------------------------------------------------------------------------------------------
// Test doubles and pausing wrappers
// -------------------------------------------------------------------------------------------

/// VMs as a pid table. Like a real shim, `start` registers in the sandbox directory (the real
/// `fleet_vmm::registration` lock) before booting and refuses when another VM holds it; a VM
/// holds the lock until it exits. `stop_registered` finds VMs only through that registration.
#[derive(Default)]
struct TraceDriver {
    vms: Mutex<BTreeMap<u32, Vm>>,
    last_pid: AtomicU32,
}

struct Vm {
    sandbox: SandboxId,
    _lock: std::fs::File,
}

impl TraceDriver {
    fn halt(&self, pid: u32) -> bool {
        self.vms
            .lock()
            .is_ok_and(|mut vms| vms.remove(&pid).is_some())
    }

    fn running(&self) -> BTreeMap<u32, SandboxId> {
        self.vms.lock().map_or_else(
            |_| BTreeMap::new(),
            |vms| {
                vms.iter()
                    .map(|(pid, vm)| (*pid, vm.sandbox.clone()))
                    .collect()
            },
        )
    }
}

#[async_trait]
impl VmDriver for TraceDriver {
    fn name(&self) -> &'static str {
        "trace"
    }

    fn capabilities(&self) -> VmCapabilities {
        VmCapabilities {
            disk_snapshot: true,
            live_memory_snapshot: false,
            warm_pool: false,
        }
    }

    async fn start(&self, config: &SandboxConfig) -> Result<VmHandle, CoreError> {
        if pause(Point::Boot).await != Decision::Go {
            return Err(CoreError::Driver("injected boot failure".into()));
        }
        let dir = config
            .launch_spec
            .as_ref()
            .and_then(|spec| spec.sandbox_dir.clone())
            .ok_or_else(|| CoreError::Driver("launch spec has no sandbox_dir".into()))?;
        // Spec VM ids count successful boots from 1, so the pid of the n-th VM is n.
        let pid = self.last_pid.load(Ordering::SeqCst) + 1;
        let registration = ShimRegistration {
            pid,
            control_socket: None,
            started_at_ms: 0,
        };
        let lock = match register(Path::new(&dir), &registration) {
            Ok(lock) => lock,
            Err(RegisterError::Held) => {
                return Err(CoreError::ConcurrentModification {
                    sandbox_id: config.id.clone(),
                });
            }
            Err(err) => return Err(CoreError::Driver(err.to_string())),
        };
        self.last_pid.store(pid, Ordering::SeqCst);
        self.vms
            .lock()
            .map_err(|_| CoreError::Driver("poisoned".into()))?
            .insert(
                pid,
                Vm {
                    sandbox: config.id.clone(),
                    _lock: lock,
                },
            );
        pause(Point::Booted).await;
        Ok(VmHandle {
            sandbox_id: config.id.clone(),
            driver: self.name().into(),
            pid: Some(pid),
            control_socket: None,
        })
    }

    async fn exec(&self, _handle: &VmHandle, _req: &ExecRequest) -> Result<ExecOutcome, CoreError> {
        Err(CoreError::Driver("not used by the trace replay".into()))
    }

    async fn exec_stream(
        &self,
        _handle: &VmHandle,
        _req: &ExecRequest,
        _on_chunk: ExecChunkSink,
    ) -> Result<ExecResult, CoreError> {
        Err(CoreError::Driver("not used by the trace replay".into()))
    }

    async fn open_pty(
        &self,
        _handle: &VmHandle,
        _req: &PtyOpenRequest,
    ) -> Result<PtySession, CoreError> {
        Err(CoreError::Driver("not used by the trace replay".into()))
    }

    async fn sync_fs(&self, _handle: &VmHandle) -> Result<(), CoreError> {
        pause(Point::SyncFs).await;
        Ok(())
    }

    async fn stop(&self, handle: &VmHandle) -> Result<(), CoreError> {
        let decision = pause(Point::DriverStop).await;
        if decision != Decision::FailVmSurvives {
            if let Some(pid) = handle.pid {
                self.halt(pid);
            }
        }
        match decision {
            Decision::Go => Ok(()),
            Decision::Fail | Decision::FailVmSurvives => {
                Err(CoreError::Driver("injected stop failure".into()))
            }
        }
    }

    async fn is_alive(&self, handle: &VmHandle) -> Result<bool, CoreError> {
        Ok(handle
            .pid
            .is_some_and(|pid| self.vms.lock().is_ok_and(|vms| vms.contains_key(&pid))))
    }

    async fn stop_registered(&self, sandbox_dir: &str) -> Result<(), CoreError> {
        for _ in 0..3 {
            match probe(Path::new(sandbox_dir)).map_err(|err| CoreError::Driver(err.to_string()))? {
                LockState::Free => return Ok(()),
                LockState::Held(Some(registration)) => {
                    if !self.halt(registration.pid) {
                        return Err(CoreError::Driver(format!(
                            "'{sandbox_dir}' is held by unknown pid {}",
                            registration.pid
                        )));
                    }
                }
                LockState::Held(None) => {
                    return Err(CoreError::Driver(format!(
                        "'{sandbox_dir}' is held without a registration"
                    )));
                }
            }
        }
        Err(CoreError::Driver(format!(
            "'{sandbox_dir}' is still held after stopping its VMs"
        )))
    }
}

/// Real local storage; `prepare_rootfs` pauses and can be made to fail.
struct PausingStorage {
    inner: Arc<LocalStorageDriver>,
}

#[async_trait]
impl StorageDriver for PausingStorage {
    async fn pull_image(&self, reference: &str) -> Result<ImageSummary, CoreError> {
        self.inner.pull_image(reference).await
    }

    async fn prepare_rootfs(&self, config: &SandboxConfig) -> Result<String, CoreError> {
        if pause(Point::Prepare).await != Decision::Go {
            return Err(CoreError::Storage("injected storage failure".into()));
        }
        self.inner.prepare_rootfs(config).await
    }

    async fn fork_workspace(&self, config: &SandboxConfig) -> Result<Option<String>, CoreError> {
        self.inner.fork_workspace(config).await
    }

    async fn diff_workspace(
        &self,
        sandbox_id: &SandboxId,
        base_workspace: &str,
    ) -> Result<WorkspaceDiff, CoreError> {
        self.inner.diff_workspace(sandbox_id, base_workspace).await
    }

    async fn export_workspace(
        &self,
        sandbox_id: &SandboxId,
        base_workspace: &str,
        dest_dir: &str,
    ) -> Result<WorkspaceDiff, CoreError> {
        self.inner
            .export_workspace(sandbox_id, base_workspace, dest_dir)
            .await
    }

    async fn snapshot_disk(
        &self,
        sandbox_id: &SandboxId,
        snapshot_id: &SnapshotId,
    ) -> Result<SnapshotDiskOutcome, CoreError> {
        self.inner.snapshot_disk(sandbox_id, snapshot_id).await
    }

    async fn anchor_snapshot_workspace(
        &self,
        sandbox_id: &SandboxId,
        snapshot_id: &SnapshotId,
    ) -> Result<Option<String>, CoreError> {
        self.inner
            .anchor_snapshot_workspace(sandbox_id, snapshot_id)
            .await
    }

    async fn prepare_memory_snapshot_staging(
        &self,
        snapshot_id: &SnapshotId,
    ) -> Result<(String, String, String), CoreError> {
        self.inner
            .prepare_memory_snapshot_staging(snapshot_id)
            .await
    }

    async fn commit_memory_snapshot(
        &self,
        snapshot_id: &SnapshotId,
        state_path: &str,
        mem_path: &str,
    ) -> Result<MemorySnapshotRef, CoreError> {
        self.inner
            .commit_memory_snapshot(snapshot_id, state_path, mem_path)
            .await
    }

    async fn cleanup_memory_staging(&self, state_path: &str) -> Result<(), CoreError> {
        self.inner.cleanup_memory_staging(state_path).await
    }

    async fn prepare_memory_restore(
        &self,
        snapshot_id: &SnapshotId,
        target_sandbox_id: &SandboxId,
        expected_digest: &str,
    ) -> Result<Option<MemoryRestoreSpec>, CoreError> {
        self.inner
            .prepare_memory_restore(snapshot_id, target_sandbox_id, expected_digest)
            .await
    }

    async fn delete_snapshot(&self, snapshot_id: &SnapshotId) -> Result<(), CoreError> {
        self.inner.delete_snapshot(snapshot_id).await
    }

    async fn fs_read(&self, sandbox_id: &SandboxId, rel_path: &str) -> Result<Vec<u8>, CoreError> {
        self.inner.fs_read(sandbox_id, rel_path).await
    }

    async fn fs_write(
        &self,
        sandbox_id: &SandboxId,
        rel_path: &str,
        data: &[u8],
    ) -> Result<usize, CoreError> {
        self.inner.fs_write(sandbox_id, rel_path, data).await
    }

    async fn fs_list(
        &self,
        sandbox_id: &SandboxId,
        rel_path: &str,
    ) -> Result<Vec<FsEntry>, CoreError> {
        self.inner.fs_list(sandbox_id, rel_path).await
    }

    async fn cleanup_sandbox(&self, sandbox_id: &SandboxId) -> Result<(), CoreError> {
        self.inner.cleanup_sandbox(sandbox_id).await
    }

    fn persistent_disk_path(&self, sandbox_id: &SandboxId) -> String {
        self.inner.persistent_disk_path(sandbox_id)
    }

    fn sandbox_dir(&self, sandbox_id: &SandboxId) -> String {
        self.inner.sandbox_dir(sandbox_id)
    }
}

/// Attaches nothing; `detach` is a pause point.
struct PausingNetwork;

#[async_trait]
impl NetworkDriver for PausingNetwork {
    async fn attach(
        &self,
        _sandbox_id: &SandboxId,
        _policy: &EgressPolicy,
        _secrets: &[SecretBinding],
    ) -> Result<Option<NetworkAttachment>, CoreError> {
        Ok(None)
    }

    async fn detach(&self, _sandbox_id: &SandboxId) -> Result<(), CoreError> {
        pause(Point::Detach).await;
        Ok(())
    }
}

/// A real store whose `list` pauses after reading, where the spec's `reconcileRead` ends.
struct PausingStore<S> {
    inner: Arc<S>,
}

#[async_trait]
impl<S: SandboxStore + 'static> SandboxStore for PausingStore<S> {
    async fn insert(&self, entry: StoredSandbox) -> Result<StoredSandbox, CoreError> {
        self.inner.insert(entry).await
    }

    async fn get(&self, id: &SandboxId) -> Result<Option<StoredSandbox>, CoreError> {
        self.inner.get(id).await
    }

    async fn update(&self, entry: StoredSandbox) -> Result<(), CoreError> {
        self.inner.update(entry).await
    }

    async fn touch_last_active(&self, id: &SandboxId, now_ms: u64) -> Result<bool, CoreError> {
        self.inner.touch_last_active(id, now_ms).await
    }

    async fn update_lease(
        &self,
        id: &SandboxId,
        change: LeaseChange,
        now_ms: u64,
    ) -> Result<Option<StoredSandbox>, CoreError> {
        self.inner.update_lease(id, change, now_ms).await
    }

    async fn transition_if_state(
        &self,
        id: &SandboxId,
        expected: SandboxState,
        next: SandboxState,
        now_ms: u64,
        clear_runtime: bool,
    ) -> Result<Option<StoredSandbox>, CoreError> {
        self.inner
            .transition_if_state(id, expected, next, now_ms, clear_runtime)
            .await
    }

    async fn transition_if_version(
        &self,
        id: &SandboxId,
        expected_version: u64,
        expected: SandboxState,
        next: SandboxState,
        patch: RowPatch,
        now_ms: u64,
    ) -> Result<Option<StoredSandbox>, CoreError> {
        self.inner
            .transition_if_version(id, expected_version, expected, next, patch, now_ms)
            .await
    }

    async fn list(&self, owner: Option<&OwnerId>) -> Result<Vec<StoredSandbox>, CoreError> {
        let rows = self.inner.list(owner).await?;
        pause(Point::Listed).await;
        Ok(rows)
    }

    async fn remove(&self, id: &SandboxId) -> Result<Option<StoredSandbox>, CoreError> {
        self.inner.remove(id).await
    }
}

#[async_trait]
impl<S: SnapshotStore + 'static> SnapshotStore for PausingStore<S> {
    async fn insert_snapshot(&self, snapshot: Snapshot) -> Result<(), CoreError> {
        self.inner.insert_snapshot(snapshot).await
    }

    async fn get_snapshot(&self, id: &SnapshotId) -> Result<Option<Snapshot>, CoreError> {
        self.inner.get_snapshot(id).await
    }

    async fn list_snapshots(&self, owner: Option<&OwnerId>) -> Result<Vec<Snapshot>, CoreError> {
        self.inner.list_snapshots(owner).await
    }

    async fn remove_snapshot(&self, id: &SnapshotId) -> Result<Option<Snapshot>, CoreError> {
        self.inner.remove_snapshot(id).await
    }
}

#[async_trait]
impl<S: EventLog + 'static> EventLog for PausingStore<S> {
    async fn record_event(&self, event: NewEvent) -> Result<(), CoreError> {
        self.inner.record_event(event).await
    }

    async fn list_events(
        &self,
        owner: Option<&OwnerId>,
        after_id: Option<i64>,
        limit: usize,
    ) -> Result<Vec<SandboxEvent>, CoreError> {
        self.inner.list_events(owner, after_id, limit).await
    }
}

struct TraceClock(AtomicU64);

impl TraceClock {
    fn set(&self, now_ms: u64) {
        self.0.store(now_ms, Ordering::SeqCst);
    }
}

impl Clock for TraceClock {
    fn now_ms(&self) -> u64 {
        self.0.load(Ordering::SeqCst)
    }
}

// -------------------------------------------------------------------------------------------
// ITF traces
// -------------------------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Eq)]
struct SpecRow {
    present: bool,
    state: String,
    vm: i64,
    gen_: i64,
    secrets: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct SpecTask {
    kind: String,
    sid: String,
    pc: i64,
    vm: i64,
}

#[derive(Debug, Default)]
struct Picks {
    t: Option<i64>,
    s: Option<String>,
    v: Option<i64>,
    roll: Option<i64>,
    b2: Option<bool>,
}

#[derive(Debug)]
struct SpecState {
    action: String,
    picks: Picks,
    rows: BTreeMap<String, SpecRow>,
    disk: BTreeMap<String, bool>,
    alive: BTreeSet<i64>,
    next_vm: i64,
    /// Only the in-flight (non-`Idle`) requests.
    tasks: BTreeMap<i64, SpecTask>,
}

fn field<'a>(value: &'a Value, name: &str) -> TestResult<&'a Value> {
    value
        .get(name)
        .ok_or_else(|| fail(format!("ITF value has no field '{name}': {value}")))
}

fn itf_int(value: &Value) -> TestResult<i64> {
    field(value, "#bigint")?
        .as_str()
        .ok_or_else(|| fail("#bigint is not a string"))?
        .parse()
        .map_err(|err| fail(format!("bad #bigint: {err}")))
}

fn itf_bool(value: &Value) -> TestResult<bool> {
    value
        .as_bool()
        .ok_or_else(|| fail(format!("not a bool: {value}")))
}

fn itf_str(value: &Value) -> TestResult<String> {
    value
        .as_str()
        .map(str::to_owned)
        .ok_or_else(|| fail(format!("not a string: {value}")))
}

fn itf_tag(value: &Value) -> TestResult<String> {
    itf_str(field(value, "tag")?)
}

fn itf_array<'a>(value: &'a Value, kind: &str) -> TestResult<&'a Vec<Value>> {
    field(value, kind)?
        .as_array()
        .ok_or_else(|| fail(format!("{kind} is not an array")))
}

fn itf_map(value: &Value) -> TestResult<Vec<(&Value, &Value)>> {
    itf_array(value, "#map")?
        .iter()
        .map(|entry| match entry.as_array().map(Vec::as_slice) {
            Some([key, val]) => Ok((key, val)),
            _ => Err(fail(format!("bad #map entry: {entry}"))),
        })
        .collect()
}

/// A nondeterministic pick of the step that led to this state (`None` in the initial state).
fn itf_pick<'a>(state: &'a Value, name: &str) -> TestResult<Option<&'a Value>> {
    let pick = field(field(state, "mbt::nondetPicks")?, name)?;
    Ok(match itf_tag(pick)?.as_str() {
        "Some" => Some(field(pick, "value")?),
        _ => None,
    })
}

fn decode_state(state: &Value) -> TestResult<SpecState> {
    let picks = Picks {
        t: itf_pick(state, "t")?.map(itf_int).transpose()?,
        s: itf_pick(state, "s")?.map(itf_str).transpose()?,
        v: itf_pick(state, "v")?.map(itf_int).transpose()?,
        roll: itf_pick(state, "roll")?.map(itf_int).transpose()?,
        b2: itf_pick(state, "b2")?.map(itf_bool).transpose()?,
    };
    let mut rows = BTreeMap::new();
    for (sid, row) in itf_map(field(state, "rows")?)? {
        rows.insert(
            itf_str(sid)?,
            SpecRow {
                present: itf_bool(field(row, "present")?)?,
                state: itf_tag(field(row, "state")?)?,
                vm: itf_int(field(row, "vm")?)?,
                gen_: itf_int(field(row, "gen")?)?,
                secrets: itf_bool(field(row, "secrets")?)?,
            },
        );
    }
    let mut disk = BTreeMap::new();
    for (sid, exists) in itf_map(field(state, "disk")?)? {
        disk.insert(itf_str(sid)?, itf_bool(exists)?);
    }
    let alive = itf_array(field(state, "alive")?, "#set")?
        .iter()
        .map(itf_int)
        .collect::<TestResult<_>>()?;
    let mut tasks = BTreeMap::new();
    for (id, task) in itf_map(field(state, "tasks")?)? {
        let kind = itf_tag(field(task, "kind")?)?;
        if kind != "Idle" {
            tasks.insert(
                itf_int(id)?,
                SpecTask {
                    kind,
                    sid: itf_str(field(task, "sid")?)?,
                    pc: itf_int(field(task, "pc")?)?,
                    vm: itf_int(field(task, "vm")?)?,
                },
            );
        }
    }
    Ok(SpecState {
        action: itf_str(field(state, "mbt::actionTaken")?)?,
        picks,
        rows,
        disk,
        alive,
        next_vm: itf_int(field(state, "nextVm")?)?,
        tasks,
    })
}

fn load_trace(path: &Path) -> TestResult<Vec<SpecState>> {
    let raw = std::fs::read_to_string(path)?;
    let trace: Value = serde_json::from_str(&raw)?;
    field(&trace, "states")?
        .as_array()
        .ok_or_else(|| fail("states is not an array"))?
        .iter()
        .map(decode_state)
        .collect()
}

// -------------------------------------------------------------------------------------------
// The harness
// -------------------------------------------------------------------------------------------

struct InFlight {
    kind: &'static str,
    join: JoinHandle<()>,
    paused: Option<(Point, oneshot::Sender<Decision>)>,
}

struct TempDir(PathBuf);

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Real-side counterpart of a spec row.
#[derive(Debug, Clone, PartialEq, Eq)]
struct RealRow {
    present: bool,
    state: String,
    vm: i64,
    secrets: bool,
    version: u64,
}

struct Harness {
    engine: Arc<FleetEngine>,
    store: Arc<dyn SandboxStore>,
    storage: Arc<LocalStorageDriver>,
    driver: Arc<TraceDriver>,
    clock: Arc<TraceClock>,
    events_tx: mpsc::UnboundedSender<(i64, Event)>,
    events_rx: mpsc::UnboundedReceiver<(i64, Event)>,
    requests: BTreeMap<i64, InFlight>,
    snapshots: u32,
    _tmp: TempDir,
}

#[derive(Clone, Copy, Debug)]
enum StoreKind {
    InMemory,
    Sqlite,
}

fn sandbox_id(sid: &str) -> TestResult<SandboxId> {
    Ok(SandboxId::new(format!("sbx_{sid}"))?)
}

fn owner_id(sid: &str) -> TestResult<OwnerId> {
    // One owner per sandbox, so `reconcile(Some(owner))` looks at that sandbox only, as the
    // spec's per-sandbox `reconcileRead` does.
    Ok(OwnerId::new(format!("owner_{sid}"))?)
}

fn sandbox_config(sid: &str, secrets: bool) -> TestResult<SandboxConfig> {
    let mut config = SandboxConfig::new(
        sandbox_id(sid)?,
        WorkspaceId::new("ws_trace")?,
        owner_id(sid)?,
        SandboxSource::Image {
            reference: IMAGE.into(),
        },
    );
    if secrets {
        config.egress = EgressPolicy::Allowlist {
            hosts: vec!["api.example.com".into()],
        };
        config.secrets = vec![SecretBinding {
            env_var: "API_TOKEN".into(),
            placeholder: "fleet-placeholder-token".into(),
            allowed_hosts: vec!["api.example.com".into()],
        }];
    }
    Ok(config)
}

fn state_name(state: SandboxState) -> &'static str {
    match state {
        SandboxState::Creating => "Creating",
        SandboxState::Starting => "Starting",
        SandboxState::Running => "Running",
        SandboxState::Snapshotting => "Snapshotting",
        SandboxState::Stopping => "Stopping",
        SandboxState::Stopped => "Stopped",
        SandboxState::Failed => "Failed",
        SandboxState::Destroyed => "Destroyed",
    }
}

/// Where a real request must be paused while the spec request is at `task.pc`.
fn expected_point(task: &SpecTask) -> TestResult<Point> {
    Ok(match (task.kind.as_str(), task.pc) {
        ("Create", 1) => Point::Prepare,
        ("Create", 2) | ("Start", 1) => Point::Boot,
        ("Create", 3) | ("Start", 2) => Point::Booted,
        // A stop of a row without a VM handle skips `driver.stop`.
        ("Stop", 1) if task.vm == 0 => Point::Detach,
        ("Stop", 1) => Point::DriverStop,
        ("Stop", 2) | ("Destroy", 1) => Point::Detach,
        ("Snap", 1) => Point::SyncFs,
        ("Reconcile", 1) => Point::Listed,
        other => return Err(fail(format!("no pause point for spec request {other:?}"))),
    })
}

impl Harness {
    async fn new(kind: StoreKind) -> TestResult<Self> {
        let tmp =
            TempDir(std::env::temp_dir().join(format!("fleet-trace-{}", uuid::Uuid::new_v4())));
        let storage = Arc::new(LocalStorageDriver::open(tmp.0.join("storage"))?);
        storage.install_empty_image(IMAGE)?;
        let driver = Arc::new(TraceDriver::default());
        let clock = Arc::new(TraceClock(AtomicU64::new(BASE_TIME_MS)));
        let pausing_storage: Arc<dyn StorageDriver> = Arc::new(PausingStorage {
            inner: storage.clone(),
        });
        let (engine, store): (FleetEngine, Arc<dyn SandboxStore>) = match kind {
            StoreKind::InMemory => {
                let inner = Arc::new(InMemorySandboxStore::new());
                let engine = FleetEngine::with_storage(
                    driver.clone(),
                    Arc::new(PausingStore {
                        inner: inner.clone(),
                    }),
                    pausing_storage,
                    clock.clone(),
                );
                (engine, inner)
            }
            StoreKind::Sqlite => {
                let inner = Arc::new(SqliteSandboxStore::open(tmp.0.join("fleet.db"))?);
                let engine = FleetEngine::with_storage(
                    driver.clone(),
                    Arc::new(PausingStore {
                        inner: inner.clone(),
                    }),
                    pausing_storage,
                    clock.clone(),
                );
                (engine, inner)
            }
        };
        let (events_tx, events_rx) = mpsc::unbounded_channel();
        Ok(Self {
            engine: Arc::new(engine.with_network(Arc::new(PausingNetwork))),
            store,
            storage,
            driver,
            clock,
            events_tx,
            events_rx,
            requests: BTreeMap::new(),
            snapshots: 0,
            _tmp: tmp,
        })
    }

    /// Starts `op` as spec request `task`; it runs until it pauses at one of `stops` or finishes.
    async fn begin<F>(
        &mut self,
        task: i64,
        kind: &'static str,
        op: F,
        stops: &[Point],
    ) -> TestResult
    where
        F: Future<Output = ()> + Send + 'static,
    {
        if self.requests.contains_key(&task) {
            return Err(fail(format!("request {task} is already in flight")));
        }
        let request = Request {
            task,
            events: self.events_tx.clone(),
        };
        let events = self.events_tx.clone();
        let join = tokio::spawn(REQUEST.scope(request, async move {
            op.await;
            let _ = events.send((task, Event::Finished));
        }));
        self.requests.insert(
            task,
            InFlight {
                kind,
                join,
                paused: None,
            },
        );
        self.run(task, stops).await
    }

    /// Releases request `task` from its pause with `decision`, then runs it to the next stop.
    async fn release(&mut self, task: i64, decision: Decision, stops: &[Point]) -> TestResult {
        let request = self
            .requests
            .get_mut(&task)
            .ok_or_else(|| fail(format!("request {task} is not in flight")))?;
        let (_, resume) = request
            .paused
            .take()
            .ok_or_else(|| fail(format!("request {task} is not paused")))?;
        resume
            .send(decision)
            .map_err(|_| fail(format!("request {task} is gone")))?;
        self.run(task, stops).await
    }

    /// Lets request `task` run, passing every pause point not in `stops`, until it pauses at
    /// one of `stops` or finishes. Every other request is paused meanwhile, so all activity
    /// must come from `task`.
    async fn run(&mut self, task: i64, stops: &[Point]) -> TestResult {
        loop {
            let (from, event) = tokio::time::timeout(STEP_TIMEOUT, self.events_rx.recv())
                .await
                .map_err(|_| fail(format!("request {task} neither paused nor finished")))?
                .ok_or_else(|| fail("event channel closed"))?;
            if from != task {
                return Err(fail(format!(
                    "request {from} ran while only request {task} was released"
                )));
            }
            match event {
                Event::Paused(point, resume) if stops.contains(&point) => {
                    if let Some(request) = self.requests.get_mut(&task) {
                        request.paused = Some((point, resume));
                    }
                    return Ok(());
                }
                Event::Paused(_, resume) => {
                    let _ = resume.send(Decision::Go);
                }
                Event::Finished => {
                    if let Some(request) = self.requests.remove(&task) {
                        request.join.await?;
                    }
                    return Ok(());
                }
            }
        }
    }

    fn paused_at(&self, task: i64) -> Option<Point> {
        self.requests
            .get(&task)
            .and_then(|request| request.paused.as_ref().map(|(point, _)| *point))
    }

    /// The engine process running request `task` dies: its future is dropped wherever it is
    /// paused, and anything it started (a booted VM) keeps running.
    async fn kill(&mut self, task: i64) -> TestResult {
        let request = self
            .requests
            .remove(&task)
            .ok_or_else(|| fail(format!("request {task} is not in flight")))?;
        request.join.abort();
        drop(request.paused);
        let _ = request.join.await;
        Ok(())
    }

    /// Runs the spec step that produced `trace[index]`.
    async fn step(&mut self, trace: &[SpecState], index: usize) -> TestResult {
        let before = &trace[index - 1];
        let after = &trace[index];
        let picks = &after.picks;
        let task = || picks.t.ok_or_else(|| fail("step has no pick 't'"));
        let sid = || picks.s.clone().ok_or_else(|| fail("step has no pick 's'"));
        // A roll of 0 is the spec's rare outcome: a failure, secret bindings, or a stale deadline.
        let rare = picks.roll == Some(0);
        let go_unless = |failed: bool| {
            if failed { Decision::Fail } else { Decision::Go }
        };

        match after.action.as_str() {
            "createBegin" => {
                let config = sandbox_config(&sid()?, rare)?;
                let engine = self.engine.clone();
                let op = async move {
                    let _ = engine.create(config).await;
                };
                self.begin(task()?, "create", op, &[Point::Prepare]).await
            }
            "createPrepare" => self.release(task()?, go_unless(rare), &[Point::Boot]).await,
            "createBoot" | "startBoot" => {
                // The spec bounds the VMs it hands out; past the bound a boot fails.
                let failed = rare || before.next_vm + 1 > MAX_VMS;
                self.release(task()?, go_unless(failed), &[Point::Booted])
                    .await
            }
            "createCommit" | "startCommit" | "stopCommit" | "snapEnd" | "destroyEnd"
            | "reconcileAct" => self.release(task()?, Decision::Go, &[]).await,
            "startBegin" => {
                let (id, owner) = (sandbox_id(&sid()?)?, owner_id(&sid()?)?);
                let engine = self.engine.clone();
                let op = async move {
                    let _ = engine.start(&id, Some(&owner)).await;
                };
                self.begin(task()?, "start", op, &[Point::Boot]).await
            }
            "stopBegin" => {
                let (id, owner) = (sandbox_id(&sid()?)?, owner_id(&sid()?)?);
                let engine = self.engine.clone();
                let op = async move {
                    let _ = engine.stop(&id, Some(&owner)).await;
                };
                self.begin(task()?, "stop", op, &[Point::DriverStop, Point::Detach])
                    .await
            }
            "stopDriver" => match self.paused_at(task()?) {
                Some(Point::DriverStop) => {
                    let decision = match (rare, picks.b2) {
                        (false, _) => Decision::Go,
                        (true, Some(true)) => Decision::FailVmSurvives,
                        (true, _) => Decision::Fail,
                    };
                    let stops: &[Point] = if rare { &[] } else { &[Point::Detach] };
                    self.release(task()?, decision, stops).await
                }
                // No VM handle: the engine skipped `driver.stop`, as the spec's step does.
                Some(Point::Detach) => Ok(()),
                other => Err(fail(format!("stopDriver on a request paused at {other:?}"))),
            },
            "snapBegin" => {
                let (id, owner) = (sandbox_id(&sid()?)?, owner_id(&sid()?)?);
                self.snapshots += 1;
                let snapshot = SnapshotId::new(format!("snap_{}", self.snapshots))?;
                let engine = self.engine.clone();
                let op = async move {
                    let _ = engine.snapshot(&id, snapshot, Some(&owner)).await;
                };
                self.begin(task()?, "snapshot", op, &[Point::SyncFs]).await
            }
            "destroyBegin" => {
                let (id, owner) = (sandbox_id(&sid()?)?, owner_id(&sid()?)?);
                let engine = self.engine.clone();
                let op = async move {
                    let _ = engine.destroy(&id, Some(&owner), false).await;
                };
                self.begin(task()?, "destroy", op, &[Point::Detach]).await
            }
            "reconcileRead" => {
                let (t, s) = (task()?, sid()?);
                // The engine reads the clock when the pass starts, but the spec decides whether
                // the row is stale in `reconcileAct`: look ahead for that step's choice. Every step
                // picks a `t`, so only the two steps that can act on this request count.
                let stale = trace[index + 1..]
                    .iter()
                    .find(|later| {
                        later.picks.t == Some(t)
                            && matches!(later.action.as_str(), "reconcileAct" | "engineCrash")
                    })
                    .is_some_and(|later| {
                        later.action == "reconcileAct" && later.picks.roll == Some(0)
                    });
                let seen = before
                    .rows
                    .get(&s)
                    .map(|row| row.state.as_str())
                    .unwrap_or_default();
                let transitional =
                    matches!(seen, "Creating" | "Starting" | "Stopping" | "Snapshotting");
                if stale && transitional {
                    self.clock.set(STALE_TIME_MS);
                }
                let owner = owner_id(&s)?;
                let engine = self.engine.clone();
                let op = async move {
                    let _ = engine.reconcile(Some(&owner)).await;
                };
                let outcome = self.begin(t, "reconcile", op, &[Point::Listed]).await;
                self.clock.set(BASE_TIME_MS);
                outcome
            }
            "vmCrash" => {
                let vm = picks.v.ok_or_else(|| fail("vmCrash has no pick 'v'"))?;
                let pid = u32::try_from(vm)?;
                if !self.driver.halt(pid) {
                    return Err(fail(format!("vmCrash of VM {vm}, which is not running")));
                }
                Ok(())
            }
            "engineCrash" => self.kill(task()?).await,
            other => Err(fail(format!("unknown spec action '{other}'"))),
        }
    }

    async fn real_rows(
        &self,
        sids: impl Iterator<Item = &String>,
    ) -> TestResult<BTreeMap<String, RealRow>> {
        let mut rows = BTreeMap::new();
        for sid in sids {
            let row = self.store.get(&sandbox_id(sid)?).await?;
            rows.insert(
                sid.clone(),
                match row {
                    Some(row) => RealRow {
                        present: true,
                        state: state_name(row.record.state).into(),
                        vm: row
                            .handle
                            .and_then(|handle| handle.pid)
                            .map_or(0, i64::from),
                        secrets: row.config.is_some_and(|config| config.had_secret_bindings),
                        version: row.version,
                    },
                    None => RealRow {
                        present: false,
                        state: "Destroyed".into(),
                        vm: 0,
                        secrets: false,
                        version: 0,
                    },
                },
            );
        }
        Ok(rows)
    }

    /// Compares the engine's state with the spec's after a step, and checks the invariants on
    /// the engine's own state. Returns the rows for the next step's version comparison.
    async fn check(
        &self,
        before: &SpecState,
        after: &SpecState,
        previous: &BTreeMap<String, RealRow>,
    ) -> TestResult<BTreeMap<String, RealRow>> {
        let mut diffs = Vec::new();
        let rows = self.real_rows(after.rows.keys()).await?;
        for (sid, spec) in &after.rows {
            let Some(real) = rows.get(sid) else { continue };
            if spec.present != real.present {
                diffs.push(format!(
                    "{sid}: row present: spec {}, engine {}",
                    spec.present, real.present
                ));
                continue;
            }
            if !spec.present {
                continue;
            }
            if spec.state != real.state {
                diffs.push(format!(
                    "{sid}: state: spec {}, engine {}",
                    spec.state, real.state
                ));
            }
            if spec.vm != real.vm {
                diffs.push(format!(
                    "{sid}: VM handle: spec {}, engine {}",
                    spec.vm, real.vm
                ));
            }
            if spec.secrets != real.secrets {
                diffs.push(format!(
                    "{sid}: had secrets: spec {}, engine {}",
                    spec.secrets, real.secrets
                ));
            }
            // Versions differ in value (the engine's counter is store-wide), but a row must
            // change version exactly when the spec's row does.
            if let (Some(spec_before), Some(real_before)) =
                (before.rows.get(sid), previous.get(sid))
            {
                if spec_before.present && real_before.present {
                    let spec_changed = spec_before.gen_ != spec.gen_;
                    let real_changed = real_before.version != real.version;
                    if spec_changed != real_changed {
                        diffs.push(format!(
                            "{sid}: version changed: spec {spec_changed}, engine {real_changed}"
                        ));
                    }
                }
            }
        }
        for (sid, spec) in &after.disk {
            let real = Path::new(&self.storage.sandbox_dir(&sandbox_id(sid)?)).exists();
            if *spec != real {
                diffs.push(format!(
                    "{sid}: directory exists: spec {spec}, engine {real}"
                ));
            }
        }
        let running = self.driver.running();
        let real_alive: BTreeSet<i64> = running.keys().map(|pid| i64::from(*pid)).collect();
        if after.alive != real_alive {
            diffs.push(format!(
                "running VMs: spec {:?}, engine {real_alive:?}",
                after.alive
            ));
        }
        let real_tasks: BTreeSet<i64> = self.requests.keys().copied().collect();
        let spec_tasks: BTreeSet<i64> = after.tasks.keys().copied().collect();
        if spec_tasks != real_tasks {
            diffs.push(format!(
                "requests in flight: spec {spec_tasks:?}, engine {real_tasks:?}"
            ));
        } else {
            for (id, task) in &after.tasks {
                let expected = expected_point(task)?;
                let actual = self.paused_at(*id);
                if actual != Some(expected) {
                    let kind = self.requests.get(id).map_or("?", |request| request.kind);
                    diffs.push(format!(
                        "request {id} ({kind} of {}): paused at {actual:?}, spec expects {expected:?}",
                        task.sid
                    ));
                }
            }
        }

        // Invariants, on the engine's state alone.
        for (sid, real) in &rows {
            let was = previous.get(sid);
            if let Some(was) = was {
                let legal = match (was.present, real.present) {
                    (true, true) => {
                        was.state == real.state
                            || parse_state(&was.state)?.can_transition_to(parse_state(&real.state)?)
                    }
                    (false, true) => real.state == "Creating",
                    (true, false) => was.state == "Destroyed",
                    (false, false) => true,
                };
                if !legal {
                    diffs.push(format!(
                        "invariant legalTransitions: {sid} went from {} to {}",
                        was.state, real.state
                    ));
                }
            }
            if real.present
                && matches!(real.state.as_str(), "Running" | "Snapshotting")
                && real.vm == 0
            {
                diffs.push(format!(
                    "invariant liveStateHasHandle: {sid} is {} with no VM",
                    real.state
                ));
            }
        }
        let mut per_sandbox: BTreeMap<&SandboxId, usize> = BTreeMap::new();
        for (pid, sandbox) in &running {
            *per_sandbox.entry(sandbox).or_default() += 1;
            if !Path::new(&self.storage.sandbox_dir(sandbox)).exists() {
                diffs.push(format!(
                    "invariant noVmWithoutDisk: VM {pid} runs on a deleted directory"
                ));
            }
        }
        for (sandbox, count) in per_sandbox {
            if count > 1 {
                diffs.push(format!(
                    "invariant oneVmPerSandbox: {count} VMs run for {sandbox}"
                ));
            }
        }

        if diffs.is_empty() {
            Ok(rows)
        } else {
            Err(fail(diffs.join("\n  ")))
        }
    }
}

fn parse_state(name: &str) -> TestResult<SandboxState> {
    Ok(match name {
        "Creating" => SandboxState::Creating,
        "Starting" => SandboxState::Starting,
        "Running" => SandboxState::Running,
        "Snapshotting" => SandboxState::Snapshotting,
        "Stopping" => SandboxState::Stopping,
        "Stopped" => SandboxState::Stopped,
        "Failed" => SandboxState::Failed,
        "Destroyed" => SandboxState::Destroyed,
        other => return Err(fail(format!("unknown state '{other}'"))),
    })
}

fn describe_step(state: &SpecState) -> String {
    let picks = &state.picks;
    let mut args = Vec::new();
    if let Some(t) = picks.t {
        args.push(format!("t={t}"));
    }
    if let Some(s) = &picks.s {
        args.push(format!("s={s}"));
    }
    if let Some(v) = picks.v {
        args.push(format!("v={v}"));
    }
    if let Some(roll) = picks.roll {
        args.push(format!("roll={roll}"));
    }
    if let Some(b2) = picks.b2 {
        args.push(format!("b2={b2}"));
    }
    format!("{}({})", state.action, args.join(", "))
}

async fn replay(path: &Path, kind: StoreKind) -> TestResult {
    let trace = load_trace(path)?;
    let name = path.display();
    let mut harness = Harness::new(kind).await?;
    let Some(initial) = trace.first() else {
        return Err(fail(format!("{name}: empty trace")));
    };
    let mut rows = harness
        .check(initial, initial, &BTreeMap::new())
        .await
        .map_err(|err| {
            fail(format!(
                "{name} ({kind:?}): initial state differs:\n  {err}"
            ))
        })?;
    for index in 1..trace.len() {
        let context = |err: Box<dyn std::error::Error + Send + Sync>| {
            let recent = trace[index.saturating_sub(8)..=index]
                .iter()
                .map(describe_step)
                .collect::<Vec<_>>()
                .join("\n    ");
            fail(format!(
                "{name} ({kind:?}), step {index} {}:\n  {err}\n  last steps:\n    {recent}",
                describe_step(&trace[index])
            ))
        };
        harness.step(&trace, index).await.map_err(context)?;
        rows = harness
            .check(&trace[index - 1], &trace[index], &rows)
            .await
            .map_err(context)?;
    }
    for task in harness.requests.keys().copied().collect::<Vec<_>>() {
        harness.kill(task).await?;
    }
    Ok(())
}

fn trace_files() -> TestResult<Vec<PathBuf>> {
    let dir = std::env::var_os("FLEET_SPEC_TRACES").map_or_else(
        || Path::new(env!("CARGO_MANIFEST_DIR")).join("../../specs/traces"),
        PathBuf::from,
    );
    let mut files: Vec<PathBuf> = std::fs::read_dir(&dir)
        .map_err(|err| fail(format!("reading traces in {}: {err}", dir.display())))?
        .filter_map(Result::ok)
        .map(|entry| entry.path())
        .filter(|path| path.to_string_lossy().ends_with(".itf.json"))
        .collect();
    files.sort();
    if files.is_empty() {
        return Err(fail(format!("no .itf.json traces in {}", dir.display())));
    }
    Ok(files)
}

async fn replay_all(kind: StoreKind) -> TestResult {
    let files = trace_files()?;
    let mut failures = Vec::new();
    for file in &files {
        if let Err(err) = replay(file, kind).await {
            failures.push(err.to_string());
        }
    }
    if failures.is_empty() {
        Ok(())
    } else {
        Err(fail(format!(
            "{} of {} traces diverged from the spec:\n\n{}",
            failures.len(),
            files.len(),
            failures.join("\n\n")
        )))
    }
}

#[tokio::test]
async fn engine_conforms_to_spec_traces_with_in_memory_store() -> TestResult {
    replay_all(StoreKind::InMemory).await
}

#[tokio::test]
async fn engine_conforms_to_spec_traces_with_sqlite_store() -> TestResult {
    replay_all(StoreKind::Sqlite).await
}
