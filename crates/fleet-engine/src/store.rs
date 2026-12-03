use std::collections::HashMap;

use async_trait::async_trait;
use fleet_core::{
    CoreError, EventLog, NewEvent, SandboxEvent, SandboxRecord, SandboxState, Snapshot,
    SnapshotStore, StoredRuntimeConfig, VmHandle,
};
use fleet_proto::{OwnerId, SandboxId, SnapshotId};
use tokio::sync::RwLock;

#[derive(Debug, Clone)]
pub struct StoredSandbox {
    pub record: SandboxRecord,
    pub default_exec_timeout_ms: u64,
    pub state_updated_at_ms: u64,
    pub handle: Option<VmHandle>,
    /// Non-secret settings kept so a stopped sandbox can be started again.
    pub config: Option<StoredRuntimeConfig>,
    /// Lifecycle version (ADR 0013), assigned by the store from a store-wide counter on every
    /// lifecycle write, so it is never repeated, not even by a later sandbox reusing this id.
    /// Lease edits and activity touches do not change it. Ignored on `insert` and `update`.
    pub version: u64,
}

/// What happens to a row's VM handle in a lifecycle write.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum RuntimePatch {
    #[default]
    Keep,
    Clear,
    /// Records a booted VM: sets `handle`, `driver`, `shim_pid` and `control_socket`.
    Set(VmHandle),
}

/// Host paths of a sandbox's prepared storage.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct StoragePaths {
    pub rootfs_path: Option<String>,
    pub workspace_path: Option<String>,
    pub workspace_fork_path: Option<String>,
}

/// Non-state fields that a lifecycle write changes together with the state.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RowPatch {
    pub runtime: RuntimePatch,
    pub storage: Option<StoragePaths>,
    pub last_active_at_ms: Option<u64>,
    pub ttl_ms: Option<u64>,
}

impl RowPatch {
    #[must_use]
    pub fn clear_runtime() -> Self {
        Self {
            runtime: RuntimePatch::Clear,
            ..Self::default()
        }
    }
}

/// The lifecycle-write rule shared by every store: the row must be in `expected`, the version
/// must match when one is given, and `expected -> next` must be a legal transition. On success
/// the state, patch and timestamp are applied to `entry`; the caller then assigns its new version.
pub fn apply_lifecycle_write(
    entry: &mut StoredSandbox,
    expected_version: Option<u64>,
    expected: SandboxState,
    next: SandboxState,
    patch: &RowPatch,
    now_ms: u64,
) -> Result<bool, CoreError> {
    if entry.record.state != expected || expected_version.is_some_and(|v| v != entry.version) {
        return Ok(false);
    }
    entry.record.state = expected.transition_to(next)?;
    entry.state_updated_at_ms = now_ms;
    match &patch.runtime {
        RuntimePatch::Keep => {}
        RuntimePatch::Clear => {
            entry.record.shim_pid = None;
            entry.record.control_socket = None;
            entry.handle = None;
        }
        RuntimePatch::Set(handle) => {
            entry.record.driver.clone_from(&handle.driver);
            entry.record.shim_pid = handle.pid;
            entry
                .record
                .control_socket
                .clone_from(&handle.control_socket);
            entry.handle = Some(handle.clone());
        }
    }
    if let Some(paths) = &patch.storage {
        entry.record.rootfs_path.clone_from(&paths.rootfs_path);
        entry
            .record
            .workspace_path
            .clone_from(&paths.workspace_path);
        entry
            .record
            .workspace_fork_path
            .clone_from(&paths.workspace_fork_path);
    }
    if let Some(at) = patch.last_active_at_ms {
        entry.record.last_active_at_ms = at;
    }
    if let Some(ttl) = patch.ttl_ms {
        entry.record.ttl_ms = ttl;
    }
    Ok(true)
}

/// `update` may change anything except the lifecycle: the state and the VM handle.
pub fn check_non_lifecycle_update(
    current: &StoredSandbox,
    entry: &StoredSandbox,
) -> Result<(), CoreError> {
    if current.record.state != entry.record.state
        || current.record.shim_pid != entry.record.shim_pid
        || current.record.control_socket != entry.record.control_socket
    {
        return Err(CoreError::Storage(format!(
            "update of sandbox '{}' must not change its state or VM handle; use a lifecycle transition",
            entry.record.id
        )));
    }
    Ok(())
}

/// Lease changes applied atomically by `SandboxStore::update_lease`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct LeaseChange {
    /// New TTL measured from `now_ms`: the deadline becomes `now_ms + ttl_from_now_ms`.
    pub ttl_from_now_ms: Option<u64>,
    /// `Some(Some(ms))` sets the idle timeout, `Some(None)` disables idle reaping.
    pub idle_timeout_ms: Option<Option<u64>>,
    /// Marks the sandbox active at `now_ms` (only effective while `Running`).
    pub touch: bool,
}

/// Persistence seam for sandbox state.
/// Supports both `InMemorySandboxStore` (unit tests) and `SqliteSandboxStore` (WAL mode, ADR 0005).
#[async_trait]
pub trait SandboxStore: Send + Sync {
    /// Inserts a new row and returns it as stored, with its first lifecycle version.
    async fn insert(&self, entry: StoredSandbox) -> Result<StoredSandbox, CoreError>;

    async fn get(&self, id: &SandboxId) -> Result<Option<StoredSandbox>, CoreError>;

    /// Overwrites non-lifecycle fields. Refuses to change the state or the VM handle, which
    /// only `transition_if_state` and `transition_if_version` may change (ADR 0013).
    async fn update(&self, entry: StoredSandbox) -> Result<(), CoreError>;

    /// Updates `last_active_at_ms` strictly if the sandbox is currently `Running`.
    async fn touch_last_active(&self, id: &SandboxId, now_ms: u64) -> Result<bool, CoreError>;

    /// Atomically applies `change` to a sandbox in a live state (`Starting`, `Running`, or
    /// `Stopped`); returns `None` when the sandbox is missing or not in one of those states.
    async fn update_lease(
        &self,
        id: &SandboxId,
        change: LeaseChange,
        now_ms: u64,
    ) -> Result<Option<StoredSandbox>, CoreError>;

    /// Atomically transitions the sandbox from `expected` to `next`, recording `state_updated_at_ms`
    /// and a new version. Only for claiming a sandbox at the start of an operation, where the
    /// read and the write are this one call; an operation that finishes work it began earlier
    /// uses `transition_if_version`.
    async fn transition_if_state(
        &self,
        id: &SandboxId,
        expected: SandboxState,
        next: SandboxState,
        now_ms: u64,
        clear_runtime: bool,
    ) -> Result<Option<StoredSandbox>, CoreError>;

    /// Versioned compare-and-swap (ADR 0013): applies `expected -> next` and `patch` only if the
    /// row exists, is in `expected`, and still has `expected_version`. Returns the new row, or
    /// `None` when another operation changed or removed it. An illegal transition is an error.
    async fn transition_if_version(
        &self,
        id: &SandboxId,
        expected_version: u64,
        expected: SandboxState,
        next: SandboxState,
        patch: RowPatch,
        now_ms: u64,
    ) -> Result<Option<StoredSandbox>, CoreError>;

    async fn list(&self, owner: Option<&OwnerId>) -> Result<Vec<StoredSandbox>, CoreError>;

    async fn remove(&self, id: &SandboxId) -> Result<Option<StoredSandbox>, CoreError>;
}

/// States in which a lease may be edited.
#[must_use]
pub const fn lease_editable(state: SandboxState) -> bool {
    matches!(
        state,
        SandboxState::Starting | SandboxState::Running | SandboxState::Stopped
    )
}

/// Shared lease arithmetic so every store applies a `LeaseChange` identically.
pub fn apply_lease_change(record: &mut SandboxRecord, change: LeaseChange, now_ms: u64) {
    if let Some(ttl) = change.ttl_from_now_ms {
        record.ttl_ms = now_ms
            .saturating_sub(record.created_at_ms)
            .saturating_add(ttl);
    }
    if let Some(idle) = change.idle_timeout_ms {
        record.idle_timeout_ms = idle;
    }
    if change.touch && record.state == SandboxState::Running {
        record.last_active_at_ms = record.last_active_at_ms.max(now_ms);
    }
}

#[derive(Debug, Default)]
pub struct InMemorySandboxStore {
    entries: RwLock<HashMap<SandboxId, StoredSandbox>>,
    /// Last lifecycle version handed out; only advanced while `entries` is write-locked.
    last_version: std::sync::atomic::AtomicU64,
    snapshots: RwLock<HashMap<SnapshotId, Snapshot>>,
    events: RwLock<std::collections::VecDeque<SandboxEvent>>,
}

impl InMemorySandboxStore {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    fn next_version(&self) -> u64 {
        self.last_version
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
            .saturating_add(1)
    }

    async fn lifecycle_write(
        &self,
        id: &SandboxId,
        expected_version: Option<u64>,
        expected: SandboxState,
        next: SandboxState,
        patch: &RowPatch,
        now_ms: u64,
    ) -> Result<Option<StoredSandbox>, CoreError> {
        let _ = expected.transition_to(next)?;
        let mut guard = self.entries.write().await;
        let Some(entry) = guard.get_mut(id) else {
            return Ok(None);
        };
        let mut candidate = entry.clone();
        if !apply_lifecycle_write(
            &mut candidate,
            expected_version,
            expected,
            next,
            patch,
            now_ms,
        )? {
            return Ok(None);
        }
        candidate.version = self.next_version();
        *entry = candidate.clone();
        Ok(Some(candidate))
    }
}

#[async_trait]
impl SandboxStore for InMemorySandboxStore {
    async fn insert(&self, mut entry: StoredSandbox) -> Result<StoredSandbox, CoreError> {
        let mut guard = self.entries.write().await;
        if guard.contains_key(&entry.record.id) {
            return Err(CoreError::SandboxAlreadyExists(entry.record.id));
        }
        entry.version = self.next_version();
        guard.insert(entry.record.id.clone(), entry.clone());
        Ok(entry)
    }

    async fn get(&self, id: &SandboxId) -> Result<Option<StoredSandbox>, CoreError> {
        let guard = self.entries.read().await;
        Ok(guard.get(id).cloned())
    }

    async fn update(&self, mut entry: StoredSandbox) -> Result<(), CoreError> {
        let mut guard = self.entries.write().await;
        let Some(current) = guard.get(&entry.record.id) else {
            return Err(CoreError::SandboxNotFound(entry.record.id));
        };
        check_non_lifecycle_update(current, &entry)?;
        entry.version = current.version;
        entry.handle.clone_from(&current.handle);
        guard.insert(entry.record.id.clone(), entry);
        Ok(())
    }

    async fn touch_last_active(&self, id: &SandboxId, now_ms: u64) -> Result<bool, CoreError> {
        let mut guard = self.entries.write().await;
        let Some(entry) = guard.get_mut(id) else {
            return Ok(false);
        };
        if entry.record.state != SandboxState::Running {
            return Ok(false);
        }
        entry.record.last_active_at_ms = entry.record.last_active_at_ms.max(now_ms);
        Ok(true)
    }

    async fn update_lease(
        &self,
        id: &SandboxId,
        change: LeaseChange,
        now_ms: u64,
    ) -> Result<Option<StoredSandbox>, CoreError> {
        let mut guard = self.entries.write().await;
        let Some(entry) = guard.get_mut(id) else {
            return Ok(None);
        };
        if !lease_editable(entry.record.state) {
            return Ok(None);
        }
        apply_lease_change(&mut entry.record, change, now_ms);
        if let (Some(ttl), Some(config)) = (change.ttl_from_now_ms, entry.config.as_mut()) {
            config.ttl_ms = ttl;
        }
        Ok(Some(entry.clone()))
    }

    async fn transition_if_state(
        &self,
        id: &SandboxId,
        expected: SandboxState,
        next: SandboxState,
        now_ms: u64,
        clear_runtime: bool,
    ) -> Result<Option<StoredSandbox>, CoreError> {
        let patch = if clear_runtime {
            RowPatch::clear_runtime()
        } else {
            RowPatch::default()
        };
        self.lifecycle_write(id, None, expected, next, &patch, now_ms)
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
        self.lifecycle_write(id, Some(expected_version), expected, next, &patch, now_ms)
            .await
    }

    async fn list(&self, owner: Option<&OwnerId>) -> Result<Vec<StoredSandbox>, CoreError> {
        let guard = self.entries.read().await;
        let mut items: Vec<StoredSandbox> = guard
            .values()
            .filter(|entry| owner.is_none_or(|o| &entry.record.owner_id == o))
            .cloned()
            .collect();
        items.sort_by(|a, b| {
            a.record
                .created_at_ms
                .cmp(&b.record.created_at_ms)
                .then_with(|| a.record.id.cmp(&b.record.id))
        });
        Ok(items)
    }

    async fn remove(&self, id: &SandboxId) -> Result<Option<StoredSandbox>, CoreError> {
        let mut guard = self.entries.write().await;
        Ok(guard.remove(id))
    }
}

/// Events retained by the in-memory log; mirrors the SQLite store's bound.
const MAX_MEMORY_EVENTS: usize = 5_000;

#[async_trait]
impl EventLog for InMemorySandboxStore {
    async fn record_event(&self, event: NewEvent) -> Result<(), CoreError> {
        let mut guard = self.events.write().await;
        let id = guard.back().map_or(0, |e| e.id) + 1;
        if guard.len() == MAX_MEMORY_EVENTS {
            guard.pop_front();
        }
        guard.push_back(SandboxEvent {
            id,
            at_ms: event.at_ms,
            owner_id: event.owner_id,
            kind: event.kind,
            subject: event.subject,
            message: event.message,
        });
        Ok(())
    }

    async fn list_events(
        &self,
        owner: Option<&OwnerId>,
        after_id: Option<i64>,
        limit: usize,
    ) -> Result<Vec<SandboxEvent>, CoreError> {
        let guard = self.events.read().await;
        let mut matching: Vec<SandboxEvent> = guard
            .iter()
            .filter(|e| owner.is_none_or(|o| &e.owner_id == o) && e.id > after_id.unwrap_or(0))
            .cloned()
            .collect();
        let excess = matching.len().saturating_sub(limit);
        matching.drain(..excess);
        Ok(matching)
    }
}

#[async_trait]
impl SnapshotStore for InMemorySandboxStore {
    async fn insert_snapshot(&self, snapshot: Snapshot) -> Result<(), CoreError> {
        let mut guard = self.snapshots.write().await;
        if guard.contains_key(&snapshot.id) {
            return Err(CoreError::SnapshotAlreadyExists(snapshot.id));
        }
        if let Some(parent_id) = &snapshot.parent {
            if !guard.contains_key(parent_id) {
                return Err(CoreError::SnapshotNotFound(parent_id.clone()));
            }
        }
        guard.insert(snapshot.id.clone(), snapshot);
        Ok(())
    }

    async fn get_snapshot(&self, id: &SnapshotId) -> Result<Option<Snapshot>, CoreError> {
        let guard = self.snapshots.read().await;
        Ok(guard.get(id).cloned())
    }

    async fn list_snapshots(&self, owner: Option<&OwnerId>) -> Result<Vec<Snapshot>, CoreError> {
        let guard = self.snapshots.read().await;
        let mut items: Vec<Snapshot> = guard
            .values()
            .filter(|snap| owner.is_none_or(|o| &snap.owner_id == o))
            .cloned()
            .collect();
        items.sort_by(|a, b| {
            a.created_at_ms
                .cmp(&b.created_at_ms)
                .then_with(|| a.id.cmp(&b.id))
        });
        Ok(items)
    }

    async fn remove_snapshot(&self, id: &SnapshotId) -> Result<Option<Snapshot>, CoreError> {
        let mut entries_guard = self.entries.write().await;
        let mut guard = self.snapshots.write().await;
        let Some(existing) = guard.get(id) else {
            return Ok(None);
        };
        let has_memory = existing.memory.is_some();
        let referenced_by_live_vm = entries_guard
            .values()
            .any(|e| e.record.parent_snapshot.as_ref() == Some(id) && e.record.state.has_live_vm());
        if has_memory && referenced_by_live_vm {
            return Err(CoreError::SnapshotInUse(id.clone()));
        }

        // Forks and child snapshots hold their own cloned copies, so they only lose the link.
        for entry in entries_guard.values_mut() {
            if entry.record.parent_snapshot.as_ref() == Some(id) {
                entry.record.parent_snapshot = None;
            }
        }
        for snap in guard.values_mut() {
            if snap.parent.as_ref() == Some(id) {
                snap.parent = None;
            }
        }
        Ok(guard.remove(id))
    }
}
