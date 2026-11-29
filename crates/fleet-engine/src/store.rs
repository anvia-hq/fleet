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
    async fn insert(&self, entry: StoredSandbox) -> Result<(), CoreError>;

    async fn get(&self, id: &SandboxId) -> Result<Option<StoredSandbox>, CoreError>;

    async fn update(&self, entry: StoredSandbox) -> Result<(), CoreError>;

    /// Replaces the stored row only if its state is still `expected`; returns whether it did.
    /// Used to finish `start` without overwriting a concurrent stop, destroy, or reaper transition.
    async fn update_if_state(
        &self,
        entry: StoredSandbox,
        expected: SandboxState,
    ) -> Result<bool, CoreError>;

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

    /// Atomically transitions the sandbox from `expected` to `next`, recording `state_updated_at_ms`.
    async fn transition_if_state(
        &self,
        id: &SandboxId,
        expected: SandboxState,
        next: SandboxState,
        now_ms: u64,
        clear_runtime: bool,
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
    snapshots: RwLock<HashMap<SnapshotId, Snapshot>>,
    events: RwLock<std::collections::VecDeque<SandboxEvent>>,
}

impl InMemorySandboxStore {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }
}

#[async_trait]
impl SandboxStore for InMemorySandboxStore {
    async fn insert(&self, entry: StoredSandbox) -> Result<(), CoreError> {
        let mut guard = self.entries.write().await;
        if guard.contains_key(&entry.record.id) {
            return Err(CoreError::SandboxAlreadyExists(entry.record.id));
        }
        guard.insert(entry.record.id.clone(), entry);
        Ok(())
    }

    async fn get(&self, id: &SandboxId) -> Result<Option<StoredSandbox>, CoreError> {
        let guard = self.entries.read().await;
        Ok(guard.get(id).cloned())
    }

    async fn update(&self, entry: StoredSandbox) -> Result<(), CoreError> {
        let mut guard = self.entries.write().await;
        if !guard.contains_key(&entry.record.id) {
            return Err(CoreError::SandboxNotFound(entry.record.id));
        }
        guard.insert(entry.record.id.clone(), entry);
        Ok(())
    }

    async fn update_if_state(
        &self,
        entry: StoredSandbox,
        expected: SandboxState,
    ) -> Result<bool, CoreError> {
        let mut guard = self.entries.write().await;
        match guard.get(&entry.record.id) {
            Some(current) if current.record.state == expected => {
                guard.insert(entry.record.id.clone(), entry);
                Ok(true)
            }
            _ => Ok(false),
        }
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
        let mut guard = self.entries.write().await;
        let Some(entry) = guard.get_mut(id) else {
            return Ok(None);
        };
        if entry.record.state != expected {
            return Ok(None);
        }
        entry.record.state = entry.record.state.transition_to(next)?;
        entry.state_updated_at_ms = now_ms;
        if clear_runtime {
            entry.record.shim_pid = None;
            entry.record.control_socket = None;
            entry.handle = None;
        }
        Ok(Some(entry.clone()))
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
