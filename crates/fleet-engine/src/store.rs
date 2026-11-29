use std::collections::HashMap;

use async_trait::async_trait;
use fleet_core::{CoreError, SandboxRecord, SandboxState, VmHandle};
use fleet_proto::{OwnerId, SandboxId};
use tokio::sync::RwLock;

#[derive(Debug, Clone)]
pub struct StoredSandbox {
    pub record: SandboxRecord,
    pub default_exec_timeout_ms: u64,
    pub handle: Option<VmHandle>,
}

/// Persistence seam for sandbox state.
/// Phase 1 uses `InMemorySandboxStore`; Phase 2 plugs in SQLite WAL (ADR 0005).
#[async_trait]
pub trait SandboxStore: Send + Sync {
    async fn insert(&self, entry: StoredSandbox) -> Result<(), CoreError>;

    async fn get(&self, id: &SandboxId) -> Result<Option<StoredSandbox>, CoreError>;

    async fn update(&self, entry: StoredSandbox) -> Result<(), CoreError>;

    /// Updates `last_active_at_ms` strictly if the sandbox is currently `Running`.
    /// Prevents concurrent in-flight `exec` completions from resurrecting `Stopped`/`Failed` rows.
    async fn touch_last_active(&self, id: &SandboxId, now_ms: u64) -> Result<bool, CoreError>;

    /// Atomically transitions the sandbox from `expected` to `next`.
    /// Returns `Ok(None)` if the sandbox no longer exists or is no longer in `expected` state.
    async fn transition_if_state(
        &self,
        id: &SandboxId,
        expected: SandboxState,
        next: SandboxState,
        clear_runtime: bool,
    ) -> Result<Option<StoredSandbox>, CoreError>;

    async fn list(&self, owner: Option<&OwnerId>) -> Result<Vec<StoredSandbox>, CoreError>;

    async fn remove(&self, id: &SandboxId) -> Result<Option<StoredSandbox>, CoreError>;
}

#[derive(Debug, Default)]
pub struct InMemorySandboxStore {
    entries: RwLock<HashMap<SandboxId, StoredSandbox>>,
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

    async fn transition_if_state(
        &self,
        id: &SandboxId,
        expected: SandboxState,
        next: SandboxState,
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
