use async_trait::async_trait;
use fleet_proto::{ExecRequest, SandboxId, SnapshotId};

use crate::{
    CoreError, DiskSnapshotRef, EgressPolicy, ExecOutcome, SandboxConfig, SecretBinding,
    VmCapabilities, VmHandle,
};

/// Monotonic/wall clock port so domain orchestration stays deterministically testable.
pub trait Clock: Send + Sync {
    fn now_ms(&self) -> u64;
}

/// Pluggable hypervisor / shim backend port.
#[async_trait]
pub trait VmDriver: Send + Sync {
    fn name(&self) -> &'static str;

    fn capabilities(&self) -> VmCapabilities;

    async fn start(&self, config: &SandboxConfig) -> Result<VmHandle, CoreError>;

    async fn exec(&self, handle: &VmHandle, req: &ExecRequest) -> Result<ExecOutcome, CoreError>;

    async fn sync_fs(&self, handle: &VmHandle) -> Result<(), CoreError>;

    async fn stop(&self, handle: &VmHandle) -> Result<(), CoreError>;

    async fn is_alive(&self, handle: &VmHandle) -> Result<bool, CoreError>;
}

/// Pluggable storage and copy-on-write snapshot port (implemented in Phase 2).
#[async_trait]
pub trait StorageDriver: Send + Sync {
    async fn prepare_rootfs(&self, config: &SandboxConfig) -> Result<String, CoreError>;

    async fn fork_workspace(&self, config: &SandboxConfig) -> Result<Option<String>, CoreError>;

    async fn snapshot_disk(
        &self,
        sandbox_id: &SandboxId,
        snapshot_id: &SnapshotId,
    ) -> Result<DiskSnapshotRef, CoreError>;

    async fn cleanup_sandbox(&self, sandbox_id: &SandboxId) -> Result<(), CoreError>;
}

/// Pluggable host-mediated network & egress proxy port (implemented in Phase 4).
#[async_trait]
pub trait NetworkDriver: Send + Sync {
    async fn attach(
        &self,
        sandbox_id: &SandboxId,
        policy: &EgressPolicy,
        secrets: &[SecretBinding],
    ) -> Result<(), CoreError>;

    async fn detach(&self, sandbox_id: &SandboxId) -> Result<(), CoreError>;
}

/// Host secret resolver port; returns opaque bindings for host-side substitution.
#[async_trait]
pub trait SecretProvider: Send + Sync {
    async fn resolve_bindings(&self, names: &[String]) -> Result<Vec<SecretBinding>, CoreError>;
}
