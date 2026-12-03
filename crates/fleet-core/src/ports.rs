use std::sync::Arc;

use async_trait::async_trait;
use fleet_proto::{
    ExecOutputChunk, ExecRequest, ExecResult, FsEntry, OwnerId, PtyOpenRequest, SandboxId,
    SnapshotId,
};

use crate::{
    BackendAbiVersion, CoreError, EgressPolicy, ExecOutcome, ImageSummary, MemoryRestoreSpec,
    MemorySnapshotRef, NetworkAttachment, NewEvent, SandboxConfig, SandboxEvent, SecretBinding,
    Snapshot, SnapshotDiskOutcome, VmCapabilities, VmHandle, WorkspaceDiff,
};

/// Callback sink invoked synchronously as each output chunk arrives during `exec_stream`.
pub type ExecChunkSink = Arc<dyn Fn(ExecOutputChunk) + Send + Sync>;

/// Events produced by an active interactive PTY session.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PtyOutputEvent {
    Data(Vec<u8>),
    Exit { exit_code: i32 },
}

/// Write/control half of a full-duplex interactive PTY session.
#[async_trait]
pub trait PtyWriter: Send + Sync {
    async fn write_input(&self, data: Vec<u8>) -> Result<(), CoreError>;
    async fn resize(&self, cols: u16, rows: u16) -> Result<(), CoreError>;
    async fn close(&self) -> Result<(), CoreError>;
}

/// Read half of a full-duplex interactive PTY session.
#[async_trait]
pub trait PtyReader: Send {
    async fn next_event(&mut self) -> Result<Option<PtyOutputEvent>, CoreError>;
}

/// Full-duplex interactive PTY session handle returned by `VmDriver::open_pty`.
pub struct PtySession {
    pub writer: Arc<dyn PtyWriter>,
    pub reader: Box<dyn PtyReader>,
}

/// Monotonic/wall clock port so domain orchestration stays deterministically testable.
pub trait Clock: Send + Sync {
    fn now_ms(&self) -> u64;
}

/// Pluggable hypervisor / shim backend port.
#[async_trait]
pub trait VmDriver: Send + Sync {
    fn name(&self) -> &'static str;

    fn capabilities(&self) -> VmCapabilities;

    /// Reports the hypervisor driver and ABI version used to validate Tier 3 memory snapshot restores.
    fn backend_abi(&self) -> BackendAbiVersion {
        BackendAbiVersion {
            driver: self.name().to_string(),
            abi: format!("proto-v{}", fleet_proto::PROTOCOL_VERSION),
        }
    }

    async fn start(&self, config: &SandboxConfig) -> Result<VmHandle, CoreError>;

    async fn exec(&self, handle: &VmHandle, req: &ExecRequest) -> Result<ExecOutcome, CoreError>;

    async fn exec_stream(
        &self,
        handle: &VmHandle,
        req: &ExecRequest,
        on_chunk: ExecChunkSink,
    ) -> Result<ExecResult, CoreError>;

    async fn open_pty(
        &self,
        handle: &VmHandle,
        req: &PtyOpenRequest,
    ) -> Result<PtySession, CoreError>;

    async fn sync_fs(&self, handle: &VmHandle) -> Result<(), CoreError>;

    /// Captures a live Tier 3 VM memory + vCPU state snapshot into host paths `(state_path, mem_path)`,
    /// optionally capturing a point-in-time CoW block disk image into `disk_path` while paused.
    /// Drivers without `capabilities().live_memory_snapshot` return `CoreError::UnsupportedCapability`.
    async fn snapshot_memory(
        &self,
        _handle: &VmHandle,
        _state_path: &str,
        _mem_path: &str,
        _disk_path: Option<&str>,
    ) -> Result<MemorySnapshotRef, CoreError> {
        Err(CoreError::UnsupportedCapability(
            "active VMM driver does not support live memory-state snapshots",
        ))
    }

    async fn stop(&self, handle: &VmHandle) -> Result<(), CoreError>;

    async fn is_alive(&self, handle: &VmHandle) -> Result<bool, CoreError>;

    /// Stops every VM registered in `sandbox_dir` (ADR 0014), whether or not any row records it,
    /// and returns once none is. Called before a sandbox's storage is deleted and after the
    /// reconciler fails a sandbox. Drivers whose VMs never register have nothing to do.
    async fn stop_registered(&self, _sandbox_dir: &str) -> Result<(), CoreError> {
        Ok(())
    }
}

/// Pluggable storage, OCI image cache, workspace file sync, and copy-on-write snapshot port.
#[async_trait]
pub trait StorageDriver: Send + Sync {
    async fn pull_image(&self, reference: &str) -> Result<ImageSummary, CoreError>;

    async fn prepare_rootfs(&self, config: &SandboxConfig) -> Result<String, CoreError>;

    async fn fork_workspace(&self, config: &SandboxConfig) -> Result<Option<String>, CoreError>;

    async fn diff_workspace(
        &self,
        sandbox_id: &SandboxId,
        base_workspace: &str,
    ) -> Result<WorkspaceDiff, CoreError>;

    async fn export_workspace(
        &self,
        sandbox_id: &SandboxId,
        base_workspace: &str,
        dest_dir: &str,
    ) -> Result<WorkspaceDiff, CoreError>;

    async fn snapshot_disk(
        &self,
        sandbox_id: &SandboxId,
        snapshot_id: &SnapshotId,
    ) -> Result<SnapshotDiskOutcome, CoreError>;

    /// Gives a sandbox forked from `snapshot_id` its own CoW copy of the snapshot's workspace to
    /// diff and export against, so deleting the snapshot later cannot break those operations.
    /// Returns `None` when the snapshot has no workspace.
    async fn anchor_snapshot_workspace(
        &self,
        sandbox_id: &SandboxId,
        snapshot_id: &SnapshotId,
    ) -> Result<Option<String>, CoreError>;

    /// Allocates private `0o700` staging file paths `(state_path, mem_path, disk_path)` for capturing
    /// a point-in-time live memory + block disk snapshot before committing atomically.
    async fn prepare_memory_snapshot_staging(
        &self,
        snapshot_id: &SnapshotId,
    ) -> Result<(String, String, String), CoreError>;

    /// Atomically moves the staged memory snapshot directory into the committed snapshot directory,
    /// enforces private `0o600`/`0o700` permissions, and computes the verified SHA-256 digest and size.
    async fn commit_memory_snapshot(
        &self,
        snapshot_id: &SnapshotId,
        state_path: &str,
        mem_path: &str,
    ) -> Result<MemorySnapshotRef, CoreError>;

    /// Removes temporary memory snapshot staging files on capture failure.
    async fn cleanup_memory_staging(&self, state_path: &str) -> Result<(), CoreError>;

    /// Verifies a committed memory snapshot's SHA-256 digest and CoW-clones its RAM backing file
    /// into `target_sandbox_id`'s isolated runtime directory so concurrent forks never share RAM writes.
    async fn prepare_memory_restore(
        &self,
        snapshot_id: &SnapshotId,
        target_sandbox_id: &SandboxId,
        expected_digest: &str,
    ) -> Result<Option<MemoryRestoreSpec>, CoreError>;

    async fn delete_snapshot(&self, snapshot_id: &SnapshotId) -> Result<(), CoreError>;

    async fn fs_read(&self, sandbox_id: &SandboxId, rel_path: &str) -> Result<Vec<u8>, CoreError>;

    async fn fs_write(
        &self,
        sandbox_id: &SandboxId,
        rel_path: &str,
        data: &[u8],
    ) -> Result<usize, CoreError>;

    async fn fs_list(
        &self,
        sandbox_id: &SandboxId,
        rel_path: &str,
    ) -> Result<Vec<FsEntry>, CoreError>;

    async fn cleanup_sandbox(&self, sandbox_id: &SandboxId) -> Result<(), CoreError>;

    /// Path of the sandbox's writable block-device image that outlives `stop` (removed only by
    /// `cleanup_sandbox`). A restored Tier 3 disk wins over a fresh image. The file may not exist
    /// yet: the VMM seeds it from its base image on first boot.
    fn persistent_disk_path(&self, sandbox_id: &SandboxId) -> String;

    /// The sandbox's storage directory, where its shim registers (ADR 0014).
    /// `cleanup_sandbox` refuses to delete it while a registered VM holds its lock.
    fn sandbox_dir(&self, sandbox_id: &SandboxId) -> String;
}

/// Persistence port for immutable snapshot metadata and parent-child lineage.
#[async_trait]
pub trait SnapshotStore: Send + Sync {
    async fn insert_snapshot(&self, snapshot: Snapshot) -> Result<(), CoreError>;

    async fn get_snapshot(&self, id: &SnapshotId) -> Result<Option<Snapshot>, CoreError>;

    async fn list_snapshots(&self, owner: Option<&OwnerId>) -> Result<Vec<Snapshot>, CoreError>;

    /// Removes a snapshot atomically. Disk snapshots are independent copies, so forks and child
    /// snapshots only lose their lineage link; the one exception is a snapshot with memory state
    /// that a live VM still maps, which returns `CoreError::SnapshotInUse`.
    async fn remove_snapshot(&self, id: &SnapshotId) -> Result<Option<Snapshot>, CoreError>;
}

/// Pluggable host-mediated network & egress proxy port (ADR 0006).
#[async_trait]
pub trait NetworkDriver: Send + Sync {
    async fn attach(
        &self,
        sandbox_id: &SandboxId,
        policy: &EgressPolicy,
        secrets: &[SecretBinding],
    ) -> Result<Option<NetworkAttachment>, CoreError>;

    async fn detach(&self, sandbox_id: &SandboxId) -> Result<(), CoreError>;
}

/// Host secret resolver port; returns opaque bindings for host-side substitution.
#[async_trait]
pub trait SecretProvider: Send + Sync {
    async fn resolve_bindings(&self, names: &[String]) -> Result<Vec<SecretBinding>, CoreError>;
}

/// Append-only activity log port (ADR 0012). Recording is best-effort from the engine's point of
/// view: a failing log must never fail the operation it describes.
#[async_trait]
pub trait EventLog: Send + Sync {
    async fn record_event(&self, event: NewEvent) -> Result<(), CoreError>;

    /// Returns up to `limit` most recent events (oldest first), optionally only those with an id
    /// greater than `after_id` and only for `owner` when given. If more than `limit` events are
    /// newer than `after_id`, the oldest of them are skipped: this is a recent-activity view, not
    /// a lossless cursor.
    async fn list_events(
        &self,
        owner: Option<&OwnerId>,
        after_id: Option<i64>,
        limit: usize,
    ) -> Result<Vec<SandboxEvent>, CoreError>;
}
