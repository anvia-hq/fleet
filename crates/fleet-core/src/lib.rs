pub mod error;
pub mod model;
pub mod policy;
pub mod ports;
pub mod state;

pub use error::CoreError;
pub use model::{
    BackendAbiVersion, DiffEntry, DiffKind, DiskSnapshotRef, ExecOutcome, ImageSummary,
    MemorySnapshotRef, SandboxConfig, SandboxRecord, SandboxSource, Snapshot, VmCapabilities,
    VmHandle, WorkspaceDiff,
};
pub use policy::{EgressPolicy, ResourceLimits, SecretBinding, WorkspaceMountMode};
pub use ports::{Clock, NetworkDriver, SecretProvider, StorageDriver, VmDriver};
pub use state::SandboxState;
