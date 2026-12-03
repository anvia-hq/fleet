use fleet_proto::{OwnerId, ProtoError, SandboxId, SnapshotId};
use thiserror::Error;

use crate::SandboxState;

#[derive(Debug, Error)]
pub enum CoreError {
    #[error("invalid sandbox state transition from {from} to {to}")]
    InvalidTransition {
        from: SandboxState,
        to: SandboxState,
    },

    #[error("invalid configuration: {0}")]
    InvalidConfig(&'static str),

    #[error("sandbox '{0}' not found")]
    SandboxNotFound(SandboxId),

    #[error("sandbox '{0}' already exists")]
    SandboxAlreadyExists(SandboxId),

    #[error("image '{0}' is not in the local store; pull it first or enable auto-pull")]
    ImageNotFound(String),

    #[error("snapshot '{0}' not found")]
    SnapshotNotFound(SnapshotId),

    #[error("snapshot '{0}' already exists")]
    SnapshotAlreadyExists(SnapshotId),

    #[error("snapshot '{0}' cannot be deleted because child snapshots depend on it")]
    SnapshotHasChildren(SnapshotId),

    #[error("snapshot '{0}' cannot be deleted while sandboxes reference it")]
    SnapshotInUse(SnapshotId),

    #[error("snapshot '{snapshot_id}' is owned by '{actual}', not '{expected}'")]
    SnapshotOwnerMismatch {
        snapshot_id: SnapshotId,
        expected: OwnerId,
        actual: OwnerId,
    },

    #[error("sandbox '{sandbox_id}' is owned by '{actual}', not '{expected}'")]
    OwnerMismatch {
        sandbox_id: SandboxId,
        expected: OwnerId,
        actual: OwnerId,
    },

    #[error("sandbox '{sandbox_id}' is in state '{state}', expected '{expected}'")]
    UnexpectedState {
        sandbox_id: SandboxId,
        state: SandboxState,
        expected: &'static str,
    },

    /// Another operation changed the sandbox after this one last read or wrote it (ADR 0013).
    #[error("sandbox '{sandbox_id}' was changed by another operation; retry")]
    ConcurrentModification { sandbox_id: SandboxId },

    #[error("storage error: {0}")]
    Storage(String),

    #[error("network error: {0}")]
    Network(String),

    #[error("driver error: {0}")]
    Driver(String),

    #[error("unsupported capability: {0}")]
    UnsupportedCapability(&'static str),

    #[error("protocol error: {0}")]
    Protocol(#[from] ProtoError),
}
