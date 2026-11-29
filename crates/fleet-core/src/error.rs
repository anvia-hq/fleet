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

    #[error("snapshot '{0}' not found")]
    SnapshotNotFound(SnapshotId),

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

    #[error("storage error: {0}")]
    Storage(String),

    #[error("driver error: {0}")]
    Driver(String),

    #[error("protocol error: {0}")]
    Protocol(#[from] ProtoError),
}
