use std::fmt;

use serde::{Deserialize, Serialize};

use crate::CoreError;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SandboxState {
    Creating,
    Starting,
    Running,
    Snapshotting,
    Stopping,
    Stopped,
    Failed,
    Destroyed,
}

impl SandboxState {
    #[must_use]
    pub const fn can_transition_to(self, next: Self) -> bool {
        matches!(
            (self, next),
            (
                Self::Creating,
                Self::Starting | Self::Failed | Self::Destroyed
            ) | (
                Self::Starting,
                Self::Running | Self::Failed | Self::Stopping
            ) | (
                Self::Running,
                Self::Snapshotting | Self::Stopping | Self::Failed
            ) | (Self::Snapshotting, Self::Running | Self::Failed)
                | (Self::Stopping, Self::Stopped | Self::Failed)
                | (Self::Stopped, Self::Starting | Self::Destroyed)
                | (Self::Failed, Self::Destroyed)
        )
    }

    pub fn transition_to(self, next: Self) -> Result<Self, CoreError> {
        if self.can_transition_to(next) {
            Ok(next)
        } else {
            Err(CoreError::InvalidTransition {
                from: self,
                to: next,
            })
        }
    }

    /// `true` while a VM process exists or is being set up or torn down, so files it maps (such as
    /// a Tier 3 snapshot's `mem.bin`) must stay on disk.
    #[must_use]
    pub const fn has_live_vm(self) -> bool {
        matches!(
            self,
            Self::Creating | Self::Starting | Self::Running | Self::Snapshotting | Self::Stopping
        )
    }

    #[must_use]
    pub const fn is_terminal(self) -> bool {
        matches!(self, Self::Destroyed)
    }
}

impl fmt::Display for SandboxState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let label = match self {
            Self::Creating => "creating",
            Self::Starting => "starting",
            Self::Running => "running",
            Self::Snapshotting => "snapshotting",
            Self::Stopping => "stopping",
            Self::Stopped => "stopped",
            Self::Failed => "failed",
            Self::Destroyed => "destroyed",
        };
        f.write_str(label)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn permits_valid_lifecycle_paths() -> Result<(), CoreError> {
        let s = SandboxState::Creating
            .transition_to(SandboxState::Starting)?
            .transition_to(SandboxState::Running)?
            .transition_to(SandboxState::Snapshotting)?
            .transition_to(SandboxState::Running)?
            .transition_to(SandboxState::Stopping)?
            .transition_to(SandboxState::Stopped)?
            .transition_to(SandboxState::Destroyed)?;
        assert!(s.is_terminal());
        Ok(())
    }

    #[test]
    fn rejects_invalid_transitions() {
        assert!(
            SandboxState::Creating
                .transition_to(SandboxState::Running)
                .is_err()
        );
        assert!(
            SandboxState::Running
                .transition_to(SandboxState::Destroyed)
                .is_err()
        );
        assert!(
            SandboxState::Destroyed
                .transition_to(SandboxState::Running)
                .is_err()
        );
    }
}
