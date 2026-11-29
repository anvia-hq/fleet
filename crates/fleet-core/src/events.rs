//! Append-only activity events: what happened to which sandbox or snapshot, and why.
//!
//! Events are operator-facing history (ADR 0012). They never carry secrets, environment values,
//! or file contents, only identifiers, lifecycle verbs, and short human-readable reasons.

use std::fmt;

use fleet_proto::OwnerId;
use serde::{Deserialize, Serialize};

/// Longest `message` kept per event; longer text is truncated on a character boundary.
pub const MAX_EVENT_MESSAGE_CHARS: usize = 240;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EventKind {
    SandboxCreated,
    SandboxStarted,
    SandboxStopped,
    LeaseUpdated,
    SandboxReaped,
    SandboxFailed,
    SandboxDestroyed,
    SnapshotCreated,
    SnapshotDeleted,
}

impl EventKind {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::SandboxCreated => "sandbox_created",
            Self::SandboxStarted => "sandbox_started",
            Self::SandboxStopped => "sandbox_stopped",
            Self::LeaseUpdated => "lease_updated",
            Self::SandboxReaped => "sandbox_reaped",
            Self::SandboxFailed => "sandbox_failed",
            Self::SandboxDestroyed => "sandbox_destroyed",
            Self::SnapshotCreated => "snapshot_created",
            Self::SnapshotDeleted => "snapshot_deleted",
        }
    }

    #[must_use]
    pub fn parse(raw: &str) -> Option<Self> {
        Some(match raw {
            "sandbox_created" => Self::SandboxCreated,
            "sandbox_started" => Self::SandboxStarted,
            "sandbox_stopped" => Self::SandboxStopped,
            "lease_updated" => Self::LeaseUpdated,
            "sandbox_reaped" => Self::SandboxReaped,
            "sandbox_failed" => Self::SandboxFailed,
            "sandbox_destroyed" => Self::SandboxDestroyed,
            "snapshot_created" => Self::SnapshotCreated,
            "snapshot_deleted" => Self::SnapshotDeleted,
            _ => return None,
        })
    }

    /// Whether this event reports something going wrong or being forcibly ended.
    #[must_use]
    pub const fn is_alert(self) -> bool {
        matches!(self, Self::SandboxFailed | Self::SandboxReaped)
    }
}

impl fmt::Display for EventKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// An event as supplied by the engine, before the store assigns it an `id`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewEvent {
    pub at_ms: u64,
    pub owner_id: OwnerId,
    pub kind: EventKind,
    /// Sandbox or snapshot id the event is about.
    pub subject: String,
    pub message: String,
}

impl NewEvent {
    #[must_use]
    pub fn new(
        at_ms: u64,
        owner_id: OwnerId,
        kind: EventKind,
        subject: impl Into<String>,
        message: impl Into<String>,
    ) -> Self {
        Self {
            at_ms,
            owner_id,
            kind,
            subject: subject.into(),
            message: truncate_message(&message.into()),
        }
    }
}

/// A stored event. `id` increases monotonically, so it orders events recorded in the same
/// millisecond and lets a viewer ask only for newer ones.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SandboxEvent {
    pub id: i64,
    pub at_ms: u64,
    pub owner_id: OwnerId,
    pub kind: EventKind,
    pub subject: String,
    pub message: String,
}

#[must_use]
pub fn truncate_message(message: &str) -> String {
    // Control characters would let a message repaint a terminal; keep it to one plain line.
    let single_line: String = message
        .chars()
        .map(|c| if c.is_control() { ' ' } else { c })
        .collect();
    if single_line.chars().count() <= MAX_EVENT_MESSAGE_CHARS {
        return single_line;
    }
    let kept: String = single_line
        .chars()
        .take(MAX_EVENT_MESSAGE_CHARS - 1)
        .collect();
    format!("{kept}…")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn kind_strings_round_trip() {
        for kind in [
            EventKind::SandboxCreated,
            EventKind::SandboxStarted,
            EventKind::SandboxStopped,
            EventKind::LeaseUpdated,
            EventKind::SandboxReaped,
            EventKind::SandboxFailed,
            EventKind::SandboxDestroyed,
            EventKind::SnapshotCreated,
            EventKind::SnapshotDeleted,
        ] {
            assert_eq!(EventKind::parse(kind.as_str()), Some(kind));
        }
        assert_eq!(EventKind::parse("nope"), None);
    }

    #[test]
    fn messages_are_single_line_and_bounded() {
        assert_eq!(truncate_message("a\nb\x1b[31mc"), "a b [31mc");
        let long = "x".repeat(1_000);
        let cut = truncate_message(&long);
        assert_eq!(cut.chars().count(), MAX_EVENT_MESSAGE_CHARS);
        assert!(cut.ends_with('…'));
    }
}
