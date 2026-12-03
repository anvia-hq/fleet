use std::collections::BTreeMap;

use fleet_proto::{OwnerId, SandboxId, SnapshotId, WorkspaceId};
use serde::{Deserialize, Serialize};

use crate::{
    CoreError, EgressPolicy, ResourceLimits, SandboxState, SecretBinding, WorkspaceMountMode,
    policy::{DEFAULT_IDLE_TIMEOUT_MS, DEFAULT_TTL_MS},
};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum SandboxSource {
    Image { reference: String },
    Snapshot { snapshot_id: SnapshotId },
}

impl SandboxSource {
    pub fn validate(&self) -> Result<(), CoreError> {
        match self {
            Self::Image { reference } if reference.trim().is_empty() => Err(
                CoreError::InvalidConfig("image reference must not be empty"),
            ),
            Self::Image { .. } | Self::Snapshot { .. } => Ok(()),
        }
    }
}

/// Verified host paths for restoring a Tier 3 live memory + vCPU snapshot (ADR 0007).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemoryRestoreSpec {
    pub state_path: String,
    pub mem_path: String,
    /// Optional CoW-cloned block-device rootfs image captured at the exact paused instant as `mem_path`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rootfs_image_path: Option<String>,
    pub digest: String,
}

/// Options controlling snapshot capture (Tier 1 disk-only vs Tier 3 disk + live memory).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SnapshotOptions {
    #[serde(default)]
    pub include_memory: bool,
}

/// Options controlling fork restore behavior when a parent snapshot includes live memory state.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ForkOptions {
    /// When true, fail closed with `UnsupportedCapability` if live memory restore cannot be used.
    #[serde(default)]
    pub require_memory: bool,
}

/// Resolved host-side launch paths populated by `FleetEngine::create` right before
/// invoking `VmDriver::start` (never persisted in SQLite or pooled in `WarmPool`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VmLaunchSpec {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rootfs_path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace_path: Option<String>,
    #[serde(default)]
    pub workspace_read_only: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host_proxy_addr: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ca_cert_path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub restore_memory: Option<MemoryRestoreSpec>,
    /// Per-sandbox writable block-device image that survives `stop` (Firecracker); the VMM reuses
    /// it when present and seeds it from the base image otherwise.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub persistent_disk_path: Option<String>,
    /// The sandbox's storage directory. A shim registers in it under an exclusive lock
    /// ([`SHIM_LOCK_FILE`]) before booting, and refuses to boot while another VM holds it (ADR 0014).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sandbox_dir: Option<String>,
}

/// File inside a sandbox's storage directory that its shim holds an exclusive `flock` on for its
/// whole life and records its pid and control socket in (ADR 0014). A held lock means a live VM:
/// no second VM may boot on the directory, and the directory may not be deleted.
pub const SHIM_LOCK_FILE: &str = "shim.lock";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SandboxConfig {
    pub id: SandboxId,
    pub workspace_id: WorkspaceId,
    pub owner_id: OwnerId,
    pub source: SandboxSource,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace_path: Option<String>,
    pub workspace_mount: WorkspaceMountMode,
    pub limits: ResourceLimits,
    pub egress: EgressPolicy,
    pub secrets: Vec<SecretBinding>,
    pub env: BTreeMap<String, String>,
    pub ttl_ms: u64,
    pub idle_timeout_ms: u64,
    #[serde(skip)]
    pub launch_spec: Option<VmLaunchSpec>,
}

impl SandboxConfig {
    #[must_use]
    pub fn new(
        id: SandboxId,
        workspace_id: WorkspaceId,
        owner_id: OwnerId,
        source: SandboxSource,
    ) -> Self {
        Self {
            id,
            workspace_id,
            owner_id,
            source,
            workspace_path: None,
            workspace_mount: WorkspaceMountMode::default(),
            limits: ResourceLimits::default(),
            egress: EgressPolicy::default(),
            secrets: Vec::new(),
            env: BTreeMap::new(),
            ttl_ms: DEFAULT_TTL_MS,
            idle_timeout_ms: DEFAULT_IDLE_TIMEOUT_MS,
            launch_spec: None,
        }
    }

    pub fn validate(&self) -> Result<(), CoreError> {
        self.source.validate()?;
        if let Some(path) = &self.workspace_path {
            if path.trim().is_empty() || path.contains('\0') {
                return Err(CoreError::InvalidConfig(
                    "workspace_path must be non-empty and must not contain NUL",
                ));
            }
        }
        self.limits.validate()?;
        self.egress.validate()?;
        if !self.secrets.is_empty() && !matches!(self.egress, EgressPolicy::Allowlist { .. }) {
            return Err(CoreError::InvalidConfig(
                "secret bindings require EgressPolicy::Allowlist",
            ));
        }
        let mut seen_secret_vars = std::collections::BTreeSet::new();
        let mut seen_placeholders = std::collections::BTreeSet::new();
        for secret in &self.secrets {
            secret.validate()?;
            if !seen_secret_vars.insert(secret.env_var.as_str()) {
                return Err(CoreError::InvalidConfig("duplicate secret binding env_var"));
            }
            if !seen_placeholders.insert(secret.placeholder.as_str()) {
                return Err(CoreError::InvalidConfig(
                    "duplicate secret binding placeholder",
                ));
            }
            if self.env.contains_key(&secret.env_var) {
                return Err(CoreError::InvalidConfig(
                    "secret binding env_var must not collide with explicit sandbox env",
                ));
            }
        }
        for (key, value) in &self.env {
            if key.is_empty() || key.contains('=') || key.contains('\0') {
                return Err(CoreError::InvalidConfig(
                    "sandbox env key must be non-empty and must not contain '=' or NUL",
                ));
            }
            if value.contains('\0') {
                return Err(CoreError::InvalidConfig(
                    "sandbox env value must not contain NUL",
                ));
            }
        }
        if self.ttl_ms == 0 {
            return Err(CoreError::InvalidConfig("ttl_ms must be greater than zero"));
        }
        if self.idle_timeout_ms == 0 {
            return Err(CoreError::InvalidConfig(
                "idle_timeout_ms must be greater than zero",
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VmHandle {
    pub sandbox_id: SandboxId,
    pub driver: String,
    pub pid: Option<u32>,
    pub control_socket: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct VmCapabilities {
    pub disk_snapshot: bool,
    pub live_memory_snapshot: bool,
    pub warm_pool: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SandboxRecord {
    pub id: SandboxId,
    pub workspace_id: WorkspaceId,
    pub owner_id: OwnerId,
    pub source: SandboxSource,
    pub state: SandboxState,
    pub driver: String,
    pub shim_pid: Option<u32>,
    pub control_socket: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rootfs_path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace_path: Option<String>,
    #[serde(default)]
    pub workspace_mount: WorkspaceMountMode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace_fork_path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_snapshot: Option<SnapshotId>,
    pub created_at_ms: u64,
    pub last_active_at_ms: u64,
    pub ttl_ms: u64,
    /// `None` disables idle reaping (externally managed sandboxes); the TTL still applies.
    pub idle_timeout_ms: Option<u64>,
}

impl SandboxRecord {
    #[must_use]
    pub const fn is_expired(&self, now_ms: u64) -> bool {
        let ttl_deadline = self.created_at_ms.saturating_add(self.ttl_ms);
        if now_ms >= ttl_deadline {
            return true;
        }
        match self.idle_timeout_ms {
            Some(idle) => now_ms >= self.last_active_at_ms.saturating_add(idle),
            None => false,
        }
    }
}

/// Non-secret sandbox settings persisted so a stopped sandbox can be started again.
///
/// Secret bindings are deliberately not stored: their real values live only in host memory and
/// are dropped when the sandbox detaches (ADR 0006), so a sandbox that had any cannot be restarted.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoredRuntimeConfig {
    pub limits: ResourceLimits,
    pub egress: EgressPolicy,
    pub env: BTreeMap<String, String>,
    pub had_secret_bindings: bool,
    /// TTL window granted at creation; `start` grants a fresh window of this length.
    pub ttl_ms: u64,
}

impl StoredRuntimeConfig {
    #[must_use]
    pub fn from_config(config: &SandboxConfig) -> Self {
        Self {
            limits: config.limits.clone(),
            egress: config.egress.clone(),
            env: config.env.clone(),
            had_secret_bindings: !config.secrets.is_empty(),
            ttl_ms: config.ttl_ms,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecOutcome {
    pub exit_code: i32,
    pub stdout: Vec<u8>,
    pub stderr: Vec<u8>,
    pub duration_ms: u64,
    pub timed_out: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DiskSnapshotRef {
    pub digest: String,
    pub size_bytes: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SnapshotDiskOutcome {
    pub rootfs: DiskSnapshotRef,
    pub workspace: Option<DiskSnapshotRef>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemorySnapshotRef {
    pub digest: String,
    pub size_bytes: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BackendAbiVersion {
    pub driver: String,
    pub abi: String,
}

/// Capability-aware snapshot model supporting Tier 1 (CoW disk) through
/// Tier 3 (live memory + vCPU state) without breaking higher layers.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Snapshot {
    pub id: SnapshotId,
    pub workspace_id: WorkspaceId,
    pub owner_id: OwnerId,
    pub parent: Option<SnapshotId>,
    pub disk: DiskSnapshotRef,
    pub workspace_disk: Option<DiskSnapshotRef>,
    pub memory: Option<MemorySnapshotRef>,
    pub backend_abi: BackendAbiVersion,
    pub created_at_ms: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DiffKind {
    Added,
    Modified,
    Deleted,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DiffEntry {
    pub path: String,
    pub kind: DiffKind,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkspaceDiff {
    pub entries: Vec<DiffEntry>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ImageSummary {
    pub reference: String,
    pub digest: String,
    pub layer_count: usize,
    pub total_bytes: u64,
}

/// Host proxy and ephemeral CA metadata attached to a sandbox when egress is enabled.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NetworkAttachment {
    pub proxy_url: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ca_cert_path: Option<String>,
}
