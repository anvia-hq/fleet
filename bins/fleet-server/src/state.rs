use std::collections::{BTreeSet, HashMap};
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;

use fleet_engine::FleetEngine;
use fleet_net::{SecretValue, SecretVault};
use fleet_proto::OwnerId;
use sha2::{Digest, Sha256};
use tokio::sync::watch;

use crate::error::ApiError;

/// Shared server configuration and engine dependencies held behind `Arc`.
pub struct ServerState {
    pub engine: Arc<FleetEngine>,
    pub vault: SecretVault,
    /// Fixed-length SHA-256 digest of the configured Bearer token (zero length timing oracle).
    api_token_sha256: Option<[u8; 32]>,
    allowed_secret_envs: BTreeSet<String>,
    override_secrets: HashMap<String, SecretValue>,
    workspace_root: PathBuf,
    pub allow_explicit_rw_mounts: bool,
    pub allow_unrestricted_egress: bool,
    pub default_image: String,
    pub default_owner: Option<OwnerId>,
    pub enable_docs: bool,
    _default_shutdown_tx: Option<watch::Sender<bool>>,
    shutdown_rx: watch::Receiver<bool>,
}

pub struct ServerConfig {
    pub engine: Arc<FleetEngine>,
    pub vault: SecretVault,
    pub api_token: Option<String>,
    pub allowed_secret_envs: Vec<String>,
    pub workspace_root: PathBuf,
    pub allow_explicit_rw_mounts: bool,
    /// Permit `egress.mode = "unrestricted"` on create/fork (operator opt-in, ADR 0009).
    pub allow_unrestricted_egress: bool,
    /// Image used when a create request omits `image`.
    pub default_image: String,
    /// Owner assumed for authenticated requests that omit `X-Fleet-Owner` (ADR 0009).
    pub default_owner: Option<OwnerId>,
    pub enable_docs: bool,
}

impl ServerState {
    pub fn new(cfg: ServerConfig) -> Result<Self, std::io::Error> {
        let canonical_root = std::fs::canonicalize(&cfg.workspace_root)?;
        if !canonical_root.is_dir() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "workspace_root must be an existing directory",
            ));
        }

        let api_token_sha256 = cfg.api_token.filter(|t| !t.trim().is_empty()).map(|raw| {
            let secret = SecretValue::new(raw);
            sha256_bytes(secret.expose_bytes())
        });

        let (default_shutdown_tx, shutdown_rx) = watch::channel(false);

        Ok(Self {
            engine: cfg.engine,
            vault: cfg.vault,
            api_token_sha256,
            allowed_secret_envs: cfg.allowed_secret_envs.into_iter().collect(),
            override_secrets: HashMap::new(),
            workspace_root: canonical_root,
            allow_explicit_rw_mounts: cfg.allow_explicit_rw_mounts,
            allow_unrestricted_egress: cfg.allow_unrestricted_egress,
            default_image: cfg.default_image,
            default_owner: cfg.default_owner,
            enable_docs: cfg.enable_docs,
            _default_shutdown_tx: Some(default_shutdown_tx),
            shutdown_rx,
        })
    }

    /// Attaches a shutdown broadcast receiver so active SSE streams exit cleanly on shutdown.
    #[must_use]
    pub fn with_shutdown(mut self, shutdown_rx: watch::Receiver<bool>) -> Self {
        self._default_shutdown_tx = None;
        self.shutdown_rx = shutdown_rx;
        self
    }

    /// Injects an in-memory host secret value for deterministic testing without mutating global
    /// process environment variables.
    #[must_use]
    pub fn with_host_secret(
        mut self,
        env_var: impl Into<String>,
        raw_value: impl Into<String>,
    ) -> Self {
        let name = env_var.into();
        self.allowed_secret_envs.insert(name.clone());
        self.override_secrets
            .insert(name, SecretValue::new(raw_value));
        self
    }

    #[must_use]
    pub fn shutdown_receiver(&self) -> watch::Receiver<bool> {
        self.shutdown_rx.clone()
    }

    /// The operator's fallback owner, honored only when the server enforces Bearer auth so an
    /// unauthenticated loopback server never invents identities.
    #[must_use]
    pub fn default_owner_for_authenticated(&self) -> Option<OwnerId> {
        if self.requires_auth() {
            self.default_owner.clone()
        } else {
            None
        }
    }

    #[must_use]
    pub const fn requires_auth(&self) -> bool {
        self.api_token_sha256.is_some()
    }

    /// Verifies a supplied Bearer token via fixed-length SHA-256 constant-time comparison.
    #[must_use]
    pub fn verify_bearer_token(&self, candidate: &str) -> bool {
        let Some(expected) = &self.api_token_sha256 else {
            return true;
        };
        let candidate_digest = sha256_bytes(candidate.as_bytes());
        constant_time_eq_32(expected, &candidate_digest)
    }

    /// Resolves a secret strictly from the server's explicit allowlist (`--allow-secret-env`),
    /// returning a zeroizing `SecretValue`.
    pub fn resolve_host_secret(&self, env_var: &str) -> Result<SecretValue, ApiError> {
        if !self.allowed_secret_envs.contains(env_var) {
            return Err(ApiError::forbidden(format!(
                "secret '{env_var}' is not in the server's --allow-secret-env allowlist"
            )));
        }
        if let Some(secret) = self.override_secrets.get(env_var) {
            return Ok(secret.clone());
        }
        let val = std::env::var(env_var).map_err(|_| {
            ApiError::bad_request(format!(
                "allowlisted host secret env var '{env_var}' is not set on server"
            ))
        })?;
        if val.is_empty() {
            return Err(ApiError::bad_request(format!(
                "allowlisted host secret env var '{env_var}' must not be empty"
            )));
        }
        Ok(SecretValue::new(val))
    }

    /// Validates that a client-supplied host path (`workspace_path` or `export` `out_dir`)
    /// stays strictly contained inside `self.workspace_root` with zero symlink escape,
    /// executed off the Tokio async worker pool via `spawn_blocking`.
    pub async fn resolve_contained_path(
        &self,
        raw: &str,
        must_exist: bool,
    ) -> Result<PathBuf, ApiError> {
        let raw_owned = raw.to_string();
        let root = self.workspace_root.clone();
        tokio::task::spawn_blocking(move || {
            resolve_contained_path_blocking(&root, &raw_owned, must_exist)
        })
        .await
        .map_err(|_| ApiError::bad_request("path validation task failed"))?
    }
}

fn resolve_contained_path_blocking(
    workspace_root: &Path,
    raw: &str,
    must_exist: bool,
) -> Result<PathBuf, ApiError> {
    if raw.trim().is_empty() || raw.contains('\0') {
        return Err(ApiError::bad_request("path must be non-empty without NUL"));
    }

    // Normalize components BEFORE any filesystem call: reject `..` and Windows prefixes,
    // strip `.` and trailing slashes so POSIX `lstat` never follows a trailing-slash symlink.
    let raw_path = Path::new(raw);
    let mut is_abs = false;
    let mut normal_parts: Vec<std::ffi::OsString> = Vec::new();
    for comp in raw_path.components() {
        match comp {
            Component::RootDir => is_abs = true,
            Component::CurDir => {}
            Component::Normal(part) => normal_parts.push(part.to_os_string()),
            Component::ParentDir | Component::Prefix(_) => {
                return Err(ApiError::forbidden(
                    "parent directory traversal ('..') is forbidden in server paths",
                ));
            }
        }
    }

    // Determine relative components beneath `workspace_root`.
    let rel_parts: Vec<std::ffi::OsString> = if is_abs {
        let mut normalized_abs = PathBuf::from(std::path::MAIN_SEPARATOR_STR);
        for part in &normal_parts {
            normalized_abs.push(part);
        }
        // Uniformly reject absolute paths outside workspace_root without revealing host existence.
        let Ok(stripped) = normalized_abs.strip_prefix(workspace_root) else {
            return Err(ApiError::forbidden(
                "path escapes configured server --workspace-root",
            ));
        };
        stripped
            .components()
            .filter_map(|c| match c {
                Component::Normal(p) => Some(p.to_os_string()),
                _ => None,
            })
            .collect()
    } else {
        normal_parts
    };

    if !must_exist && rel_parts.is_empty() {
        return Err(ApiError::forbidden(
            "export destination must be a subdirectory strictly inside --workspace-root",
        ));
    }

    // Walk forward component-by-component from `workspace_root` using `symlink_metadata`,
    // rejecting symlinks at ANY intermediate or leaf component!
    let mut current = workspace_root.to_path_buf();
    let mut hit_missing = false;
    for part in &rel_parts {
        current.push(part);
        if hit_missing {
            continue;
        }
        match std::fs::symlink_metadata(&current) {
            Ok(meta) => {
                if meta.file_type().is_symlink() {
                    return Err(ApiError::forbidden(
                        "symlinks are forbidden inside server-contained paths",
                    ));
                }
                if !meta.is_dir() {
                    return Err(ApiError::bad_request(
                        "path component must be a directory, not a regular file",
                    ));
                }
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                if must_exist {
                    return Err(ApiError::bad_request(
                        "workspace_path directory does not exist inside --workspace-root",
                    ));
                }
                hit_missing = true;
            }
            Err(_) => {
                return Err(ApiError::forbidden(
                    "path is inaccessible inside --workspace-root",
                ));
            }
        }
    }

    if must_exist {
        let canonical = std::fs::canonicalize(&current)
            .map_err(|_| ApiError::forbidden("path escapes configured server --workspace-root"))?;
        if !canonical.starts_with(workspace_root) || !canonical.is_dir() {
            return Err(ApiError::forbidden(
                "workspace_path escapes configured server --workspace-root",
            ));
        }
        Ok(canonical)
    } else {
        Ok(current)
    }
}

fn sha256_bytes(input: &[u8]) -> [u8; 32] {
    let digest = Sha256::digest(input);
    let mut out = [0u8; 32];
    out.copy_from_slice(&digest);
    out
}

/// Fixed-length 32-byte constant-time equality with black_box barrier.
fn constant_time_eq_32(a: &[u8; 32], b: &[u8; 32]) -> bool {
    let mut diff: u8 = 0;
    for idx in 0..32 {
        diff |= std::hint::black_box(a[idx] ^ b[idx]);
    }
    std::hint::black_box(diff) == 0
}
