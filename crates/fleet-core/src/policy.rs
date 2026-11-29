use serde::{Deserialize, Serialize};

use crate::CoreError;

pub const DEFAULT_VCPUS: u8 = 2;
pub const DEFAULT_MEMORY_MIB: u32 = 512;
pub const DEFAULT_DISK_MIB: u32 = 2048;
pub const DEFAULT_EXEC_TIMEOUT_MS: u64 = 60_000;
pub const DEFAULT_TTL_MS: u64 = 30 * 60 * 1000;
pub const DEFAULT_IDLE_TIMEOUT_MS: u64 = 10 * 60 * 1000;

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ResourceLimits {
    pub vcpus: u8,
    pub memory_mib: u32,
    pub disk_mib: u32,
    pub default_exec_timeout_ms: u64,
}

impl Default for ResourceLimits {
    fn default() -> Self {
        Self {
            vcpus: DEFAULT_VCPUS,
            memory_mib: DEFAULT_MEMORY_MIB,
            disk_mib: DEFAULT_DISK_MIB,
            default_exec_timeout_ms: DEFAULT_EXEC_TIMEOUT_MS,
        }
    }
}

impl ResourceLimits {
    pub fn validate(&self) -> Result<(), CoreError> {
        if self.vcpus == 0 {
            return Err(CoreError::InvalidConfig("vcpus must be at least 1"));
        }
        if self.memory_mib < 64 {
            return Err(CoreError::InvalidConfig("memory_mib must be at least 64"));
        }
        if self.disk_mib < 64 {
            return Err(CoreError::InvalidConfig("disk_mib must be at least 64"));
        }
        if self.default_exec_timeout_ms == 0 {
            return Err(CoreError::InvalidConfig(
                "default_exec_timeout_ms must be greater than zero",
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "mode", rename_all = "snake_case")]
pub enum EgressPolicy {
    #[default]
    Disabled,
    Allowlist {
        hosts: Vec<String>,
    },
    /// Any public host is reachable through the host proxy (SSRF blocking stays on). Opt-in only:
    /// incompatible with secret bindings, because placeholder injection is limited to
    /// allowlisted hosts (ADR 0006, ADR 0009).
    Unrestricted,
}

impl EgressPolicy {
    pub fn validate(&self) -> Result<(), CoreError> {
        if let Self::Allowlist { hosts } = self {
            for host in hosts {
                if !crate::is_valid_host_pattern(host) {
                    return Err(CoreError::InvalidConfig(
                        "egress allowlist host must be a valid hostname, IP, or *.domain pattern",
                    ));
                }
            }
        }
        Ok(())
    }
}

/// Placeholder-based secret binding: the VM receives only `placeholder`, while
/// the host proxy substitutes the real value solely for `allowed_hosts`.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct SecretBinding {
    pub env_var: String,
    pub placeholder: String,
    pub allowed_hosts: Vec<String>,
}

impl SecretBinding {
    pub fn validate(&self) -> Result<(), CoreError> {
        if self.env_var.is_empty() || self.env_var.contains('=') || self.env_var.contains('\0') {
            return Err(CoreError::InvalidConfig(
                "secret binding env_var must be non-empty and must not contain '=' or NUL",
            ));
        }
        if self.placeholder.is_empty() || self.placeholder.contains('\0') {
            return Err(CoreError::InvalidConfig(
                "secret binding placeholder must be non-empty and must not contain NUL",
            ));
        }
        if self.allowed_hosts.is_empty() {
            return Err(CoreError::InvalidConfig(
                "secret binding must specify at least one allowed host",
            ));
        }
        if self
            .allowed_hosts
            .iter()
            .any(|h| !crate::is_valid_host_pattern(h))
        {
            return Err(CoreError::InvalidConfig(
                "secret binding allowed_hosts entries must be valid hostnames, IPs, or *.domain patterns",
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkspaceMountMode {
    /// Default safe mode: per-sandbox copy-on-write branch of the workspace.
    #[default]
    CowFork,
    ReadOnly,
    /// Opt-in direct read-write mount (not recommended for concurrent agents).
    ExplicitReadWrite,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validates_resource_limits() {
        assert!(ResourceLimits::default().validate().is_ok());

        let zero_cpu = ResourceLimits {
            vcpus: 0,
            ..ResourceLimits::default()
        };
        assert!(zero_cpu.validate().is_err());

        let tiny_mem = ResourceLimits {
            memory_mib: 32,
            ..ResourceLimits::default()
        };
        assert!(tiny_mem.validate().is_err());
    }

    #[test]
    fn secret_binding_requires_explicit_allowed_hosts() {
        let binding = SecretBinding {
            env_var: "OPENAI_API_KEY".into(),
            placeholder: "__FLEET_SECRET_OPENAI__".into(),
            allowed_hosts: vec![],
        };
        assert!(binding.validate().is_err());
    }
}
