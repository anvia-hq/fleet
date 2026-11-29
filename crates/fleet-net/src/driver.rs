use std::collections::HashMap;
use std::path::{Path, PathBuf};

use async_trait::async_trait;
use fleet_core::{
    CoreError, EgressPolicy, NetworkAttachment, NetworkDriver, OperatorNetPolicy, SecretBinding,
};
use fleet_proto::SandboxId;
use tokio::io::AsyncWriteExt;
use tokio::sync::Mutex;
use uuid::Uuid;

use crate::proxy::{EgressProxy, ProxyConfig};
use crate::secrets::SecretVault;

struct AttachedSandboxNet {
    proxy: EgressProxy,
    ca_cert_path: Option<PathBuf>,
}

/// Host-side `NetworkDriver` managing per-sandbox egress proxies and ephemeral CA certs (ADR 0006).
pub struct HostNetworkDriver {
    vault: SecretVault,
    certs_dir: PathBuf,
    operator: OperatorNetPolicy,
    active: Mutex<HashMap<SandboxId, AttachedSandboxNet>>,
}

impl HostNetworkDriver {
    #[must_use]
    pub fn new(vault: SecretVault, certs_dir: impl Into<PathBuf>) -> Self {
        Self {
            vault,
            certs_dir: certs_dir.into(),
            operator: OperatorNetPolicy::default(),
            active: Mutex::new(HashMap::new()),
        }
    }

    /// Applies operator-level egress exceptions (internal CIDRs, extra `CONNECT` ports); ADR 0009.
    #[must_use]
    pub fn with_operator_policy(mut self, operator: OperatorNetPolicy) -> Self {
        self.operator = operator;
        self
    }

    #[must_use]
    pub fn vault(&self) -> &SecretVault {
        &self.vault
    }
}

#[async_trait]
impl NetworkDriver for HostNetworkDriver {
    async fn attach(
        &self,
        sandbox_id: &SandboxId,
        policy: &EgressPolicy,
        secrets: &[SecretBinding],
    ) -> Result<Option<NetworkAttachment>, CoreError> {
        if !secrets.is_empty() && !matches!(policy, EgressPolicy::Allowlist { .. }) {
            return Err(CoreError::InvalidConfig(
                "secret bindings require EgressPolicy::Allowlist",
            ));
        }
        if matches!(policy, EgressPolicy::Disabled) {
            return Ok(None);
        }

        // Detach any prior attachment for this sandbox BEFORE creating a new CA file,
        // and never hold `self.active` across `.await`.
        let previous = {
            let mut guard = self.active.lock().await;
            guard.remove(sandbox_id)
        };
        if let Some(old) = previous {
            old.proxy.shutdown().await;
            if let Some(old_ca) = old.ca_cert_path {
                let _ = tokio::fs::remove_file(old_ca).await;
            }
        }

        let mut proxy_config =
            ProxyConfig::new(policy.clone(), secrets.to_vec(), self.vault.clone());
        proxy_config.operator = self.operator.clone();
        let proxy = EgressProxy::start(proxy_config).await?;

        let proxy_url = proxy.proxy_url();
        let ca_cert_path = if let Some(pem) = proxy.ca_cert_pem() {
            match write_ephemeral_ca_file(&self.certs_dir, sandbox_id, pem.as_bytes()).await {
                Ok(path) => Some(path),
                Err(err) => {
                    proxy.shutdown().await;
                    return Err(err);
                }
            }
        } else {
            None
        };

        let ca_path_str = ca_cert_path
            .as_ref()
            .map(|p| p.to_string_lossy().into_owned());

        let replaced = {
            let mut guard = self.active.lock().await;
            guard.insert(
                sandbox_id.clone(),
                AttachedSandboxNet {
                    proxy,
                    ca_cert_path,
                },
            )
        };
        if let Some(old) = replaced {
            old.proxy.shutdown().await;
        }

        Ok(Some(NetworkAttachment {
            proxy_url,
            ca_cert_path: ca_path_str,
        }))
    }

    async fn detach(&self, sandbox_id: &SandboxId) -> Result<(), CoreError> {
        let removed = {
            let mut guard = self.active.lock().await;
            guard.remove(sandbox_id)
        };
        if let Some(attached) = removed {
            attached.proxy.shutdown().await;
            if let Some(ca_path) = attached.ca_cert_path {
                let _ = tokio::fs::remove_file(ca_path).await;
            }
        } else {
            let stale_ca = self.certs_dir.join(format!("{sandbox_id}-ca.pem"));
            let _ = tokio::fs::remove_file(stale_ca).await;
        }
        let _ = self.vault.unregister_sandbox(sandbox_id);
        Ok(())
    }
}

/// Atomically writes `{certs_dir}/{sandbox_id}-ca.pem` with strict `0o600` creation mode
/// using a unique temp file (`create_new(true)`) + `rename`, preventing both permission races
/// and symlink-overwrite attacks.
async fn write_ephemeral_ca_file(
    certs_dir: &Path,
    sandbox_id: &SandboxId,
    pem_bytes: &[u8],
) -> Result<PathBuf, CoreError> {
    ensure_private_certs_dir(certs_dir).await?;

    let final_path = certs_dir.join(format!("{sandbox_id}-ca.pem"));
    let tmp_path = certs_dir.join(format!(".{sandbox_id}-{}.pem.tmp", Uuid::new_v4().simple()));

    let mut opts = tokio::fs::OpenOptions::new();
    opts.write(true).create_new(true);
    #[cfg(unix)]
    opts.mode(0o600);

    let mut file = opts.open(&tmp_path).await.map_err(|err| {
        CoreError::Network(format!(
            "failed creating temp CA cert '{}': {err}",
            tmp_path.display()
        ))
    })?;

    if let Err(err) = file.write_all(pem_bytes).await {
        let _ = tokio::fs::remove_file(&tmp_path).await;
        return Err(CoreError::Network(format!(
            "failed writing temp CA cert '{}': {err}",
            tmp_path.display()
        )));
    }
    if let Err(err) = file.flush().await {
        let _ = tokio::fs::remove_file(&tmp_path).await;
        return Err(CoreError::Network(format!(
            "failed flushing temp CA cert '{}': {err}",
            tmp_path.display()
        )));
    }
    drop(file);

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if let Err(err) =
            tokio::fs::set_permissions(&tmp_path, std::fs::Permissions::from_mode(0o600)).await
        {
            let _ = tokio::fs::remove_file(&tmp_path).await;
            return Err(CoreError::Network(format!(
                "failed setting 0600 on CA cert '{}': {err}",
                tmp_path.display()
            )));
        }
    }

    if let Err(err) = tokio::fs::rename(&tmp_path, &final_path).await {
        let _ = tokio::fs::remove_file(&tmp_path).await;
        return Err(CoreError::Network(format!(
            "failed installing CA cert '{}': {err}",
            final_path.display()
        )));
    }

    Ok(final_path)
}

async fn ensure_private_certs_dir(dir: &Path) -> Result<(), CoreError> {
    match tokio::fs::symlink_metadata(dir).await {
        Ok(meta) => {
            if meta.file_type().is_symlink() || !meta.is_dir() {
                return Err(CoreError::Network(format!(
                    "certs_dir '{}' must be a real directory, not a symlink or file",
                    dir.display()
                )));
            }
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            tokio::fs::create_dir_all(dir).await.map_err(|create_err| {
                CoreError::Network(format!(
                    "failed creating certs_dir '{}': {create_err}",
                    dir.display()
                ))
            })?;
        }
        Err(err) => {
            return Err(CoreError::Network(format!(
                "failed inspecting certs_dir '{}': {err}",
                dir.display()
            )));
        }
    }

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        tokio::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700))
            .await
            .map_err(|perm_err| {
                CoreError::Network(format!(
                    "failed setting 0700 on certs_dir '{}': {perm_err}",
                    dir.display()
                ))
            })?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    struct TempDir(PathBuf);
    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    #[tokio::test]
    async fn reattach_preserves_ca_file_and_replaces_preexisting_symlink_safely()
    -> Result<(), Box<dyn std::error::Error>> {
        let tmp = TempDir(
            std::env::temp_dir().join(format!("fleet-net-drv-{}", Uuid::new_v4().simple())),
        );
        let certs_dir = tmp.0.join("certs");
        let victim = tmp.0.join("host-victim.txt");
        std::fs::create_dir_all(&certs_dir)?;
        std::fs::write(&victim, b"do-not-overwrite")?;

        let sbx_id = SandboxId::new("sbx-ca-test")?;
        #[cfg(unix)]
        std::os::unix::fs::symlink(&victim, certs_dir.join("sbx-ca-test-ca.pem"))?;

        let vault = SecretVault::new();
        let binding = vault.register("API_KEY", "sk-secret", vec!["api.example.com".into()])?;
        let driver = HostNetworkDriver::new(vault, &certs_dir);
        let policy = EgressPolicy::Allowlist {
            hosts: vec!["api.example.com".into()],
        };

        let first = driver
            .attach(&sbx_id, &policy, std::slice::from_ref(&binding))
            .await?
            .ok_or("expected attachment")?;
        let ca_path = PathBuf::from(first.ca_cert_path.ok_or("expected ca_cert_path")?);
        assert!(ca_path.exists());
        assert_eq!(std::fs::read(&victim)?, b"do-not-overwrite");

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let dir_mode = std::fs::metadata(&certs_dir)?.permissions().mode() & 0o777;
            assert_eq!(dir_mode, 0o700);
            let file_mode = std::fs::symlink_metadata(&ca_path)?.permissions().mode() & 0o777;
            assert_eq!(file_mode, 0o600);
        }

        // Re-attaching the same sandbox_id must NOT delete the newly written CA file.
        let second = driver
            .attach(&sbx_id, &policy, std::slice::from_ref(&binding))
            .await?
            .ok_or("expected second attachment")?;
        let ca_path2 = PathBuf::from(second.ca_cert_path.ok_or("expected ca_cert_path 2")?);
        assert!(ca_path2.exists());

        driver.detach(&sbx_id).await?;
        assert!(!ca_path2.exists());
        Ok(())
    }
}
