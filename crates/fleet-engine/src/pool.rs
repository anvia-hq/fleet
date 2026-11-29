use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use fleet_core::{
    CoreError, EgressPolicy, ResourceLimits, SandboxConfig, SandboxRecord, SandboxSource,
    SecretBinding, WorkspaceMountMode,
};
use fleet_proto::{OwnerId, SandboxId, WorkspaceId};
use tokio::sync::Mutex;

use crate::FleetEngine;

/// Full security- and resource-faithful pool key so a warm checkout never violates
/// egress, secret, mount-mode, env, owner, or resource/timeout policies.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct PoolKey {
    source_key: String,
    workspace_id: WorkspaceId,
    workspace_path: Option<String>,
    workspace_mount: WorkspaceMountMode,
    owner_id: OwnerId,
    limits: ResourceLimits,
    egress: EgressPolicy,
    secrets: Vec<SecretBinding>,
    env: BTreeMap<String, String>,
    ttl_ms: u64,
    idle_timeout_ms: u64,
}

impl PoolKey {
    fn from_config(config: &SandboxConfig) -> Self {
        let source_key = match &config.source {
            SandboxSource::Image { reference } => format!("img:{reference}"),
            SandboxSource::Snapshot { snapshot_id } => format!("snap:{snapshot_id}"),
        };
        Self {
            source_key,
            workspace_id: config.workspace_id.clone(),
            workspace_path: config.workspace_path.clone(),
            workspace_mount: config.workspace_mount,
            owner_id: config.owner_id.clone(),
            limits: config.limits.clone(),
            egress: config.egress.clone(),
            secrets: config.secrets.clone(),
            env: config.env.clone(),
            ttl_ms: config.ttl_ms,
            idle_timeout_ms: config.idle_timeout_ms,
        }
    }
}

/// Optional Tier-2 warm VM pool holding pre-booted idle sandboxes keyed by full security
/// and resource policy for sub-20ms agent checkout (ADR 0004).
pub struct WarmPool {
    engine: Arc<FleetEngine>,
    max_idle_per_key: usize,
    idle: Mutex<HashMap<PoolKey, Vec<SandboxRecord>>>,
}

impl WarmPool {
    #[must_use]
    pub fn new(engine: Arc<FleetEngine>, max_idle_per_key: usize) -> Self {
        Self {
            engine,
            max_idle_per_key: max_idle_per_key.max(1),
            idle: Mutex::new(HashMap::new()),
        }
    }

    /// Pre-boots up to `count` idle sandboxes matching `template` (capped by `max_idle_per_key`).
    pub async fn prewarm(
        &self,
        template: &SandboxConfig,
        count: usize,
        mut id_generator: impl FnMut(usize) -> Result<SandboxId, CoreError>,
    ) -> Result<usize, CoreError> {
        template.validate()?;
        let key = PoolKey::from_config(template);
        let existing = {
            let guard = self.idle.lock().await;
            guard.get(&key).map_or(0, Vec::len)
        };
        let to_spawn = count.min(self.max_idle_per_key.saturating_sub(existing));
        let mut created = 0;

        for idx in 0..to_spawn {
            let mut cfg = template.clone();
            cfg.id = id_generator(idx)?;
            let record = self.engine.create(cfg).await?;
            let mut guard = self.idle.lock().await;
            let bucket = guard.entry(key.clone()).or_default();
            if bucket.len() < self.max_idle_per_key {
                bucket.push(record);
                created += 1;
            } else {
                drop(guard);
                let _ = self
                    .engine
                    .destroy(&record.id, Some(&record.owner_id), true)
                    .await;
                break;
            }
        }
        Ok(created)
    }

    /// Checks out a pre-booted warm sandbox if one is alive, unexpired, and matches every
    /// security/resource field of `config`; otherwise transparently cold-boots a new sandbox.
    /// Returns `(record, from_warm_pool)`.
    pub async fn acquire_or_create(
        &self,
        config: SandboxConfig,
    ) -> Result<(SandboxRecord, bool), CoreError> {
        config.validate()?;
        let key = PoolKey::from_config(&config);
        loop {
            let candidate = {
                let mut guard = self.idle.lock().await;
                guard.get_mut(&key).and_then(Vec::pop)
            };
            let Some(record) = candidate else {
                let cold = self.engine.create(config).await?;
                return Ok((cold, false));
            };
            if let Some(live) = self
                .engine
                .checkout_warm_sandbox(&record.id, &record.owner_id)
                .await?
            {
                return Ok((live, true));
            }
            let _ = self
                .engine
                .destroy(&record.id, Some(&record.owner_id), true)
                .await;
        }
    }

    pub async fn idle_count(&self) -> usize {
        let guard = self.idle.lock().await;
        guard.values().map(Vec::len).sum()
    }

    /// Stops and destroys all idle sandboxes currently held in the pool.
    pub async fn drain(&self) -> Result<usize, CoreError> {
        let drained: Vec<SandboxRecord> = {
            let mut guard = self.idle.lock().await;
            guard.drain().flat_map(|(_, v)| v).collect()
        };
        let count = drained.len();
        for record in drained {
            let _ = self
                .engine
                .destroy(&record.id, Some(&record.owner_id), true)
                .await;
        }
        Ok(count)
    }

    #[must_use]
    pub fn max_idle_per_key(&self) -> usize {
        self.max_idle_per_key
    }
}

#[cfg(test)]
mod tests {
    use fleet_vmm::MockVmDriver;

    use super::*;
    use crate::{FixedClock, InMemorySandboxStore};

    fn base_template() -> Result<SandboxConfig, CoreError> {
        Ok(SandboxConfig::new(
            SandboxId::new("sbx-tpl")?,
            WorkspaceId::new("ws_1")?,
            OwnerId::new("alice")?,
            SandboxSource::Image {
                reference: "alpine:3.20".into(),
            },
        ))
    }

    #[tokio::test]
    async fn prewarms_checks_out_warm_and_falls_back_to_cold()
    -> Result<(), Box<dyn std::error::Error>> {
        let driver = Arc::new(MockVmDriver::new());
        let engine = Arc::new(FleetEngine::new(driver.clone()));
        let pool = WarmPool::new(Arc::clone(&engine), 2);

        let template = base_template()?;
        let spawned = pool
            .prewarm(&template, 2, |i| {
                Ok(SandboxId::new(format!("sbx-warm-{i}"))?)
            })
            .await?;
        assert_eq!(spawned, 2);
        assert_eq!(pool.idle_count().await, 2);

        let mut req1 = template.clone();
        req1.id = SandboxId::new("sbx-cold-1")?;
        let (r1, warm1) = pool.acquire_or_create(req1).await?;
        assert!(warm1);
        assert!(r1.id.as_str().starts_with("sbx-warm-"));

        let remaining_id = if r1.id.as_str() == "sbx-warm-0" {
            SandboxId::new("sbx-warm-1")?
        } else {
            SandboxId::new("sbx-warm-0")?
        };
        assert!(driver.simulate_crash(&remaining_id).await);

        let mut req2 = template.clone();
        req2.id = SandboxId::new("sbx-cold-2")?;
        let (r2, warm2) = pool.acquire_or_create(req2).await?;
        assert!(!warm2);
        assert_eq!(r2.id.as_str(), "sbx-cold-2");
        assert_eq!(pool.idle_count().await, 0);

        assert_eq!(pool.drain().await?, 0);
        Ok(())
    }

    #[tokio::test]
    async fn isolates_egress_secrets_and_evicts_expired_candidates()
    -> Result<(), Box<dyn std::error::Error>> {
        use fleet_net::{HostNetworkDriver, SecretVault};

        let certs_dir =
            std::env::temp_dir().join(format!("fleet-pool-net-{}", uuid::Uuid::new_v4()));
        struct CleanupDir(std::path::PathBuf);
        impl Drop for CleanupDir {
            fn drop(&mut self) {
                let _ = std::fs::remove_dir_all(&self.0);
            }
        }
        let _cleanup = CleanupDir(certs_dir.clone());

        let driver = Arc::new(MockVmDriver::new());
        let clock = Arc::new(FixedClock::new(1_000));
        let net = Arc::new(HostNetworkDriver::new(SecretVault::new(), certs_dir));
        let engine = Arc::new(
            FleetEngine::with_dependencies(
                driver,
                Arc::new(InMemorySandboxStore::new()),
                clock.clone(),
            )
            .with_network(net),
        );
        let pool = WarmPool::new(Arc::clone(&engine), 2);

        let mut allowlisted = base_template()?;
        allowlisted.egress = EgressPolicy::Allowlist {
            hosts: vec!["api.openai.com".into()],
        };
        allowlisted.ttl_ms = 5_000;
        allowlisted.idle_timeout_ms = 5_000;

        pool.prewarm(&allowlisted, 1, |i| {
            Ok(SandboxId::new(format!("sbx-allow-{i}"))?)
        })
        .await?;

        // An air-gapped request must NOT receive the egress-allowlisted warm sandbox.
        let mut airgapped = base_template()?;
        airgapped.id = SandboxId::new("sbx-airgap")?;
        airgapped.egress = EgressPolicy::Disabled;
        let (got, warm) = pool.acquire_or_create(airgapped).await?;
        assert!(!warm);
        assert_eq!(got.id.as_str(), "sbx-airgap");
        assert_eq!(pool.idle_count().await, 1);

        // Invalid config must be rejected before checking pool.
        let mut bad = allowlisted.clone();
        bad.ttl_ms = 0;
        assert!(pool.acquire_or_create(bad).await.is_err());

        // Advance clock past TTL; expired warm sandbox must be discarded and replaced by cold boot.
        clock.advance_ms(6_000);
        let mut fresh = allowlisted.clone();
        fresh.id = SandboxId::new("sbx-fresh")?;
        let (got2, warm2) = pool.acquire_or_create(fresh).await?;
        assert!(!warm2);
        assert_eq!(got2.id.as_str(), "sbx-fresh");
        Ok(())
    }
}
