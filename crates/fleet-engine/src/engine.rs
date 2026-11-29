use std::sync::Arc;

use fleet_core::{
    Clock, CoreError, ExecOutcome, SandboxConfig, SandboxRecord, SandboxState, VmCapabilities,
    VmDriver,
};
use fleet_proto::{ExecRequest, OwnerId, SandboxId};
use serde::{Deserialize, Serialize};
use tracing::{info, warn};

use crate::clock::SystemClock;
use crate::store::{InMemorySandboxStore, SandboxStore, StoredSandbox};

#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReconcileReport {
    pub marked_failed: Vec<SandboxId>,
    pub reaped_expired: Vec<SandboxId>,
}

/// Core runtime orchestrator shared by `fleet-cli` and future `fleet-server`.
pub struct FleetEngine {
    driver: Arc<dyn VmDriver>,
    store: Arc<dyn SandboxStore>,
    clock: Arc<dyn Clock>,
}

impl FleetEngine {
    #[must_use]
    pub fn new(driver: Arc<dyn VmDriver>) -> Self {
        Self::with_dependencies(
            driver,
            Arc::new(InMemorySandboxStore::new()),
            Arc::new(SystemClock),
        )
    }

    #[must_use]
    pub fn with_dependencies(
        driver: Arc<dyn VmDriver>,
        store: Arc<dyn SandboxStore>,
        clock: Arc<dyn Clock>,
    ) -> Self {
        Self {
            driver,
            store,
            clock,
        }
    }

    #[must_use]
    pub fn driver_name(&self) -> &'static str {
        self.driver.name()
    }

    #[must_use]
    pub fn driver_capabilities(&self) -> VmCapabilities {
        self.driver.capabilities()
    }

    pub async fn create(&self, config: SandboxConfig) -> Result<SandboxRecord, CoreError> {
        config.validate()?;
        let now = self.clock.now_ms();

        let creating = SandboxRecord {
            id: config.id.clone(),
            workspace_id: config.workspace_id.clone(),
            owner_id: config.owner_id.clone(),
            source: config.source.clone(),
            state: SandboxState::Creating,
            driver: self.driver.name().to_string(),
            shim_pid: None,
            control_socket: None,
            created_at_ms: now,
            last_active_at_ms: now,
            ttl_ms: config.ttl_ms,
            idle_timeout_ms: config.idle_timeout_ms,
        };

        let mut entry = StoredSandbox {
            record: creating,
            default_exec_timeout_ms: config.limits.default_exec_timeout_ms,
            handle: None,
        };
        self.store.insert(entry.clone()).await?;

        entry.record.state = entry.record.state.transition_to(SandboxState::Starting)?;
        self.store.update(entry.clone()).await?;

        match self.driver.start(&config).await {
            Ok(handle) => {
                entry.record.state = entry.record.state.transition_to(SandboxState::Running)?;
                entry.record.driver.clone_from(&handle.driver);
                entry.record.shim_pid = handle.pid;
                entry
                    .record
                    .control_socket
                    .clone_from(&handle.control_socket);
                entry.record.last_active_at_ms = self.clock.now_ms();
                entry.handle = Some(handle.clone());
                if let Err(err) = self.store.update(entry.clone()).await {
                    let _ = self.driver.stop(&handle).await;
                    return Err(err);
                }
                info!(sandbox_id = %entry.record.id, driver = %entry.record.driver, "sandbox started");
                Ok(entry.record)
            }
            Err(err) => {
                entry.record.state = entry.record.state.transition_to(SandboxState::Failed)?;
                let _ = self.store.update(entry).await;
                Err(err)
            }
        }
    }

    pub async fn get(
        &self,
        id: &SandboxId,
        owner: Option<&OwnerId>,
    ) -> Result<SandboxRecord, CoreError> {
        let entry = self.load_owned(id, owner).await?;
        Ok(entry.record)
    }

    pub async fn list(&self, owner: Option<&OwnerId>) -> Result<Vec<SandboxRecord>, CoreError> {
        let entries = self.store.list(owner).await?;
        Ok(entries.into_iter().map(|e| e.record).collect())
    }

    pub async fn exec(
        &self,
        id: &SandboxId,
        owner: Option<&OwnerId>,
        mut req: ExecRequest,
    ) -> Result<ExecOutcome, CoreError> {
        let entry = self.load_owned(id, owner).await?;
        if entry.record.state != SandboxState::Running {
            return Err(CoreError::UnexpectedState {
                sandbox_id: id.clone(),
                state: entry.record.state,
                expected: "running",
            });
        }
        let handle = entry.handle.as_ref().ok_or_else(|| {
            CoreError::Driver(format!("running sandbox '{id}' is missing a VM handle"))
        })?;

        if req.timeout_ms.is_none() {
            req.timeout_ms = Some(entry.default_exec_timeout_ms);
        }

        let outcome = self.driver.exec(handle, &req).await?;
        // Conditional touch: never resurrects a sandbox that transitioned to Stopped/Failed concurrently.
        let _ = self
            .store
            .touch_last_active(id, self.clock.now_ms())
            .await?;
        Ok(outcome)
    }

    pub async fn sync_fs(&self, id: &SandboxId, owner: Option<&OwnerId>) -> Result<(), CoreError> {
        let entry = self.load_owned(id, owner).await?;
        if entry.record.state != SandboxState::Running {
            return Err(CoreError::UnexpectedState {
                sandbox_id: id.clone(),
                state: entry.record.state,
                expected: "running",
            });
        }
        let handle = entry.handle.as_ref().ok_or_else(|| {
            CoreError::Driver(format!("running sandbox '{id}' is missing a VM handle"))
        })?;
        self.driver.sync_fs(handle).await
    }

    pub async fn stop(
        &self,
        id: &SandboxId,
        owner: Option<&OwnerId>,
    ) -> Result<SandboxRecord, CoreError> {
        let entry = self.load_owned(id, owner).await?;
        if entry.record.state == SandboxState::Stopped {
            return Ok(entry.record);
        }

        let Some(stopping) = self
            .store
            .transition_if_state(id, entry.record.state, SandboxState::Stopping, false)
            .await?
        else {
            let latest = self.load_owned(id, owner).await?;
            if latest.record.state == SandboxState::Stopped {
                return Ok(latest.record);
            }
            return Err(CoreError::UnexpectedState {
                sandbox_id: id.clone(),
                state: latest.record.state,
                expected: "running or starting",
            });
        };

        if let Some(handle) = &stopping.handle {
            if let Err(err) = self.driver.stop(handle).await {
                let _ = self
                    .store
                    .transition_if_state(id, SandboxState::Stopping, SandboxState::Failed, true)
                    .await;
                return Err(err);
            }
        }

        let stopped = self
            .store
            .transition_if_state(id, SandboxState::Stopping, SandboxState::Stopped, true)
            .await?
            .ok_or_else(|| CoreError::SandboxNotFound(id.clone()))?;
        info!(sandbox_id = %stopped.record.id, "sandbox stopped");
        Ok(stopped.record)
    }

    pub async fn destroy(
        &self,
        id: &SandboxId,
        owner: Option<&OwnerId>,
        force: bool,
    ) -> Result<(), CoreError> {
        let mut entry = self.load_owned(id, owner).await?;
        if matches!(
            entry.record.state,
            SandboxState::Running | SandboxState::Starting
        ) {
            if !force {
                return Err(CoreError::UnexpectedState {
                    sandbox_id: id.clone(),
                    state: entry.record.state,
                    expected: "stopped or failed (pass force=true to stop active sandbox)",
                });
            }
            let _ = self.stop(id, owner).await?;
            entry = self.load_owned(id, owner).await?;
        }

        let _ = entry.record.state.transition_to(SandboxState::Destroyed)?;
        self.store.remove(id).await?;
        info!(sandbox_id = %id, "sandbox destroyed");
        Ok(())
    }

    /// Checks live VMs and TTL/idle deadlines, reconciling crashed or expired sandboxes.
    pub async fn reconcile(&self, owner: Option<&OwnerId>) -> Result<ReconcileReport, CoreError> {
        let now = self.clock.now_ms();
        let entries = self.store.list(owner).await?;
        let mut report = ReconcileReport::default();

        for entry in entries {
            if entry.record.state != SandboxState::Running {
                continue;
            }
            let alive = match &entry.handle {
                Some(handle) => self.driver.is_alive(handle).await.unwrap_or(false),
                None => false,
            };

            if !alive {
                if self
                    .store
                    .transition_if_state(
                        &entry.record.id,
                        SandboxState::Running,
                        SandboxState::Failed,
                        true,
                    )
                    .await?
                    .is_some()
                {
                    warn!(sandbox_id = %entry.record.id, "reconciler detected dead sandbox");
                    report.marked_failed.push(entry.record.id);
                }
                continue;
            }

            if entry.record.is_expired(now) {
                warn!(sandbox_id = %entry.record.id, "reconciler reaping expired sandbox");
                let id = entry.record.id.clone();
                if self.stop(&id, owner).await.is_ok() {
                    report.reaped_expired.push(id);
                }
            }
        }

        Ok(report)
    }

    async fn load_owned(
        &self,
        id: &SandboxId,
        owner: Option<&OwnerId>,
    ) -> Result<StoredSandbox, CoreError> {
        let entry = self
            .store
            .get(id)
            .await?
            .ok_or_else(|| CoreError::SandboxNotFound(id.clone()))?;
        if let Some(expected) = owner {
            if &entry.record.owner_id != expected {
                return Err(CoreError::OwnerMismatch {
                    sandbox_id: id.clone(),
                    expected: expected.clone(),
                    actual: entry.record.owner_id,
                });
            }
        }
        Ok(entry)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU64, Ordering};

    use async_trait::async_trait;
    use fleet_core::{SandboxSource, VmHandle};
    use fleet_proto::WorkspaceId;
    use fleet_vmm::MockVmDriver;
    use tokio::sync::Notify;

    use super::*;
    use crate::FixedClock;

    fn test_config(id: &str, owner: &str) -> Result<SandboxConfig, CoreError> {
        Ok(SandboxConfig::new(
            SandboxId::new(id)?,
            WorkspaceId::new("ws_main")?,
            OwnerId::new(owner)?,
            SandboxSource::Image {
                reference: "ghcr.io/fleet/dev:latest".into(),
            },
        ))
    }

    #[tokio::test]
    async fn full_lifecycle_with_mock_driver() -> Result<(), CoreError> {
        let driver = Arc::new(MockVmDriver::new());
        let engine = FleetEngine::new(driver.clone());
        let owner = OwnerId::new("alice")?;

        let cfg = test_config("sbx_1", "alice")?;
        let record = engine.create(cfg).await?;
        assert_eq!(record.state, SandboxState::Running);
        assert!(record.shim_pid.is_some());

        let out = engine
            .exec(
                &record.id,
                Some(&owner),
                ExecRequest::new(vec!["echo".into(), "hello".into(), "fleet".into()]),
            )
            .await?;
        assert_eq!(out.exit_code, 0);
        assert_eq!(out.stdout, b"hello fleet\n");

        engine.sync_fs(&record.id, Some(&owner)).await?;
        assert_eq!(driver.sync_count(&record.id).await, 1);

        // Running sandbox cannot be destroyed without force.
        assert!(
            engine
                .destroy(&record.id, Some(&owner), false)
                .await
                .is_err()
        );

        let stopped = engine.stop(&record.id, Some(&owner)).await?;
        assert_eq!(stopped.state, SandboxState::Stopped);
        assert!(stopped.control_socket.is_none());

        engine.destroy(&record.id, Some(&owner), false).await?;
        assert!(engine.get(&record.id, Some(&owner)).await.is_err());
        Ok(())
    }

    #[tokio::test]
    async fn enforces_default_exec_timeout_when_request_omits_it() -> Result<(), CoreError> {
        let seen_timeout = Arc::new(AtomicU64::new(0));
        let seen_clone = Arc::clone(&seen_timeout);

        let driver = Arc::new(MockVmDriver::with_exec_handler(Arc::new(
            move |_cfg, req| {
                seen_clone.store(req.timeout_ms.unwrap_or(0), Ordering::SeqCst);
                Ok(ExecOutcome {
                    exit_code: 0,
                    stdout: Vec::new(),
                    stderr: Vec::new(),
                    duration_ms: 1,
                    timed_out: false,
                })
            },
        )));
        let engine = FleetEngine::new(driver);

        let mut cfg = test_config("sbx_timeout_default", "alice")?;
        cfg.limits.default_exec_timeout_ms = 12_345;
        let record = engine.create(cfg).await?;

        let _ = engine
            .exec(&record.id, None, ExecRequest::new(vec!["true".into()]))
            .await?;
        assert_eq!(seen_timeout.load(Ordering::SeqCst), 12_345);
        Ok(())
    }

    #[tokio::test]
    async fn concurrent_stop_during_exec_does_not_resurrect_running_state() -> Result<(), CoreError>
    {
        struct BlockingExecDriver {
            entered: Arc<Notify>,
            release: Arc<Notify>,
        }

        #[async_trait]
        impl VmDriver for BlockingExecDriver {
            fn name(&self) -> &'static str {
                "blocking-test"
            }

            fn capabilities(&self) -> VmCapabilities {
                VmCapabilities {
                    disk_snapshot: false,
                    live_memory_snapshot: false,
                    warm_pool: false,
                }
            }

            async fn start(&self, config: &SandboxConfig) -> Result<VmHandle, CoreError> {
                Ok(VmHandle {
                    sandbox_id: config.id.clone(),
                    driver: self.name().into(),
                    pid: Some(42),
                    control_socket: Some("/tmp/fake.sock".into()),
                })
            }

            async fn exec(
                &self,
                _handle: &VmHandle,
                _req: &ExecRequest,
            ) -> Result<ExecOutcome, CoreError> {
                self.entered.notify_one();
                self.release.notified().await;
                Ok(ExecOutcome {
                    exit_code: 0,
                    stdout: Vec::new(),
                    stderr: Vec::new(),
                    duration_ms: 1,
                    timed_out: false,
                })
            }

            async fn sync_fs(&self, _handle: &VmHandle) -> Result<(), CoreError> {
                Ok(())
            }

            async fn stop(&self, _handle: &VmHandle) -> Result<(), CoreError> {
                Ok(())
            }

            async fn is_alive(&self, _handle: &VmHandle) -> Result<bool, CoreError> {
                Ok(true)
            }
        }

        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let driver = Arc::new(BlockingExecDriver {
            entered: Arc::clone(&entered),
            release: Arc::clone(&release),
        });
        let engine = Arc::new(FleetEngine::new(driver));
        let record = engine.create(test_config("sbx_race", "alice")?).await?;

        let engine_for_exec = Arc::clone(&engine);
        let id_for_exec = record.id.clone();
        let exec_task = tokio::spawn(async move {
            engine_for_exec
                .exec(&id_for_exec, None, ExecRequest::new(vec!["true".into()]))
                .await
        });

        entered.notified().await;
        let stopped = engine.stop(&record.id, None).await?;
        assert_eq!(stopped.state, SandboxState::Stopped);

        release.notify_one();
        let _ = exec_task
            .await
            .map_err(|e| CoreError::Driver(e.to_string()))??;

        let final_record = engine.get(&record.id, None).await?;
        assert_eq!(final_record.state, SandboxState::Stopped);
        Ok(())
    }

    #[tokio::test]
    async fn enforces_owner_scoping_across_users() -> Result<(), CoreError> {
        let engine = FleetEngine::new(Arc::new(MockVmDriver::new()));
        let alice = OwnerId::new("alice")?;
        let bob = OwnerId::new("bob")?;

        let s1 = engine.create(test_config("sbx_alice", "alice")?).await?;
        let _s2 = engine.create(test_config("sbx_bob", "bob")?).await?;

        let alice_list = engine.list(Some(&alice)).await?;
        assert_eq!(alice_list.len(), 1);
        assert_eq!(alice_list[0].id, s1.id);

        let err = engine
            .stop(&s1.id, Some(&bob))
            .await
            .err()
            .ok_or_else(|| CoreError::Driver("expected owner mismatch".into()))?;
        assert!(matches!(err, CoreError::OwnerMismatch { .. }));
        Ok(())
    }

    #[tokio::test]
    async fn reconciler_detects_crashes_and_reaps_expired() -> Result<(), CoreError> {
        let driver = Arc::new(MockVmDriver::new());
        let clock = Arc::new(FixedClock::new(1_000));
        let engine = FleetEngine::with_dependencies(
            driver.clone(),
            Arc::new(InMemorySandboxStore::new()),
            clock.clone(),
        );

        let crashed_cfg = test_config("sbx_crash", "alice")?;
        let mut expiring_cfg = test_config("sbx_ttl", "alice")?;
        expiring_cfg.ttl_ms = 5_000;
        expiring_cfg.idle_timeout_ms = 5_000;

        let crashed = engine.create(crashed_cfg).await?;
        let expiring = engine.create(expiring_cfg).await?;

        assert!(driver.simulate_crash(&crashed.id).await);
        clock.advance_ms(6_000);

        let report = engine.reconcile(None).await?;
        assert_eq!(report.marked_failed, vec![crashed.id.clone()]);
        assert_eq!(report.reaped_expired, vec![expiring.id.clone()]);

        assert_eq!(
            engine.get(&crashed.id, None).await?.state,
            SandboxState::Failed
        );
        assert_eq!(
            engine.get(&expiring.id, None).await?.state,
            SandboxState::Stopped
        );
        Ok(())
    }

    #[tokio::test]
    async fn failed_driver_start_marks_sandbox_failed() -> Result<(), CoreError> {
        let driver = Arc::new(MockVmDriver::new());
        driver.fail_next_start();
        let engine = FleetEngine::new(driver);

        let cfg = test_config("sbx_fail", "alice")?;
        let id = cfg.id.clone();
        assert!(engine.create(cfg).await.is_err());
        assert_eq!(engine.get(&id, None).await?.state, SandboxState::Failed);
        Ok(())
    }
}
