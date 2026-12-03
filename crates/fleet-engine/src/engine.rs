use std::sync::Arc;

use fleet_core::{
    BackendAbiVersion, Clock, CoreError, EgressPolicy, EventKind, EventLog, ExecChunkSink,
    ExecOutcome, ForkOptions, ImageSummary, MemoryRestoreSpec, NetworkAttachment, NetworkDriver,
    NewEvent, PtySession, ResourceLimits, SandboxConfig, SandboxEvent, SandboxRecord,
    SandboxSource, SandboxState, Snapshot, SnapshotOptions, SnapshotStore, StorageDriver,
    StoredRuntimeConfig, VmCapabilities, VmDriver, VmHandle, VmLaunchSpec, WorkspaceDiff,
    WorkspaceMountMode,
};
use fleet_proto::{
    ExecRequest, ExecResult, FsEntry, OwnerId, PtyOpenRequest, SandboxId, SnapshotId,
};
use serde::{Deserialize, Serialize};
use tracing::{info, warn};

use crate::clock::SystemClock;
use crate::store::{
    InMemorySandboxStore, LeaseChange, RowPatch, RuntimePatch, SandboxStore, StoragePaths,
    StoredSandbox,
};

/// Sandboxes stuck in transitional states (`Creating`/`Starting`/`Stopping`/`Snapshotting`)
/// longer than this elapsed duration *in that state* are recovered to `Failed` by `reconcile`.
const STALE_TRANSITION_MS: u64 = 60_000;

/// Host-managed proxy/CA environment variables that callers must never override via exec/PTY.
const RESERVED_NET_ENV: &[&str] = &[
    "HTTP_PROXY",
    "HTTPS_PROXY",
    "ALL_PROXY",
    "FTP_PROXY",
    "NO_PROXY",
    "SSL_CERT_FILE",
    "NODE_EXTRA_CA_CERTS",
    "CARGO_HTTP_CAINFO",
    "REQUESTS_CA_BUNDLE",
    "CURL_CA_BUNDLE",
];

#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReconcileReport {
    pub marked_failed: Vec<SandboxId>,
    pub reaped_expired: Vec<SandboxId>,
}

/// Longest TTL a lease update may grant (one year); keeps deadline arithmetic far from overflow.
pub const MAX_LEASE_MS: u64 = 366 * 24 * 60 * 60 * 1000;

/// Requested lease change for `FleetEngine::update_lease`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct LeaseUpdate {
    /// New TTL measured from now: the sandbox expires `ttl_ms` after this call.
    pub ttl_ms: Option<u64>,
    /// `Some(Some(ms))` sets the idle timeout; `Some(None)` disables idle reaping entirely.
    pub idle_timeout_ms: Option<Option<u64>>,
    /// Heartbeat: counts as activity now (only while `Running`).
    pub touch: bool,
}

/// A sandbox record plus the non-secret limits persisted for it, for read-only monitoring.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SandboxOverview {
    pub record: SandboxRecord,
    /// `None` for rows created before limits were persisted.
    pub limits: Option<ResourceLimits>,
}

/// Core runtime orchestrator shared by `fleet-cli` and future `fleet-server`.
pub struct FleetEngine {
    driver: Arc<dyn VmDriver>,
    store: Arc<dyn SandboxStore>,
    snapshots: Arc<dyn SnapshotStore>,
    events: Arc<dyn EventLog>,
    storage: Option<Arc<dyn StorageDriver>>,
    network: Option<Arc<dyn NetworkDriver>>,
    clock: Arc<dyn Clock>,
    auto_pull_images: bool,
}

impl FleetEngine {
    #[must_use]
    pub fn new(driver: Arc<dyn VmDriver>) -> Self {
        let store = Arc::new(InMemorySandboxStore::new());
        Self {
            driver,
            snapshots: store.clone(),
            events: store.clone(),
            store,
            storage: None,
            network: None,
            clock: Arc::new(SystemClock),
            auto_pull_images: false,
        }
    }

    #[must_use]
    pub fn with_dependencies(
        driver: Arc<dyn VmDriver>,
        store: Arc<InMemorySandboxStore>,
        clock: Arc<dyn Clock>,
    ) -> Self {
        Self {
            driver,
            snapshots: store.clone(),
            events: store.clone(),
            store,
            storage: None,
            network: None,
            clock,
            auto_pull_images: false,
        }
    }

    #[must_use]
    pub fn with_storage<S>(
        driver: Arc<dyn VmDriver>,
        store: Arc<S>,
        storage: Arc<dyn StorageDriver>,
        clock: Arc<dyn Clock>,
    ) -> Self
    where
        S: SandboxStore + SnapshotStore + EventLog + 'static,
    {
        Self {
            driver,
            snapshots: store.clone(),
            events: store.clone(),
            store,
            storage: Some(storage),
            network: None,
            clock,
            auto_pull_images: false,
        }
    }

    /// Pulls a missing image on `create` instead of failing with `CoreError::ImageNotFound`.
    /// Off by default: pulling reaches the network and can be slow.
    #[must_use]
    pub const fn with_auto_pull_images(mut self, enabled: bool) -> Self {
        self.auto_pull_images = enabled;
        self
    }

    /// Attaches a host-mediated egress & secret proxy driver (`fleet-net`) to this engine.
    #[must_use]
    pub fn with_network(mut self, network: Arc<dyn NetworkDriver>) -> Self {
        self.network = Some(network);
        self
    }

    /// Best-effort activity log write: a failing log must never fail the operation it describes.
    async fn emit(
        &self,
        owner: &OwnerId,
        kind: EventKind,
        subject: &str,
        message: impl Into<String>,
    ) {
        let event = NewEvent::new(self.clock.now_ms(), owner.clone(), kind, subject, message);
        if let Err(err) = self.events.record_event(event).await {
            warn!(error = %err, %kind, subject, "failed to record activity event");
        }
    }

    /// Most recent activity events (oldest first), optionally only those after `after_id`.
    /// Read-only; safe to poll from a dashboard.
    pub async fn list_events(
        &self,
        owner: Option<&OwnerId>,
        after_id: Option<i64>,
        limit: usize,
    ) -> Result<Vec<SandboxEvent>, CoreError> {
        self.events.list_events(owner, after_id, limit).await
    }

    #[must_use]
    pub fn driver_name(&self) -> &'static str {
        self.driver.name()
    }

    #[must_use]
    pub fn driver_capabilities(&self) -> VmCapabilities {
        self.driver.capabilities()
    }

    pub fn driver_backend_abi(&self) -> BackendAbiVersion {
        self.driver.backend_abi()
    }

    pub async fn pull_image(&self, reference: &str) -> Result<ImageSummary, CoreError> {
        let storage = self.require_storage()?;
        storage.pull_image(reference).await
    }

    pub async fn create(&self, config: SandboxConfig) -> Result<SandboxRecord, CoreError> {
        self.create_internal(config, None).await
    }

    async fn create_internal(
        &self,
        config: SandboxConfig,
        memory_restore_source: Option<(SnapshotId, String)>,
    ) -> Result<SandboxRecord, CoreError> {
        config.validate()?;
        let now = self.clock.now_ms();
        let parent_snapshot = match &config.source {
            SandboxSource::Snapshot { snapshot_id } => Some(snapshot_id.clone()),
            SandboxSource::Image { .. } => None,
        };

        let creating = SandboxRecord {
            id: config.id.clone(),
            workspace_id: config.workspace_id.clone(),
            owner_id: config.owner_id.clone(),
            source: config.source.clone(),
            state: SandboxState::Creating,
            driver: self.driver.name().to_string(),
            shim_pid: None,
            control_socket: None,
            rootfs_path: None,
            workspace_path: config.workspace_path.clone(),
            workspace_mount: config.workspace_mount,
            workspace_fork_path: None,
            parent_snapshot,
            created_at_ms: now,
            last_active_at_ms: now,
            ttl_ms: config.ttl_ms,
            idle_timeout_ms: Some(config.idle_timeout_ms),
        };

        let entry = StoredSandbox {
            record: creating,
            default_exec_timeout_ms: config.limits.default_exec_timeout_ms,
            state_updated_at_ms: now,
            handle: None,
            config: Some(StoredRuntimeConfig::from_config(&config)),
            version: 0,
        };
        let mut entry = self.store.insert(entry).await?;

        if let Some(storage) = &self.storage {
            let prepared = match storage.prepare_rootfs(&config).await {
                Err(CoreError::ImageNotFound(reference)) if self.auto_pull_images => {
                    info!(%reference, "image not in local store; pulling before create");
                    match storage.pull_image(&reference).await {
                        Ok(_) => storage.prepare_rootfs(&config).await,
                        Err(err) => Err(err),
                    }
                }
                other => other,
            };
            match prepared {
                Ok(rootfs) => entry.record.rootfs_path = Some(rootfs),
                Err(err) => {
                    let won = self.mark_create_failed(&mut entry, &err).await;
                    if won && matches!(err, CoreError::ImageNotFound(_)) {
                        // A missing image is a caller error that is fixed by pulling; do not leave a
                        // Failed record behind that blocks retrying with the same ID. Only a row
                        // this request still owns is removed, through `Destroyed`.
                        if let Ok(Some(_)) = self
                            .store
                            .transition_if_version(
                                &entry.record.id,
                                entry.version,
                                SandboxState::Failed,
                                SandboxState::Destroyed,
                                RowPatch::default(),
                                self.clock.now_ms(),
                            )
                            .await
                        {
                            let _ = self.store.remove(&entry.record.id).await;
                        }
                    }
                    return Err(err);
                }
            }
            match storage.fork_workspace(&config).await {
                Ok(fork_path) => entry.record.workspace_fork_path = fork_path,
                Err(err) => {
                    self.mark_create_failed(&mut entry, &err).await;
                    return Err(err);
                }
            }
            // A fork diffs/exports against its own copy of the snapshot workspace, so deleting the
            // snapshot later cannot break those operations.
            if let (SandboxSource::Snapshot { snapshot_id }, None) =
                (&config.source, &config.workspace_path)
            {
                match storage
                    .anchor_snapshot_workspace(&config.id, snapshot_id)
                    .await
                {
                    Ok(base) => entry.record.workspace_path = base,
                    Err(err) => {
                        self.mark_create_failed(&mut entry, &err).await;
                        return Err(err);
                    }
                }
            }
        }

        let mut runtime_config = config.clone();
        for secret in &config.secrets {
            runtime_config
                .env
                .insert(secret.env_var.clone(), secret.placeholder.clone());
        }

        let requires_network =
            !matches!(config.egress, EgressPolicy::Disabled) || !config.secrets.is_empty();
        let mut net_attachment: Option<NetworkAttachment> = None;
        if let Some(network) = &self.network {
            match network
                .attach(&config.id, &config.egress, &config.secrets)
                .await
            {
                Ok(Some(attachment)) => {
                    apply_network_attachment(&mut runtime_config, &attachment);
                    net_attachment = Some(attachment);
                }
                Ok(None) => {}
                Err(err) => {
                    self.mark_create_failed(&mut entry, &err).await;
                    return Err(err);
                }
            }
        } else if requires_network {
            let err = CoreError::Network(
                "egress allowlist or secret bindings require a configured NetworkDriver".into(),
            );
            self.mark_create_failed(&mut entry, &err).await;
            return Err(err);
        }

        let mut restore_memory: Option<MemoryRestoreSpec> = None;
        if let Some((snap_id, expected_digest)) = memory_restore_source {
            let Some(storage) = &self.storage else {
                let err =
                    CoreError::Storage("memory restore requires a configured StorageDriver".into());
                self.mark_create_failed(&mut entry, &err).await;
                return Err(err);
            };
            match storage
                .prepare_memory_restore(&snap_id, &config.id, &expected_digest)
                .await
            {
                Ok(Some(spec)) => restore_memory = Some(spec),
                Ok(None) => {
                    let err = CoreError::Storage(format!(
                        "memory snapshot '{snap_id}' files are missing on disk"
                    ));
                    self.mark_create_failed(&mut entry, &err).await;
                    return Err(err);
                }
                Err(err) => {
                    self.mark_create_failed(&mut entry, &err).await;
                    return Err(err);
                }
            }
        }

        let (ws_path, ws_ro) = match config.workspace_mount {
            WorkspaceMountMode::CowFork => (entry.record.workspace_fork_path.clone(), false),
            WorkspaceMountMode::ReadOnly => (config.workspace_path.clone(), true),
            WorkspaceMountMode::ExplicitReadWrite => (config.workspace_path.clone(), false),
        };
        let host_proxy_addr = net_attachment.as_ref().map(|a| {
            a.proxy_url
                .strip_prefix("http://")
                .unwrap_or(&a.proxy_url)
                .to_string()
        });
        runtime_config.launch_spec = Some(VmLaunchSpec {
            rootfs_path: entry.record.rootfs_path.clone(),
            workspace_path: ws_path,
            workspace_read_only: ws_ro,
            host_proxy_addr,
            ca_cert_path: net_attachment.and_then(|a| a.ca_cert_path),
            restore_memory,
            persistent_disk_path: self
                .storage
                .as_ref()
                .map(|storage| storage.persistent_disk_path(&config.id)),
            sandbox_dir: self
                .storage
                .as_ref()
                .map(|storage| storage.sandbox_dir(&config.id)),
        });

        let prepared_paths = StoragePaths {
            rootfs_path: entry.record.rootfs_path.clone(),
            workspace_path: entry.record.workspace_path.clone(),
            workspace_fork_path: entry.record.workspace_fork_path.clone(),
        };
        let claimed = self
            .store
            .transition_if_version(
                &config.id,
                entry.version,
                SandboxState::Creating,
                SandboxState::Starting,
                RowPatch {
                    storage: Some(prepared_paths),
                    ..RowPatch::default()
                },
                self.clock.now_ms(),
            )
            .await;
        entry = match claimed {
            Ok(Some(row)) => row,
            other => {
                // The reconciler or another request changed the row while storage was being
                // prepared. What was prepared is only ours to clean up if the row is gone.
                self.abandon_create(&config.id, None).await;
                return Err(match other {
                    Err(err) => err,
                    Ok(_) => CoreError::ConcurrentModification {
                        sandbox_id: config.id.clone(),
                    },
                });
            }
        };

        match self.driver.start(&runtime_config).await {
            Ok(handle) => {
                let started_now = self.clock.now_ms();
                let committed = self
                    .store
                    .transition_if_version(
                        &config.id,
                        entry.version,
                        SandboxState::Starting,
                        SandboxState::Running,
                        RowPatch {
                            runtime: RuntimePatch::Set(handle.clone()),
                            last_active_at_ms: Some(started_now),
                            ..RowPatch::default()
                        },
                        started_now,
                    )
                    .await;
                entry = match committed {
                    Ok(Some(row)) => row,
                    other => {
                        // A stop, the reconciler or a destroy won while the VM was booting: the
                        // VM this request booted must not keep running unrecorded.
                        self.abandon_create(&config.id, Some(&handle)).await;
                        return Err(match other {
                            Err(err) => err,
                            Ok(_) => CoreError::ConcurrentModification {
                                sandbox_id: config.id.clone(),
                            },
                        });
                    }
                };
                info!(sandbox_id = %entry.record.id, driver = %entry.record.driver, "sandbox started");
                let origin = match &entry.record.source {
                    SandboxSource::Image { reference } => format!("image {reference}"),
                    SandboxSource::Snapshot { snapshot_id } => {
                        format!("forked from snapshot {snapshot_id}")
                    }
                };
                self.emit(
                    &entry.record.owner_id,
                    EventKind::SandboxCreated,
                    entry.record.id.as_str(),
                    format!("{origin} on {}", entry.record.driver),
                )
                .await;
                Ok(entry.record)
            }
            Err(err) => {
                self.mark_create_failed(&mut entry, &err).await;
                Err(err)
            }
        }
    }

    /// Cleans up after a `create` whose versioned write lost (ADR 0013): stops the VM it booted,
    /// and detaches networking and deletes storage only when the row is gone. A row that still
    /// exists belongs to whichever operation changed it, together with its disk.
    async fn abandon_create(&self, id: &SandboxId, booted: Option<&VmHandle>) {
        if let Some(handle) = booted {
            let _ = self.driver.stop(handle).await;
        }
        if matches!(self.store.get(id).await, Ok(None)) {
            if let Some(network) = &self.network {
                let _ = network.detach(id).await;
            }
            let _ = self.release_storage(id).await;
        }
        warn!(sandbox_id = %id, "sandbox create abandoned: changed by another operation");
    }

    /// Stops every VM registered in the sandbox's directory (ADR 0014), including VMs no row or
    /// request records: one booted by an engine process that died, or one a failed `stop` lost.
    async fn stop_registered_vms(&self, id: &SandboxId) -> Result<(), CoreError> {
        if let Some(storage) = &self.storage {
            self.driver
                .stop_registered(&storage.sandbox_dir(id))
                .await?;
        }
        Ok(())
    }

    /// Deletes a sandbox's storage, first stopping every VM registered in it. The storage driver
    /// refuses to delete while a VM still holds the directory, so no disk is deleted under a VM.
    async fn release_storage(&self, id: &SandboxId) -> Result<(), CoreError> {
        if let Some(storage) = &self.storage {
            self.stop_registered_vms(id).await?;
            storage.cleanup_sandbox(id).await?;
        }
        Ok(())
    }

    /// Marks a failed `create` as `Failed` with a versioned write, then, only if that write won,
    /// detaches networking and deletes the sandbox's storage. Returns whether it won.
    async fn mark_create_failed(&self, entry: &mut StoredSandbox, cause: &CoreError) -> bool {
        let failed = self
            .store
            .transition_if_version(
                &entry.record.id,
                entry.version,
                entry.record.state,
                SandboxState::Failed,
                RowPatch {
                    runtime: RuntimePatch::Clear,
                    storage: Some(StoragePaths {
                        rootfs_path: None,
                        workspace_path: entry.record.workspace_path.clone(),
                        workspace_fork_path: None,
                    }),
                    ..RowPatch::default()
                },
                self.clock.now_ms(),
            )
            .await;
        let Ok(Some(row)) = failed else {
            warn!(sandbox_id = %entry.record.id, error = %cause, "sandbox create failed after another operation changed it");
            return false;
        };
        *entry = row;
        if let Some(network) = &self.network {
            let _ = network.detach(&entry.record.id).await;
        }
        if let Err(err) = self.release_storage(&entry.record.id).await {
            warn!(sandbox_id = %entry.record.id, error = %err, "failed releasing storage of failed create");
        }
        warn!(sandbox_id = %entry.record.id, error = %cause, "sandbox create failed");
        // A missing image is a caller error fixed by pulling, and its record is removed right
        // after this call, so it is not an alert-worthy event about a sandbox that will not exist.
        if !matches!(cause, CoreError::ImageNotFound(_)) {
            self.emit(
                &entry.record.owner_id,
                EventKind::SandboxFailed,
                entry.record.id.as_str(),
                format!("create failed: {}", failure_class(cause)),
            )
            .await;
        }
        true
    }

    /// Lightweight checkout probe used by `WarmPool`: verifies the sandbox is `Running`,
    /// unexpired, and alive (`VmDriver::is_alive`), then refreshes `last_active_at_ms`.
    pub async fn checkout_warm_sandbox(
        &self,
        id: &SandboxId,
        owner: &OwnerId,
    ) -> Result<Option<SandboxRecord>, CoreError> {
        let entry = match self.load_owned(id, Some(owner)).await {
            Ok(entry) => entry,
            Err(CoreError::SandboxNotFound(_)) => return Ok(None),
            Err(err) => return Err(err),
        };
        if entry.record.state != SandboxState::Running {
            return Ok(None);
        }
        let now = self.clock.now_ms();
        if entry.record.is_expired(now) {
            return Ok(None);
        }
        let alive = match &entry.handle {
            Some(handle) => self.driver.is_alive(handle).await.unwrap_or(false),
            None => false,
        };
        if !alive {
            return Ok(None);
        }
        if !self.store.touch_last_active(id, now).await? {
            return Ok(None);
        }
        let mut updated = entry.record;
        updated.last_active_at_ms = updated.last_active_at_ms.max(now);
        Ok(Some(updated))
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

    /// Read-only monitoring view: each sandbox record with its persisted resource limits (when
    /// known). Never mutates state, so it is safe to poll from a dashboard.
    pub async fn list_overview(
        &self,
        owner: Option<&OwnerId>,
    ) -> Result<Vec<SandboxOverview>, CoreError> {
        let entries = self.store.list(owner).await?;
        Ok(entries
            .into_iter()
            .map(|e| SandboxOverview {
                limits: e.config.map(|c| c.limits),
                record: e.record,
            })
            .collect())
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
        let _ = self
            .store
            .touch_last_active(id, self.clock.now_ms())
            .await?;
        Ok(outcome)
    }

    pub async fn exec_stream(
        &self,
        id: &SandboxId,
        owner: Option<&OwnerId>,
        mut req: ExecRequest,
        on_chunk: ExecChunkSink,
    ) -> Result<ExecResult, CoreError> {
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

        let result = self.driver.exec_stream(handle, &req, on_chunk).await?;
        let _ = self
            .store
            .touch_last_active(id, self.clock.now_ms())
            .await?;
        Ok(result)
    }

    pub async fn open_pty(
        &self,
        id: &SandboxId,
        owner: Option<&OwnerId>,
        req: PtyOpenRequest,
    ) -> Result<PtySession, CoreError> {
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

        let normalized = req.normalized();
        validate_pty_request(&normalized)?;
        let session = self.driver.open_pty(handle, &normalized).await?;
        let _ = self
            .store
            .touch_last_active(id, self.clock.now_ms())
            .await?;
        Ok(session)
    }

    /// Captures an instant CoW disk snapshot of a `Running` (flushing guest buffers via `sync_fs`)
    /// or `Stopped` sandbox, recording parent-child lineage in `SnapshotStore`.
    pub async fn snapshot(
        &self,
        sandbox_id: &SandboxId,
        snapshot_id: SnapshotId,
        owner: Option<&OwnerId>,
    ) -> Result<Snapshot, CoreError> {
        self.snapshot_with_options(sandbox_id, snapshot_id, owner, SnapshotOptions::default())
            .await
    }

    /// Captures either a Tier 1 CoW disk snapshot or a Tier 3 live memory-state + disk snapshot
    /// (`options.include_memory = true`, capability-gated by `VmDriver::capabilities().live_memory_snapshot`).
    pub async fn snapshot_with_options(
        &self,
        sandbox_id: &SandboxId,
        snapshot_id: SnapshotId,
        owner: Option<&OwnerId>,
        options: SnapshotOptions,
    ) -> Result<Snapshot, CoreError> {
        let storage = self.require_storage()?;
        if options.include_memory && !self.driver.capabilities().live_memory_snapshot {
            return Err(CoreError::UnsupportedCapability(
                "active VMM driver does not support live memory-state snapshots",
            ));
        }

        let entry = self.load_owned(sandbox_id, owner).await?;

        if self.snapshots.get_snapshot(&snapshot_id).await?.is_some() {
            return Err(CoreError::SnapshotAlreadyExists(snapshot_id));
        }

        if options.include_memory && entry.record.state != SandboxState::Running {
            return Err(CoreError::UnexpectedState {
                sandbox_id: sandbox_id.clone(),
                state: entry.record.state,
                expected: "running (required for live memory snapshot)",
            });
        }

        // The row this snapshot claimed (`Running -> Snapshotting`); `None` for a stopped sandbox.
        let claimed = match entry.record.state {
            SandboxState::Running => {
                let claimed = self
                    .store
                    .transition_if_state(
                        sandbox_id,
                        SandboxState::Running,
                        SandboxState::Snapshotting,
                        self.clock.now_ms(),
                        false,
                    )
                    .await?;
                let Some(claimed) = claimed else {
                    return Err(CoreError::UnexpectedState {
                        sandbox_id: sandbox_id.clone(),
                        state: entry.record.state,
                        expected: "running (unchanged for snapshotting)",
                    });
                };
                Some(claimed)
            }
            SandboxState::Stopped => None,
            other => {
                return Err(CoreError::UnexpectedState {
                    sandbox_id: sandbox_id.clone(),
                    state: other,
                    expected: "running or stopped",
                });
            }
        };

        let handle = claimed.as_ref().and_then(|row| row.handle.clone());
        let result = async {
            if let Some(handle) = &handle {
                self.driver.sync_fs(handle).await?;
            }

            let staged_memory = if options.include_memory {
                let handle = handle.as_ref().ok_or_else(|| {
                    CoreError::Driver(format!(
                        "running sandbox '{sandbox_id}' is missing a VM handle"
                    ))
                })?;
                let (state_stage, mem_stage, disk_stage) = storage
                    .prepare_memory_snapshot_staging(&snapshot_id)
                    .await?;
                if let Err(err) = self
                    .driver
                    .snapshot_memory(handle, &state_stage, &mem_stage, Some(&disk_stage))
                    .await
                {
                    let _ = storage.cleanup_memory_staging(&state_stage).await;
                    return Err(err);
                }
                Some((state_stage, mem_stage))
            } else {
                None
            };

            let disk_outcome = match storage.snapshot_disk(sandbox_id, &snapshot_id).await {
                Ok(out) => out,
                Err(err) => {
                    if let Some((state_stage, _)) = &staged_memory {
                        let _ = storage.cleanup_memory_staging(state_stage).await;
                    }
                    return Err(err);
                }
            };

            let memory_ref = if let Some((state_stage, mem_stage)) = staged_memory {
                match storage
                    .commit_memory_snapshot(&snapshot_id, &state_stage, &mem_stage)
                    .await
                {
                    Ok(mem_ref) => Some(mem_ref),
                    Err(err) => {
                        let _ = storage.cleanup_memory_staging(&state_stage).await;
                        let _ = storage.delete_snapshot(&snapshot_id).await;
                        return Err(err);
                    }
                }
            } else {
                None
            };

            let snapshot = Snapshot {
                id: snapshot_id.clone(),
                workspace_id: entry.record.workspace_id.clone(),
                owner_id: entry.record.owner_id.clone(),
                parent: entry.record.parent_snapshot.clone(),
                disk: disk_outcome.rootfs,
                workspace_disk: disk_outcome.workspace,
                memory: memory_ref,
                backend_abi: self.driver.backend_abi(),
                created_at_ms: self.clock.now_ms(),
            };
            if let Err(err) = self.snapshots.insert_snapshot(snapshot.clone()).await {
                let _ = storage.delete_snapshot(&snapshot_id).await;
                return Err(err);
            }
            Ok(snapshot)
        }
        .await;

        if let Some(claimed) = &claimed {
            // Hand the sandbox back only if nothing (the reconciler, on a dead or stuck VM) moved
            // it since the claim.
            let _ = self
                .store
                .transition_if_version(
                    sandbox_id,
                    claimed.version,
                    SandboxState::Snapshotting,
                    SandboxState::Running,
                    RowPatch::default(),
                    self.clock.now_ms(),
                )
                .await;
        }

        if let Ok(ref snap) = result {
            self.emit(
                &snap.owner_id,
                EventKind::SnapshotCreated,
                snap.id.as_str(),
                format!(
                    "from {sandbox_id}, {}",
                    if snap.memory.is_some() {
                        "disk + memory"
                    } else {
                        "disk"
                    }
                ),
            )
            .await;
            info!(
                sandbox_id = %sandbox_id,
                snapshot_id = %snap.id,
                include_memory = snap.memory.is_some(),
                "snapshot created"
            );
        }
        result
    }

    /// Forks a new sandbox from an existing immutable snapshot via CoW cloning
    /// (and Tier 3 live memory restore when the snapshot includes memory and the active VMM ABI matches).
    pub async fn fork(
        &self,
        snapshot_id: &SnapshotId,
        owner: Option<&OwnerId>,
        config: SandboxConfig,
    ) -> Result<SandboxRecord, CoreError> {
        self.fork_with_options(snapshot_id, owner, config, ForkOptions::default())
            .await
    }

    pub async fn fork_with_options(
        &self,
        snapshot_id: &SnapshotId,
        owner: Option<&OwnerId>,
        mut config: SandboxConfig,
        options: ForkOptions,
    ) -> Result<SandboxRecord, CoreError> {
        let snap = self
            .snapshots
            .get_snapshot(snapshot_id)
            .await?
            .ok_or_else(|| CoreError::SnapshotNotFound(snapshot_id.clone()))?;
        if let Some(expected) = owner {
            if &snap.owner_id != expected {
                return Err(CoreError::SnapshotOwnerMismatch {
                    snapshot_id: snapshot_id.clone(),
                    expected: expected.clone(),
                    actual: snap.owner_id,
                });
            }
            if expected != &config.owner_id {
                return Err(CoreError::InvalidConfig(
                    "fork config.owner_id must match caller owner",
                ));
            }
        }

        let memory_restore_source = if let Some(mem_ref) = &snap.memory {
            let driver_abi = self.driver.backend_abi();
            if self.driver.capabilities().live_memory_snapshot && driver_abi == snap.backend_abi {
                Some((snapshot_id.clone(), mem_ref.digest.clone()))
            } else if options.require_memory {
                return Err(CoreError::UnsupportedCapability(
                    "active VMM driver or ABI cannot restore this live memory snapshot",
                ));
            } else {
                warn!(
                    snapshot_id = %snapshot_id,
                    snapshot_abi = ?snap.backend_abi,
                    driver_abi = ?driver_abi,
                    "falling back to Tier 1 CoW disk boot because driver/ABI cannot restore live memory"
                );
                None
            }
        } else if options.require_memory {
            return Err(CoreError::InvalidConfig(
                "snapshot does not include live memory state",
            ));
        } else {
            None
        };

        config.source = SandboxSource::Snapshot {
            snapshot_id: snapshot_id.clone(),
        };
        config.workspace_id = snap.workspace_id;
        config.workspace_mount = WorkspaceMountMode::CowFork;
        self.create_internal(config, memory_restore_source).await
    }

    pub async fn get_snapshot(
        &self,
        id: &SnapshotId,
        owner: Option<&OwnerId>,
    ) -> Result<Snapshot, CoreError> {
        let snap = self
            .snapshots
            .get_snapshot(id)
            .await?
            .ok_or_else(|| CoreError::SnapshotNotFound(id.clone()))?;
        if let Some(expected) = owner {
            if &snap.owner_id != expected {
                return Err(CoreError::SnapshotOwnerMismatch {
                    snapshot_id: id.clone(),
                    expected: expected.clone(),
                    actual: snap.owner_id,
                });
            }
        }
        Ok(snap)
    }

    pub async fn list_snapshots(
        &self,
        owner: Option<&OwnerId>,
    ) -> Result<Vec<Snapshot>, CoreError> {
        self.snapshots.list_snapshots(owner).await
    }

    pub async fn delete_snapshot(
        &self,
        id: &SnapshotId,
        owner: Option<&OwnerId>,
    ) -> Result<(), CoreError> {
        let _ = self.get_snapshot(id, owner).await?;
        // Remove DB row first (atomically enforces SnapshotInUse for memory snapshots a live VM maps)
        // so a rejected deletion never removes on-disk snapshot files.
        let Some(removed) = self.snapshots.remove_snapshot(id).await? else {
            return Err(CoreError::SnapshotNotFound(id.clone()));
        };
        if let Some(storage) = &self.storage {
            storage.delete_snapshot(id).await?;
        }
        info!(snapshot_id = %id, "snapshot deleted");
        self.emit(
            &removed.owner_id,
            EventKind::SnapshotDeleted,
            id.as_str(),
            "deleted",
        )
        .await;
        Ok(())
    }

    pub async fn fs_read(
        &self,
        id: &SandboxId,
        owner: Option<&OwnerId>,
        rel_path: &str,
    ) -> Result<Vec<u8>, CoreError> {
        let storage = self.require_storage()?;
        let entry = self.load_owned(id, owner).await?;
        validate_workspace_fs_access(&entry.record)?;
        storage.fs_read(id, rel_path).await
    }

    pub async fn fs_write(
        &self,
        id: &SandboxId,
        owner: Option<&OwnerId>,
        rel_path: &str,
        data: &[u8],
    ) -> Result<usize, CoreError> {
        let storage = self.require_storage()?;
        let entry = self.load_owned(id, owner).await?;
        validate_workspace_fs_access(&entry.record)?;
        storage.fs_write(id, rel_path, data).await
    }

    pub async fn fs_list(
        &self,
        id: &SandboxId,
        owner: Option<&OwnerId>,
        rel_path: &str,
    ) -> Result<Vec<FsEntry>, CoreError> {
        let storage = self.require_storage()?;
        let entry = self.load_owned(id, owner).await?;
        validate_workspace_fs_access(&entry.record)?;
        storage.fs_list(id, rel_path).await
    }

    pub async fn diff(
        &self,
        id: &SandboxId,
        owner: Option<&OwnerId>,
    ) -> Result<WorkspaceDiff, CoreError> {
        let storage = self.require_storage()?;
        let entry = self.load_owned(id, owner).await?;
        let base_workspace = validate_diffable_workspace(&entry.record)?;
        storage.diff_workspace(id, base_workspace).await
    }

    pub async fn export(
        &self,
        id: &SandboxId,
        owner: Option<&OwnerId>,
        dest_dir: &str,
    ) -> Result<WorkspaceDiff, CoreError> {
        let storage = self.require_storage()?;
        let entry = self.load_owned(id, owner).await?;
        let base_workspace = validate_diffable_workspace(&entry.record)?;
        storage.export_workspace(id, base_workspace, dest_dir).await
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
        let (record, changed) = self.stop_inner(id, owner).await?;
        if changed {
            self.emit(
                &record.owner_id,
                EventKind::SandboxStopped,
                id.as_str(),
                "stopped on request",
            )
            .await;
        }
        Ok(record)
    }

    /// Stops a sandbox without logging a `SandboxStopped` event; returns whether it actually
    /// stopped (`false` when it already was). The reaper uses this so a reap is logged once, as
    /// `SandboxReaped`, rather than also as a user stop.
    async fn stop_inner(
        &self,
        id: &SandboxId,
        owner: Option<&OwnerId>,
    ) -> Result<(SandboxRecord, bool), CoreError> {
        let entry = self.load_owned(id, owner).await?;
        if entry.record.state == SandboxState::Stopped {
            return Ok((entry.record, false));
        }

        let Some(stopping) = self
            .store
            .transition_if_state(
                id,
                entry.record.state,
                SandboxState::Stopping,
                self.clock.now_ms(),
                false,
            )
            .await?
        else {
            let latest = self.load_owned(id, owner).await?;
            if latest.record.state == SandboxState::Stopped {
                return Ok((latest.record, false));
            }
            return Err(CoreError::UnexpectedState {
                sandbox_id: id.clone(),
                state: latest.record.state,
                expected: "running or starting",
            });
        };

        if let Some(handle) = &stopping.handle {
            if let Err(err) = self.driver.stop(handle).await {
                let failed = self
                    .store
                    .transition_if_version(
                        id,
                        stopping.version,
                        SandboxState::Stopping,
                        SandboxState::Failed,
                        RowPatch::clear_runtime(),
                        self.clock.now_ms(),
                    )
                    .await;
                if matches!(failed, Ok(Some(_))) {
                    if let Some(network) = &self.network {
                        let _ = network.detach(id).await;
                    }
                }
                warn!(sandbox_id = %id, error = %err, "sandbox stop failed");
                self.emit(
                    &entry.record.owner_id,
                    EventKind::SandboxFailed,
                    id.as_str(),
                    format!("stop failed: {}", failure_class(&err)),
                )
                .await;
                return Err(err);
            }
        }
        if let Some(network) = &self.network {
            let _ = network.detach(id).await;
        }

        let stopped = self
            .store
            .transition_if_version(
                id,
                stopping.version,
                SandboxState::Stopping,
                SandboxState::Stopped,
                RowPatch::clear_runtime(),
                self.clock.now_ms(),
            )
            .await?
            .ok_or_else(|| CoreError::ConcurrentModification {
                sandbox_id: id.clone(),
            })?;
        info!(sandbox_id = %stopped.record.id, "sandbox stopped");
        Ok((stopped.record, true))
    }

    /// Boots a `Stopped` sandbox from its preserved disk and workspace (`Stopped -> Starting ->
    /// Running`). Networking is re-attached from the persisted egress policy, and the sandbox gets
    /// a fresh TTL window and activity timestamp. Starting a `Running` sandbox is a no-op.
    ///
    /// Sandboxes created with secret bindings cannot be started: secret values live only in host
    /// memory and are dropped on stop (ADR 0006).
    pub async fn start(
        &self,
        id: &SandboxId,
        owner: Option<&OwnerId>,
    ) -> Result<SandboxRecord, CoreError> {
        let entry = self.load_owned(id, owner).await?;
        match entry.record.state {
            SandboxState::Running => return Ok(entry.record),
            SandboxState::Stopped => {}
            other => {
                return Err(CoreError::UnexpectedState {
                    sandbox_id: id.clone(),
                    state: other,
                    expected: "stopped",
                });
            }
        }
        let Some(stored) = entry.config.clone() else {
            return Err(CoreError::InvalidConfig(
                "sandbox predates restartable state; create a new sandbox",
            ));
        };
        if stored.had_secret_bindings {
            return Err(CoreError::InvalidConfig(
                "sandbox had secret bindings, which are not kept after stop; create a new sandbox",
            ));
        }

        let now = self.clock.now_ms();
        let Some(starting) = self
            .store
            .transition_if_state(
                id,
                SandboxState::Stopped,
                SandboxState::Starting,
                now,
                false,
            )
            .await?
        else {
            let latest = self.load_owned(id, owner).await?;
            if latest.record.state == SandboxState::Running {
                return Ok(latest.record);
            }
            return Err(CoreError::UnexpectedState {
                sandbox_id: id.clone(),
                state: latest.record.state,
                expected: "stopped",
            });
        };

        let record = starting.record.clone();
        let mut runtime_config = SandboxConfig {
            id: record.id.clone(),
            workspace_id: record.workspace_id.clone(),
            owner_id: record.owner_id.clone(),
            source: record.source.clone(),
            workspace_path: record.workspace_path.clone(),
            workspace_mount: record.workspace_mount,
            limits: stored.limits.clone(),
            egress: stored.egress.clone(),
            secrets: Vec::new(),
            env: stored.env.clone(),
            ttl_ms: stored.ttl_ms,
            idle_timeout_ms: record.idle_timeout_ms.unwrap_or(0),
            launch_spec: None,
        };

        let mut net_attachment: Option<NetworkAttachment> = None;
        if let Some(network) = &self.network {
            match network.attach(id, &stored.egress, &[]).await {
                Ok(Some(attachment)) => {
                    apply_network_attachment(&mut runtime_config, &attachment);
                    net_attachment = Some(attachment);
                }
                Ok(None) => {}
                Err(err) => {
                    self.fail_start(id, starting.version, &record.owner_id, &err)
                        .await;
                    return Err(err);
                }
            }
        } else if !matches!(stored.egress, EgressPolicy::Disabled) {
            let err =
                CoreError::Network("egress policy requires a configured NetworkDriver".into());
            self.fail_start(id, starting.version, &record.owner_id, &err)
                .await;
            return Err(err);
        }

        let (ws_path, ws_ro) = match record.workspace_mount {
            WorkspaceMountMode::CowFork => (record.workspace_fork_path.clone(), false),
            WorkspaceMountMode::ReadOnly => (record.workspace_path.clone(), true),
            WorkspaceMountMode::ExplicitReadWrite => (record.workspace_path.clone(), false),
        };
        let host_proxy_addr = net_attachment.as_ref().map(|a| {
            a.proxy_url
                .strip_prefix("http://")
                .unwrap_or(&a.proxy_url)
                .to_string()
        });
        runtime_config.launch_spec = Some(VmLaunchSpec {
            rootfs_path: record.rootfs_path.clone(),
            workspace_path: ws_path,
            workspace_read_only: ws_ro,
            host_proxy_addr,
            ca_cert_path: net_attachment.and_then(|a| a.ca_cert_path),
            restore_memory: None,
            persistent_disk_path: self
                .storage
                .as_ref()
                .map(|storage| storage.persistent_disk_path(id)),
            sandbox_dir: self.storage.as_ref().map(|storage| storage.sandbox_dir(id)),
        });

        match self.driver.start(&runtime_config).await {
            Ok(handle) => {
                let started_now = self.clock.now_ms();
                // Only finish if nothing else touched the row while the VM was booting; a stop,
                // destroy, or reaper transition during `Starting` must win, and then the VM we
                // just booted has to be torn down again. The version, not the state, decides:
                // a stop and another start in between leave the row `Starting` again.
                let committed = self
                    .store
                    .transition_if_version(
                        id,
                        starting.version,
                        SandboxState::Starting,
                        SandboxState::Running,
                        RowPatch {
                            runtime: RuntimePatch::Set(handle.clone()),
                            last_active_at_ms: Some(started_now),
                            ttl_ms: Some(
                                started_now
                                    .saturating_sub(record.created_at_ms)
                                    .saturating_add(stored.ttl_ms),
                            ),
                            ..RowPatch::default()
                        },
                        started_now,
                    )
                    .await;
                let running = match committed {
                    Ok(Some(row)) => row,
                    Ok(None) => {
                        let _ = self.driver.stop(&handle).await;
                        // Whoever changed the row now owns its networking, unless it is gone.
                        if matches!(self.store.get(id).await, Ok(None)) {
                            if let Some(network) = &self.network {
                                let _ = network.detach(id).await;
                            }
                        }
                        return Err(CoreError::ConcurrentModification {
                            sandbox_id: id.clone(),
                        });
                    }
                    Err(err) => {
                        let _ = self.driver.stop(&handle).await;
                        self.fail_start(id, starting.version, &record.owner_id, &err)
                            .await;
                        return Err(err);
                    }
                };
                info!(sandbox_id = %id, driver = %running.record.driver, "sandbox restarted");
                self.emit(
                    &running.record.owner_id,
                    EventKind::SandboxStarted,
                    id.as_str(),
                    format!("restarted on {}", running.record.driver),
                )
                .await;
                Ok(running.record)
            }
            Err(err) => {
                self.fail_start(id, starting.version, &record.owner_id, &err)
                    .await;
                Err(err)
            }
        }
    }

    /// Marks a failed `start` as `Failed` and detaches networking. Unlike `mark_create_failed` it
    /// keeps the sandbox's disk and workspace so nothing the user built is lost before `destroy`.
    async fn fail_start(&self, id: &SandboxId, version: u64, owner: &OwnerId, cause: &CoreError) {
        warn!(sandbox_id = %id, error = %cause, "sandbox start failed");
        let failed = self
            .store
            .transition_if_version(
                id,
                version,
                SandboxState::Starting,
                SandboxState::Failed,
                RowPatch::clear_runtime(),
                self.clock.now_ms(),
            )
            .await;
        if !matches!(failed, Ok(Some(_))) {
            // Another operation moved the sandbox on; its networking is now theirs.
            return;
        }
        if let Some(network) = &self.network {
            let _ = network.detach(id).await;
        }
        self.emit(
            owner,
            EventKind::SandboxFailed,
            id.as_str(),
            format!("start failed: {}", failure_class(cause)),
        )
        .await;
    }

    /// Extends or edits a sandbox's lease: a new TTL measured from now, a new idle timeout (or
    /// `None` to disable idle reaping for externally managed sandboxes), and/or a heartbeat.
    /// The reaper (`reconcile`) reads the persisted deadlines, so changes take effect immediately.
    pub async fn update_lease(
        &self,
        id: &SandboxId,
        owner: Option<&OwnerId>,
        update: LeaseUpdate,
    ) -> Result<SandboxRecord, CoreError> {
        if update.ttl_ms.is_none() && update.idle_timeout_ms.is_none() && !update.touch {
            return Err(CoreError::InvalidConfig(
                "lease update must set ttl_ms, idle_timeout_ms, or touch",
            ));
        }
        if update.ttl_ms == Some(0) || update.idle_timeout_ms == Some(Some(0)) {
            return Err(CoreError::InvalidConfig(
                "ttl_ms and idle_timeout_ms must be greater than zero",
            ));
        }
        if update.ttl_ms.is_some_and(|ttl| ttl > MAX_LEASE_MS)
            || update
                .idle_timeout_ms
                .flatten()
                .is_some_and(|idle| idle > MAX_LEASE_MS)
        {
            return Err(CoreError::InvalidConfig(
                "ttl_ms and idle_timeout_ms must not exceed one year",
            ));
        }

        let entry = self.load_owned(id, owner).await?;
        let change = LeaseChange {
            ttl_from_now_ms: update.ttl_ms,
            idle_timeout_ms: update.idle_timeout_ms,
            touch: update.touch,
        };
        match self
            .store
            .update_lease(id, change, self.clock.now_ms())
            .await?
        {
            Some(updated) => {
                // A bare heartbeat would flood the log, so only real lease edits are recorded.
                if update.ttl_ms.is_some() || update.idle_timeout_ms.is_some() {
                    let mut parts = Vec::new();
                    if let Some(ttl) = update.ttl_ms {
                        parts.push(format!("ttl set to {}s from now", ttl / 1000));
                    }
                    match update.idle_timeout_ms {
                        Some(Some(idle)) => parts.push(format!("idle timeout {}s", idle / 1000)),
                        Some(None) => parts.push("idle reaping disabled".to_string()),
                        None => {}
                    }
                    self.emit(
                        &updated.record.owner_id,
                        EventKind::LeaseUpdated,
                        id.as_str(),
                        parts.join(", "),
                    )
                    .await;
                }
                Ok(updated.record)
            }
            None => {
                let latest = self.load_owned(id, owner).await.unwrap_or(entry);
                Err(CoreError::UnexpectedState {
                    sandbox_id: id.clone(),
                    state: latest.record.state,
                    expected: "starting, running or stopped",
                })
            }
        }
    }

    pub async fn destroy(
        &self,
        id: &SandboxId,
        owner: Option<&OwnerId>,
        force: bool,
    ) -> Result<(), CoreError> {
        let mut entry = self.load_owned(id, owner).await?;
        match entry.record.state {
            SandboxState::Running | SandboxState::Starting => {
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
            SandboxState::Stopped | SandboxState::Failed => {}
            other => {
                return Err(CoreError::UnexpectedState {
                    sandbox_id: id.clone(),
                    state: other,
                    expected: "stopped or failed",
                });
            }
        }

        let claimed = self
            .store
            .transition_if_state(
                id,
                entry.record.state,
                SandboxState::Destroyed,
                self.clock.now_ms(),
                true,
            )
            .await?;
        if claimed.is_none() {
            return Err(CoreError::UnexpectedState {
                sandbox_id: id.clone(),
                state: entry.record.state,
                expected: "unchanged stopped/failed state for atomic destroy",
            });
        }

        if let Some(network) = &self.network {
            let _ = network.detach(id).await;
        }
        // A failure here leaves the row `Destroyed`; the reconciler retries the cleanup.
        self.release_storage(id).await?;
        self.store.remove(id).await?;
        info!(sandbox_id = %id, "sandbox destroyed");
        self.emit(
            &entry.record.owner_id,
            EventKind::SandboxDestroyed,
            id.as_str(),
            "destroyed",
        )
        .await;
        Ok(())
    }

    /// Checks live VMs, TTL/idle deadlines, and stale transitional states
    /// (`Creating`/`Starting`/`Stopping`/`Snapshotting`), reconciling crashed/expired sandboxes
    /// and cleaning up leaked Unix control sockets (ADR 0005).
    pub async fn reconcile(&self, owner: Option<&OwnerId>) -> Result<ReconcileReport, CoreError> {
        let now = self.clock.now_ms();
        let entries = self.store.list(owner).await?;
        let mut report = ReconcileReport::default();

        for entry in entries {
            match entry.record.state {
                SandboxState::Running => {
                    let alive = match &entry.handle {
                        Some(handle) => self.driver.is_alive(handle).await.unwrap_or(false),
                        None => false,
                    };

                    if !alive {
                        // Versioned: if the sandbox was stopped and restarted since it was
                        // listed, the dead handle is the old VM's and the new one is healthy.
                        if self
                            .store
                            .transition_if_version(
                                &entry.record.id,
                                entry.version,
                                SandboxState::Running,
                                SandboxState::Failed,
                                RowPatch::clear_runtime(),
                                now,
                            )
                            .await?
                            .is_some()
                        {
                            // The listed handle is dead, but a VM may still hold the directory
                            // (its shim lost its socket, or it was never recorded).
                            let _ = self.stop_registered_vms(&entry.record.id).await;
                            if let Some(network) = &self.network {
                                let _ = network.detach(&entry.record.id).await;
                            }
                            unlink_stale_socket(entry.record.control_socket.as_deref()).await;
                            warn!(sandbox_id = %entry.record.id, "reconciler detected dead sandbox");
                            self.emit(
                                &entry.record.owner_id,
                                EventKind::SandboxFailed,
                                entry.record.id.as_str(),
                                "VM process is no longer running",
                            )
                            .await;
                            report.marked_failed.push(entry.record.id);
                        }
                        continue;
                    }

                    if entry.record.is_expired(now) {
                        warn!(sandbox_id = %entry.record.id, "reconciler reaping expired sandbox");
                        let id = entry.record.id.clone();
                        let reason = if now
                            >= entry
                                .record
                                .created_at_ms
                                .saturating_add(entry.record.ttl_ms)
                        {
                            "ttl expired".to_string()
                        } else {
                            format!(
                                "idle for {}s",
                                now.saturating_sub(entry.record.last_active_at_ms) / 1000
                            )
                        };
                        if let Ok((_, changed)) = self.stop_inner(&id, owner).await {
                            // When a user's stop won the race it already logged `sandbox_stopped`;
                            // logging a reap too would describe one stop twice.
                            if changed {
                                self.emit(
                                    &entry.record.owner_id,
                                    EventKind::SandboxReaped,
                                    id.as_str(),
                                    reason,
                                )
                                .await;
                            }
                            report.reaped_expired.push(id);
                        }
                    }
                }
                SandboxState::Creating
                | SandboxState::Starting
                | SandboxState::Stopping
                | SandboxState::Snapshotting => {
                    let dead_snapshotting = if entry.record.state == SandboxState::Snapshotting {
                        match &entry.handle {
                            Some(handle) => !self.driver.is_alive(handle).await.unwrap_or(false),
                            None => true,
                        }
                    } else {
                        false
                    };
                    let stale_deadline = entry
                        .state_updated_at_ms
                        .saturating_add(STALE_TRANSITION_MS);

                    if dead_snapshotting || now >= stale_deadline {
                        // Act only once the versioned write wins: the listed handle may belong
                        // to a VM the row no longer refers to (ADR 0013).
                        if self
                            .store
                            .transition_if_version(
                                &entry.record.id,
                                entry.version,
                                entry.record.state,
                                SandboxState::Failed,
                                RowPatch::clear_runtime(),
                                now,
                            )
                            .await?
                            .is_some()
                        {
                            if let Some(handle) = &entry.handle {
                                let _ = self.driver.stop(handle).await;
                            }
                            // Also the VM of a request that booted it but never recorded it,
                            // e.g. because its engine process died (ADR 0014).
                            let _ = self.stop_registered_vms(&entry.record.id).await;
                            if let Some(network) = &self.network {
                                let _ = network.detach(&entry.record.id).await;
                            }
                            unlink_stale_socket(entry.record.control_socket.as_deref()).await;
                            warn!(
                                sandbox_id = %entry.record.id,
                                stuck_state = %entry.record.state,
                                "reconciler recovered stuck transitional sandbox"
                            );
                            self.emit(
                                &entry.record.owner_id,
                                EventKind::SandboxFailed,
                                entry.record.id.as_str(),
                                format!("stuck in {}", entry.record.state),
                            )
                            .await;
                            report.marked_failed.push(entry.record.id);
                        }
                    }
                }
                SandboxState::Destroyed => {
                    // `destroy` claimed the row but could not finish deleting its storage (a VM
                    // would not stop, or the filesystem failed). Retry once the claim is stale,
                    // so a `destroy` still in progress is left alone.
                    let stale_deadline = entry
                        .state_updated_at_ms
                        .saturating_add(STALE_TRANSITION_MS);
                    if now >= stale_deadline {
                        match self.release_storage(&entry.record.id).await {
                            Ok(()) => {
                                let _ = self.store.remove(&entry.record.id).await;
                                info!(sandbox_id = %entry.record.id, "reconciler finished an interrupted destroy");
                            }
                            Err(err) => {
                                warn!(sandbox_id = %entry.record.id, error = %err, "reconciler could not finish destroy");
                            }
                        }
                    }
                }
                _ => {}
            }
        }

        Ok(report)
    }

    fn require_storage(&self) -> Result<&Arc<dyn StorageDriver>, CoreError> {
        self.storage
            .as_ref()
            .ok_or_else(|| CoreError::Storage("no StorageDriver configured on FleetEngine".into()))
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

/// Coarse, path-free failure label for activity events. The full error (which can embed host
/// paths or text supplied by the shim) goes to `tracing` only, because events are stored durably
/// and shown to other owners (ADR 0012).
fn failure_class(err: &CoreError) -> &'static str {
    match err {
        CoreError::ImageNotFound(_) => "image not found",
        CoreError::Network(_) => "network setup failed",
        CoreError::Storage(_) => "storage error",
        CoreError::Driver(_) => "VM driver error",
        CoreError::UnsupportedCapability(_) => "unsupported capability",
        CoreError::InvalidConfig(_) => "invalid configuration",
        _ => "internal error",
    }
}

fn validate_pty_request(req: &PtyOpenRequest) -> Result<(), CoreError> {
    for arg in &req.command {
        if arg.is_empty() || arg.contains('\0') {
            return Err(CoreError::InvalidConfig(
                "pty command arguments must be non-empty without NUL bytes",
            ));
        }
    }
    if let Some(cwd) = &req.cwd {
        if cwd.is_empty() || cwd.contains('\0') {
            return Err(CoreError::InvalidConfig(
                "pty cwd must be non-empty without NUL bytes",
            ));
        }
    }
    if let Some(term) = &req.term {
        if term.is_empty() || term.contains('\0') || term.chars().any(char::is_control) {
            return Err(CoreError::InvalidConfig(
                "pty term must be non-empty without control characters",
            ));
        }
    }
    for (key, value) in &req.env {
        if key.is_empty() || key.contains('=') || key.contains('\0') {
            return Err(CoreError::InvalidConfig(
                "pty env key must be non-empty without '=' or NUL",
            ));
        }
        if value.contains('\0') {
            return Err(CoreError::InvalidConfig(
                "pty env value must not contain NUL",
            ));
        }
        if RESERVED_NET_ENV
            .iter()
            .any(|reserved| key.eq_ignore_ascii_case(reserved))
        {
            return Err(CoreError::InvalidConfig(
                "pty env must not override host-managed proxy or CA variables",
            ));
        }
    }
    Ok(())
}

fn apply_network_attachment(config: &mut SandboxConfig, attachment: &NetworkAttachment) {
    config
        .env
        .insert("HTTP_PROXY".into(), attachment.proxy_url.clone());
    config
        .env
        .insert("http_proxy".into(), attachment.proxy_url.clone());
    config
        .env
        .insert("HTTPS_PROXY".into(), attachment.proxy_url.clone());
    config
        .env
        .insert("https_proxy".into(), attachment.proxy_url.clone());
    config
        .env
        .insert("NO_PROXY".into(), "localhost,127.0.0.1".into());
    config
        .env
        .insert("no_proxy".into(), "localhost,127.0.0.1".into());
    if let Some(ca_path) = &attachment.ca_cert_path {
        config.env.insert("SSL_CERT_FILE".into(), ca_path.clone());
        config
            .env
            .insert("NODE_EXTRA_CA_CERTS".into(), ca_path.clone());
        config
            .env
            .insert("CARGO_HTTP_CAINFO".into(), ca_path.clone());
        config
            .env
            .insert("REQUESTS_CA_BUNDLE".into(), ca_path.clone());
        config.env.insert("CURL_CA_BUNDLE".into(), ca_path.clone());
    }
}

async fn unlink_stale_socket(path: Option<&str>) {
    if let Some(sock) = path {
        let sock_path = std::path::Path::new(sock);
        let _ = tokio::fs::remove_file(sock_path).await;
        // Also remove any sibling libkrun/firecracker API/vsock/proxy/log files and per-VM `.d` workdir left behind on a crash.
        for ext in ["fc", "vs", "px", "log"] {
            let mut sibling = sock_path.to_path_buf();
            sibling.set_extension(ext);
            if sibling != sock_path {
                let _ = tokio::fs::remove_file(sibling).await;
            }
        }
        let mut workdir = sock_path.to_path_buf();
        workdir.set_extension("d");
        if workdir != sock_path {
            let _ = tokio::fs::remove_dir_all(workdir).await;
        }
    }
}

fn validate_workspace_fs_access(record: &SandboxRecord) -> Result<(), CoreError> {
    if !matches!(record.state, SandboxState::Running | SandboxState::Stopped) {
        return Err(CoreError::UnexpectedState {
            sandbox_id: record.id.clone(),
            state: record.state,
            expected: "running or stopped",
        });
    }
    if record.workspace_mount != WorkspaceMountMode::CowFork || record.workspace_fork_path.is_none()
    {
        return Err(CoreError::InvalidConfig(
            "workspace fs operations require a sandbox with an isolated CoW workspace fork",
        ));
    }
    Ok(())
}

fn validate_diffable_workspace(record: &SandboxRecord) -> Result<&str, CoreError> {
    validate_workspace_fs_access(record)?;
    record
        .workspace_path
        .as_deref()
        .ok_or(CoreError::InvalidConfig(
            "sandbox was created without a workspace_path",
        ))
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicU64, Ordering};

    use async_trait::async_trait;
    use fleet_core::{DiffEntry, DiffKind, SandboxSource, VmHandle};
    use fleet_proto::{ExecOutputChunk, WorkspaceId};
    use fleet_storage::LocalStorageDriver;
    use fleet_vmm::MockVmDriver;
    use tokio::sync::Notify;

    use super::*;
    use crate::{FixedClock, SqliteSandboxStore};

    struct TempDir(PathBuf);
    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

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

        let collected = Arc::new(Mutex::new(Vec::<ExecOutputChunk>::new()));
        let collected_clone = Arc::clone(&collected);
        let res = engine
            .exec_stream(
                &record.id,
                Some(&owner),
                ExecRequest::new(vec!["echo".into(), "streamed".into()]),
                Arc::new(move |chunk| {
                    if let Ok(mut guard) = collected_clone.lock() {
                        guard.push(chunk);
                    }
                }),
            )
            .await?;
        assert_eq!(res.exit_code, 0);
        assert_eq!(
            collected
                .lock()
                .map(|g| g.iter().flat_map(|c| c.data.clone()).collect::<Vec<_>>())
                .unwrap_or_default(),
            b"streamed\n"
        );

        engine.sync_fs(&record.id, Some(&owner)).await?;
        assert_eq!(driver.sync_count(&record.id).await, 1);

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
    async fn snapshot_fork_lineage_diff_in_use_and_owner_scoping()
    -> Result<(), Box<dyn std::error::Error>> {
        let tmp =
            TempDir(std::env::temp_dir().join(format!("fleet-snap-eng-{}", uuid::Uuid::new_v4())));
        let base_ws = tmp.0.join("repo");
        std::fs::create_dir_all(&base_ws)?;
        std::fs::write(base_ws.join("seed.txt"), b"seed\n")?;

        let storage = Arc::new(LocalStorageDriver::open(tmp.0.join("store"))?);
        storage.install_empty_image("ghcr.io/fleet/dev:latest")?;
        let store = Arc::new(SqliteSandboxStore::open(tmp.0.join("state.db"))?);
        let driver = Arc::new(MockVmDriver::new());
        let engine =
            FleetEngine::with_storage(driver.clone(), store, storage, Arc::new(SystemClock));

        let alice = OwnerId::new("alice")?;
        let bob = OwnerId::new("bob")?;
        let mut cfg = test_config("sbx_origin", "alice")?;
        cfg.workspace_path = Some(base_ws.to_string_lossy().into_owned());
        let origin = engine.create(cfg).await?;

        engine
            .fs_write(&origin.id, Some(&alice), "notes/plan.md", b"v1")
            .await?;
        assert!(matches!(
            engine
                .fs_read(&origin.id, Some(&bob), "notes/plan.md")
                .await,
            Err(CoreError::OwnerMismatch { .. })
        ));
        assert_eq!(
            engine
                .fs_read(&origin.id, Some(&alice), "notes/plan.md")
                .await?,
            b"v1"
        );

        let snap1_id = SnapshotId::new("snap_base")?;
        let snap1 = engine
            .snapshot(&origin.id, snap1_id.clone(), Some(&alice))
            .await?;
        assert_eq!(snap1.parent, None);
        assert!(snap1.workspace_disk.is_some());
        assert_eq!(driver.sync_count(&origin.id).await, 1);

        // Duplicate snapshot ID returns SnapshotAlreadyExists.
        assert!(matches!(
            engine
                .snapshot(&origin.id, snap1_id.clone(), Some(&alice))
                .await,
            Err(CoreError::SnapshotAlreadyExists(_))
        ));

        // Owner scoping blocks Bob from forking or deleting Alice's snapshot.
        assert!(matches!(
            engine
                .fork(&snap1_id, Some(&bob), test_config("sbx_bob_fork", "bob")?)
                .await,
            Err(CoreError::SnapshotOwnerMismatch { .. })
        ));
        assert!(matches!(
            engine.delete_snapshot(&snap1_id, Some(&bob)).await,
            Err(CoreError::SnapshotOwnerMismatch { .. })
        ));

        // Fork two independent sandboxes from snap_base.
        let fork_a = engine
            .fork(&snap1_id, Some(&alice), test_config("sbx_fork_a", "alice")?)
            .await?;
        let fork_b = engine
            .fork(&snap1_id, Some(&alice), test_config("sbx_fork_b", "alice")?)
            .await?;
        assert_eq!(fork_a.parent_snapshot, Some(snap1_id.clone()));

        // Mutating fork_a is isolated from fork_b AND diffable against snap_base!
        engine
            .fs_write(&fork_a.id, Some(&alice), "notes/plan.md", b"branch-a")
            .await?;
        assert_eq!(
            engine
                .fs_read(&fork_b.id, Some(&alice), "notes/plan.md")
                .await?,
            b"v1"
        );
        let fork_diff = engine.diff(&fork_a.id, Some(&alice)).await?;
        assert_eq!(
            fork_diff.entries,
            vec![DiffEntry {
                path: "notes/plan.md".into(),
                kind: DiffKind::Modified,
            }]
        );

        // Snapshotting fork_a records snap_base as its parent.
        let snap2_id = SnapshotId::new("snap_child")?;
        let snap2 = engine
            .snapshot(&fork_a.id, snap2_id.clone(), Some(&alice))
            .await?;
        assert_eq!(snap2.parent, Some(snap1_id.clone()));

        // A disk snapshot is an independent copy: deleting it succeeds even while running forks
        // and a child snapshot reference it, and they only lose the lineage link.
        engine.delete_snapshot(&snap1_id, Some(&alice)).await?;
        let orphaned_child = engine.get_snapshot(&snap2_id, Some(&alice)).await?;
        assert_eq!(orphaned_child.parent, None);
        let still_running = engine.get(&fork_a.id, Some(&alice)).await?;
        assert_eq!(still_running.state, SandboxState::Running);
        assert_eq!(still_running.parent_snapshot, None);

        // The fork keeps its own copy of the base workspace, so diff and export still work and
        // report the same change after the snapshot directory is gone.
        let diff_after_delete = engine.diff(&fork_a.id, Some(&alice)).await?;
        assert_eq!(diff_after_delete.entries, fork_diff.entries);
        let export_dir = tmp.0.join("export-after-delete");
        engine
            .export(&fork_a.id, Some(&alice), &export_dir.to_string_lossy())
            .await?;
        assert_eq!(
            std::fs::read(export_dir.join("notes/plan.md"))?,
            b"branch-a"
        );

        engine.destroy(&fork_a.id, Some(&alice), true).await?;
        engine.destroy(&fork_b.id, Some(&alice), true).await?;
        engine.delete_snapshot(&snap2_id, Some(&alice)).await?;
        assert!(engine.list_snapshots(Some(&alice)).await?.is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn storage_backed_engine_forks_diffs_exports_and_cleans_up()
    -> Result<(), Box<dyn std::error::Error>> {
        let tmp =
            TempDir(std::env::temp_dir().join(format!("fleet-eng-ws-{}", uuid::Uuid::new_v4())));
        let base_ws = tmp.0.join("repo");
        let export_dir = tmp.0.join("exported");
        std::fs::create_dir_all(&base_ws)?;
        std::fs::write(base_ws.join("main.rs"), b"fn main() {}\n")?;

        let storage = Arc::new(LocalStorageDriver::open(tmp.0.join("store"))?);
        storage.install_empty_image("ghcr.io/fleet/dev:latest")?;
        let store = Arc::new(SqliteSandboxStore::open(tmp.0.join("state.db"))?);
        let engine = FleetEngine::with_storage(
            Arc::new(MockVmDriver::new()),
            store,
            storage,
            Arc::new(SystemClock),
        );

        let owner = OwnerId::new("alice")?;
        let mut cfg = test_config("sbx_ws", "alice")?;
        cfg.workspace_path = Some(base_ws.to_string_lossy().into_owned());

        let record = engine.create(cfg).await?;
        let fork_path = record
            .workspace_fork_path
            .as_deref()
            .ok_or("expected workspace_fork_path")?;
        let fork_dir = PathBuf::from(fork_path);
        assert!(fork_dir.join("main.rs").exists());

        std::fs::write(fork_dir.join("new.rs"), b"pub fn added() {}\n")?;
        assert!(!base_ws.join("new.rs").exists());

        let diff = engine.diff(&record.id, Some(&owner)).await?;
        assert_eq!(
            diff.entries,
            vec![DiffEntry {
                path: "new.rs".into(),
                kind: DiffKind::Added,
            }]
        );

        let exported = engine
            .export(&record.id, Some(&owner), &export_dir.to_string_lossy())
            .await?;
        assert_eq!(exported, diff);
        assert_eq!(
            std::fs::read(export_dir.join("new.rs"))?,
            b"pub fn added() {}\n"
        );

        let mut ro_cfg = test_config("sbx_ro", "alice")?;
        ro_cfg.workspace_path = Some(base_ws.to_string_lossy().into_owned());
        ro_cfg.workspace_mount = WorkspaceMountMode::ReadOnly;
        let ro_record = engine.create(ro_cfg).await?;
        assert!(ro_record.workspace_fork_path.is_none());
        assert!(matches!(
            engine.diff(&ro_record.id, Some(&owner)).await,
            Err(CoreError::InvalidConfig(_))
        ));

        engine.destroy(&record.id, Some(&owner), true).await?;
        assert!(!fork_dir.exists());
        engine.destroy(&ro_record.id, Some(&owner), true).await?;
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

            async fn exec_stream(
                &self,
                _handle: &VmHandle,
                _req: &ExecRequest,
                _on_chunk: ExecChunkSink,
            ) -> Result<ExecResult, CoreError> {
                Ok(ExecResult {
                    exit_code: 0,
                    duration_ms: 1,
                    timed_out: false,
                })
            }

            async fn open_pty(
                &self,
                _handle: &VmHandle,
                _req: &PtyOpenRequest,
            ) -> Result<PtySession, CoreError> {
                Err(CoreError::Driver(
                    "blocking test driver does not support PTY".into(),
                ))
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
    async fn start_resumes_a_stopped_sandbox_with_persisted_config_and_a_fresh_ttl()
    -> Result<(), CoreError> {
        let clock = Arc::new(FixedClock::new(1_000));
        let engine = FleetEngine::with_dependencies(
            Arc::new(MockVmDriver::new()),
            Arc::new(InMemorySandboxStore::new()),
            clock.clone(),
        );
        let alice = OwnerId::new("alice")?;
        let mut cfg = test_config("sbx_resume", "alice")?;
        cfg.ttl_ms = 10_000;
        cfg.env.insert("KEEP".into(), "me".into());
        engine.create(cfg).await?;

        // Starting a running sandbox is a no-op.
        let same = engine
            .start(&SandboxId::new("sbx_resume")?, Some(&alice))
            .await?;
        assert_eq!(same.state, SandboxState::Running);

        let id = SandboxId::new("sbx_resume")?;
        engine.stop(&id, Some(&alice)).await?;
        clock.advance_ms(60_000);

        // The TTL window has long passed, but start grants a fresh one and refreshes activity.
        let started = engine.start(&id, Some(&alice)).await?;
        assert_eq!(started.state, SandboxState::Running);
        assert_eq!(started.last_active_at_ms, 61_000);
        assert!(!started.is_expired(clock.now_ms() + 9_000));
        assert!(started.is_expired(clock.now_ms() + 10_000));
        assert!(started.driver.contains("mock"), "{}", started.driver);

        // The reaper must leave a just-started sandbox alone.
        let report = engine.reconcile(None).await?;
        assert!(report.reaped_expired.is_empty());

        // Other owners cannot start it; a running sandbox cannot be started from other states.
        let bob = OwnerId::new("bob")?;
        engine.stop(&id, Some(&alice)).await?;
        assert!(matches!(
            engine.start(&id, Some(&bob)).await,
            Err(CoreError::OwnerMismatch { .. })
        ));
        Ok(())
    }

    #[tokio::test]
    async fn list_overview_pairs_records_with_limits_and_never_mutates() -> Result<(), CoreError> {
        let clock = Arc::new(FixedClock::new(1_000));
        let engine = FleetEngine::with_dependencies(
            Arc::new(MockVmDriver::new()),
            Arc::new(InMemorySandboxStore::new()),
            clock.clone(),
        );
        let alice = OwnerId::new("alice")?;
        let mut cfg = test_config("sbx_view", "alice")?;
        cfg.limits.memory_mib = 768;
        engine.create(cfg).await?;
        test_config("sbx_other", "bob")
            .map(|c| engine.create(c))?
            .await?;

        // Polling must not count as activity or touch the lease.
        clock.advance_ms(5_000);
        let before = engine.list(None).await?;
        let overview = engine.list_overview(Some(&alice)).await?;
        let after = engine.list(None).await?;
        assert_eq!(before, after);

        assert_eq!(overview.len(), 1);
        assert_eq!(overview[0].record.id.as_str(), "sbx_view");
        assert_eq!(overview[0].limits.as_ref().map(|l| l.memory_mib), Some(768));
        assert_eq!(engine.list_overview(None).await?.len(), 2);
        Ok(())
    }

    #[tokio::test]
    async fn activity_log_records_lifecycle_once_per_action_and_scopes_by_owner()
    -> Result<(), CoreError> {
        let clock = Arc::new(FixedClock::new(1_000));
        let engine = FleetEngine::with_dependencies(
            Arc::new(MockVmDriver::new()),
            Arc::new(InMemorySandboxStore::new()),
            clock.clone(),
        );
        let alice = OwnerId::new("alice")?;
        let bob = OwnerId::new("bob")?;
        let mut cfg = test_config("sbx_log", "alice")?;
        cfg.ttl_ms = 30_000;
        engine.create(cfg).await?;
        engine.create(test_config("sbx_bob", "bob")?).await?;
        let id = SandboxId::new("sbx_log")?;

        // A bare heartbeat is not logged; a real lease edit is.
        engine
            .update_lease(
                &id,
                Some(&alice),
                LeaseUpdate {
                    touch: true,
                    ..LeaseUpdate::default()
                },
            )
            .await?;
        engine
            .update_lease(
                &id,
                Some(&alice),
                LeaseUpdate {
                    idle_timeout_ms: Some(None),
                    ..LeaseUpdate::default()
                },
            )
            .await?;

        engine.stop(&id, Some(&alice)).await?;
        // Stopping a stopped sandbox is a no-op and must not log again.
        engine.stop(&id, Some(&alice)).await?;
        engine.start(&id, Some(&alice)).await?;

        // The reaper logs one reap with its reason, not an extra user stop.
        clock.advance_ms(31_000);
        let report = engine.reconcile(Some(&alice)).await?;
        assert_eq!(report.reaped_expired, vec![id.clone()]);
        engine.destroy(&id, Some(&alice), false).await?;

        let kinds: Vec<EventKind> = engine
            .list_events(Some(&alice), None, 100)
            .await?
            .iter()
            .map(|e| e.kind)
            .collect();
        assert_eq!(
            kinds,
            vec![
                EventKind::SandboxCreated,
                EventKind::LeaseUpdated,
                EventKind::SandboxStopped,
                EventKind::SandboxStarted,
                EventKind::SandboxReaped,
                EventKind::SandboxDestroyed,
            ]
        );

        let all = engine.list_events(None, None, 100).await?;
        assert_eq!(all.len(), 7);
        assert!(all.windows(2).all(|w| w[0].id < w[1].id));
        let bob_events = engine.list_events(Some(&bob), None, 100).await?;
        assert_eq!(bob_events.len(), 1);
        assert_eq!(bob_events[0].subject, "sbx_bob");

        let reap = all
            .iter()
            .find(|e| e.kind == EventKind::SandboxReaped)
            .map(|e| e.message.as_str());
        assert_eq!(reap, Some("ttl expired"));

        // `after_id` returns only newer events; `limit` keeps the most recent ones.
        let cursor = all[all.len() - 3].id;
        assert_eq!(engine.list_events(None, Some(cursor), 100).await?.len(), 2);
        let tail = engine.list_events(None, None, 2).await?;
        assert_eq!(
            tail.last().map(|e| e.kind),
            Some(EventKind::SandboxDestroyed)
        );
        assert_eq!(tail.len(), 2);
        Ok(())
    }

    #[tokio::test]
    async fn a_failed_create_is_logged_and_does_not_leak_into_other_owners() -> Result<(), CoreError>
    {
        let engine = FleetEngine::with_dependencies(
            Arc::new(MockVmDriver::new()),
            Arc::new(InMemorySandboxStore::new()),
            Arc::new(FixedClock::new(5_000)),
        );
        let mut cfg = test_config("sbx_bad", "alice")?;
        cfg.egress = EgressPolicy::Allowlist {
            hosts: vec!["example.com".into()],
        };
        // No NetworkDriver is configured, so a non-disabled egress policy must fail the boot.
        assert!(engine.create(cfg).await.is_err());

        let events = engine.list_events(None, None, 10).await?;
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].kind, EventKind::SandboxFailed);
        assert!(events[0].kind.is_alert());
        assert_eq!(events[0].message, "create failed: network setup failed");
        assert!(!events[0].message.contains("NetworkDriver"));
        let bob = OwnerId::new("bob")?;
        assert!(engine.list_events(Some(&bob), None, 10).await?.is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn start_refuses_sandboxes_that_had_secrets_or_are_not_stopped() -> Result<(), CoreError>
    {
        let engine = FleetEngine::new(Arc::new(MockVmDriver::new()));
        let id = SandboxId::new("sbx_start_guard")?;
        engine
            .create(test_config("sbx_start_guard", "alice")?)
            .await?;
        engine.stop(&id, None).await?;
        engine.destroy(&id, None, false).await?;
        assert!(matches!(
            engine.start(&id, None).await,
            Err(CoreError::SandboxNotFound(_))
        ));

        let failed_id = SandboxId::new("sbx_start_failed")?;
        engine
            .create(test_config("sbx_start_failed", "alice")?)
            .await?;
        engine.stop(&failed_id, None).await?;
        engine
            .store
            .transition_if_state(
                &failed_id,
                SandboxState::Stopped,
                SandboxState::Destroyed,
                1,
                true,
            )
            .await?;
        assert!(matches!(
            engine.start(&failed_id, None).await,
            Err(CoreError::UnexpectedState { .. })
        ));
        Ok(())
    }

    #[tokio::test]
    async fn lease_updates_extend_ttl_disable_idle_reaping_and_heartbeat_under_the_reaper()
    -> Result<(), CoreError> {
        let clock = Arc::new(FixedClock::new(1_000));
        let engine = FleetEngine::with_dependencies(
            Arc::new(MockVmDriver::new()),
            Arc::new(InMemorySandboxStore::new()),
            clock.clone(),
        );
        let mut cfg = test_config("sbx_lease", "alice")?;
        cfg.ttl_ms = 5_000;
        cfg.idle_timeout_ms = 2_000;
        engine.create(cfg).await?;
        let id = SandboxId::new("sbx_lease")?;
        let alice = OwnerId::new("alice")?;

        // Without intervention it would be reaped as idle at t=3_000. A heartbeat at t=2_500 plus a
        // TTL extension keeps it alive.
        clock.advance_ms(1_500);
        let touched = engine
            .update_lease(
                &id,
                Some(&alice),
                LeaseUpdate {
                    ttl_ms: Some(60_000),
                    touch: true,
                    ..LeaseUpdate::default()
                },
            )
            .await?;
        assert_eq!(touched.ttl_ms, 1_500 + 60_000);
        assert_eq!(touched.last_active_at_ms, 2_500);

        clock.advance_ms(1_500);
        assert!(engine.reconcile(None).await?.reaped_expired.is_empty());

        // Disabling idle reaping leaves only the TTL: an hour of silence is fine until the TTL.
        let disabled = engine
            .update_lease(
                &id,
                None,
                LeaseUpdate {
                    idle_timeout_ms: Some(None),
                    ..LeaseUpdate::default()
                },
            )
            .await?;
        assert_eq!(disabled.idle_timeout_ms, None);
        clock.advance_ms(30_000);
        assert!(engine.reconcile(None).await?.reaped_expired.is_empty());
        clock.advance_ms(40_000);
        assert_eq!(
            engine.reconcile(None).await?.reaped_expired,
            vec![id.clone()]
        );

        // A stopped sandbox's lease can still be edited; a destroyed one cannot.
        let stopped = engine
            .update_lease(
                &id,
                None,
                LeaseUpdate {
                    idle_timeout_ms: Some(Some(5_000)),
                    ..LeaseUpdate::default()
                },
            )
            .await?;
        assert_eq!(stopped.idle_timeout_ms, Some(5_000));
        Ok(())
    }

    #[tokio::test]
    async fn start_refuses_rows_without_persisted_config_and_lease_ttl_survives_restart()
    -> Result<(), CoreError> {
        let clock = Arc::new(FixedClock::new(1_000));
        let store = Arc::new(InMemorySandboxStore::new());
        let engine = FleetEngine::with_dependencies(
            Arc::new(MockVmDriver::new()),
            store.clone(),
            clock.clone(),
        );
        let mut cfg = test_config("sbx_cfg", "alice")?;
        cfg.ttl_ms = 10_000;
        engine.create(cfg).await?;
        let id = SandboxId::new("sbx_cfg")?;

        // A TTL extension is what the next start grants, not the creation TTL.
        engine
            .update_lease(
                &id,
                None,
                LeaseUpdate {
                    ttl_ms: Some(500_000),
                    ..LeaseUpdate::default()
                },
            )
            .await?;
        engine.stop(&id, None).await?;
        clock.advance_ms(1_000);
        let restarted = engine.start(&id, None).await?;
        assert!(!restarted.is_expired(clock.now_ms() + 499_000));
        assert!(restarted.is_expired(clock.now_ms() + 500_000));

        // A row written before restartable state existed (no config) is refused with a clear error.
        engine.stop(&id, None).await?;
        let mut legacy = store
            .get(&id)
            .await?
            .ok_or(CoreError::SandboxNotFound(id.clone()))?;
        legacy.config = None;
        store.update(legacy).await?;
        assert!(matches!(
            engine.start(&id, None).await,
            Err(CoreError::InvalidConfig(_))
        ));
        Ok(())
    }

    #[tokio::test]
    async fn transition_if_version_writes_only_on_the_version_it_was_given() -> Result<(), CoreError>
    {
        let mem = InMemorySandboxStore::new();
        let sql = crate::SqliteSandboxStore::open_in_memory()?;
        let stores: [&dyn SandboxStore; 2] = [&mem, &sql];
        for store in stores {
            let engine = FleetEngine::with_dependencies(
                Arc::new(MockVmDriver::new()),
                Arc::new(InMemorySandboxStore::new()),
                Arc::new(FixedClock::new(1)),
            );
            let mut record = engine.create(test_config("sbx_cas", "alice")?).await?;
            record.state = SandboxState::Starting;
            record.shim_pid = None;
            record.control_socket = None;
            let id = record.id.clone();
            let inserted = store
                .insert(StoredSandbox {
                    record,
                    default_exec_timeout_ms: 1_000,
                    state_updated_at_ms: 1,
                    handle: None,
                    config: None,
                    version: 0,
                })
                .await?;
            let v1 = inserted.version;
            let handle = VmHandle {
                sandbox_id: id.clone(),
                driver: "mock".into(),
                pid: Some(7),
                control_socket: Some("/tmp/x.sock".into()),
            };
            let running = RowPatch {
                runtime: RuntimePatch::Set(handle.clone()),
                ..RowPatch::default()
            };

            // A stale version, a wrong expected state, or a missing row change nothing.
            for (version, expected) in [
                (v1 + 1, SandboxState::Starting),
                (v1, SandboxState::Running),
            ] {
                assert!(
                    store
                        .transition_if_version(
                            &id,
                            version,
                            expected,
                            SandboxState::Failed,
                            RowPatch::default(),
                            2
                        )
                        .await?
                        .is_none()
                );
            }
            let ghost = SandboxId::new("sbx_ghost")?;
            assert!(
                store
                    .transition_if_version(
                        &ghost,
                        v1,
                        SandboxState::Starting,
                        SandboxState::Running,
                        running.clone(),
                        2
                    )
                    .await?
                    .is_none()
            );
            // An illegal transition is an error, never a silent write.
            assert!(matches!(
                store
                    .transition_if_version(
                        &id,
                        v1,
                        SandboxState::Starting,
                        SandboxState::Snapshotting,
                        RowPatch::default(),
                        2
                    )
                    .await,
                Err(CoreError::InvalidTransition { .. })
            ));

            // The right version applies the state and the patch, and hands out a new version.
            let row = store
                .transition_if_version(
                    &id,
                    v1,
                    SandboxState::Starting,
                    SandboxState::Running,
                    running,
                    3,
                )
                .await?
                .ok_or(CoreError::SandboxNotFound(id.clone()))?;
            assert_eq!(row.record.state, SandboxState::Running);
            assert_eq!(row.handle, Some(handle));
            assert_eq!(row.record.shim_pid, Some(7));
            assert_eq!(row.state_updated_at_ms, 3);
            assert!(row.version > v1);
            assert_eq!(store.get(&id).await?.map(|r| r.version), Some(row.version));

            // Lease edits and touches are not lifecycle writes: the version stays.
            store.touch_last_active(&id, 4).await?;
            store
                .update_lease(
                    &id,
                    LeaseChange {
                        ttl_from_now_ms: Some(10_000),
                        ..LeaseChange::default()
                    },
                    4,
                )
                .await?;
            assert_eq!(store.get(&id).await?.map(|r| r.version), Some(row.version));

            // `update` refuses to change the state or the VM handle.
            let mut sneaky = row.clone();
            sneaky.record.state = SandboxState::Stopped;
            assert!(store.update(sneaky).await.is_err());

            // A state-only claim also hands out a new version, so the old one goes stale.
            let stopping = store
                .transition_if_state(&id, SandboxState::Running, SandboxState::Stopping, 5, false)
                .await?
                .ok_or(CoreError::SandboxNotFound(id.clone()))?;
            assert!(stopping.version > row.version);

            // A sandbox that reuses the id never repeats a version of the one before it.
            store.remove(&id).await?;
            let reused = store
                .insert(StoredSandbox {
                    version: 0,
                    ..inserted.clone()
                })
                .await?;
            assert!(reused.version > stopping.version);
        }
        Ok(())
    }

    #[tokio::test]
    async fn lease_update_validates_input_and_enforces_owner() -> Result<(), CoreError> {
        let engine = FleetEngine::new(Arc::new(MockVmDriver::new()));
        engine
            .create(test_config("sbx_lease_val", "alice")?)
            .await?;
        let id = SandboxId::new("sbx_lease_val")?;

        for bad in [
            LeaseUpdate::default(),
            LeaseUpdate {
                ttl_ms: Some(0),
                ..LeaseUpdate::default()
            },
            LeaseUpdate {
                idle_timeout_ms: Some(Some(0)),
                ..LeaseUpdate::default()
            },
            LeaseUpdate {
                ttl_ms: Some(MAX_LEASE_MS + 1),
                ..LeaseUpdate::default()
            },
        ] {
            assert!(matches!(
                engine.update_lease(&id, None, bad).await,
                Err(CoreError::InvalidConfig(_))
            ));
        }
        let bob = OwnerId::new("bob")?;
        assert!(matches!(
            engine
                .update_lease(
                    &id,
                    Some(&bob),
                    LeaseUpdate {
                        touch: true,
                        ..LeaseUpdate::default()
                    }
                )
                .await,
            Err(CoreError::OwnerMismatch { .. })
        ));
        Ok(())
    }

    #[tokio::test]
    async fn create_fails_closed_for_unpulled_images_and_does_not_block_a_retry()
    -> Result<(), Box<dyn std::error::Error>> {
        let tmp =
            TempDir(std::env::temp_dir().join(format!("fleet-img-miss-{}", uuid::Uuid::new_v4())));
        let storage = Arc::new(LocalStorageDriver::open(tmp.0.join("store"))?);
        let engine = FleetEngine::with_storage(
            Arc::new(MockVmDriver::new()),
            Arc::new(SqliteSandboxStore::open(tmp.0.join("state.db"))?),
            storage.clone(),
            Arc::new(SystemClock),
        );

        let err = engine
            .create(test_config("sbx_no_image", "alice")?)
            .await
            .err()
            .ok_or("create must fail for an unpulled image")?;
        assert!(
            matches!(&err, CoreError::ImageNotFound(reference) if reference.contains("fleet/dev")),
            "{err:?}"
        );
        // No Failed record and no empty rootfs directory are left behind.
        assert!(engine.list(None).await?.is_empty());
        assert!(!tmp.0.join("store/sandboxes/sbx_no_image/rootfs").exists());
        // A fixable caller error is not logged as an alert about a sandbox that does not exist.
        assert!(engine.list_events(None, None, 10).await?.is_empty());

        // Once the image exists, the same sandbox ID can be created.
        storage.install_empty_image("ghcr.io/fleet/dev:latest")?;
        let record = engine.create(test_config("sbx_no_image", "alice")?).await?;
        assert_eq!(record.state, SandboxState::Running);
        Ok(())
    }

    #[tokio::test]
    async fn auto_pull_is_attempted_only_when_enabled() -> Result<(), Box<dyn std::error::Error>> {
        let tmp =
            TempDir(std::env::temp_dir().join(format!("fleet-img-pull-{}", uuid::Uuid::new_v4())));
        let build = |auto_pull: bool| -> Result<FleetEngine, Box<dyn std::error::Error>> {
            Ok(FleetEngine::with_storage(
                Arc::new(MockVmDriver::new()),
                Arc::new(InMemorySandboxStore::new()),
                Arc::new(LocalStorageDriver::open(tmp.0.join("store"))?),
                Arc::new(SystemClock),
            )
            .with_auto_pull_images(auto_pull))
        };
        // An unparseable registry host fails the pull immediately and offline: the error must come
        // from the pull attempt (not ImageNotFound) only when auto-pull is on.
        let mut cfg = test_config("sbx_pull", "alice")?;
        cfg.source = SandboxSource::Image {
            reference: "registry.invalid:1/never/exists:latest".into(),
        };
        let off = build(false)?.create(cfg.clone()).await;
        assert!(matches!(off, Err(CoreError::ImageNotFound(_))), "{off:?}");
        let on = build(true)?.create(cfg).await;
        assert!(
            matches!(on, Err(ref e) if !matches!(e, CoreError::ImageNotFound(_))),
            "{on:?}"
        );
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
    async fn reconciler_recovers_stuck_snapshotting_without_failing_fresh_transitions()
    -> Result<(), CoreError> {
        let driver = Arc::new(MockVmDriver::new());
        let clock = Arc::new(FixedClock::new(1_000));
        let store = Arc::new(InMemorySandboxStore::new());
        let engine = FleetEngine::with_dependencies(driver.clone(), store.clone(), clock.clone());

        let crashed = engine.create(test_config("sbx_crash", "alice")?).await?;
        let mut expiring_cfg = test_config("sbx_ttl", "alice")?;
        expiring_cfg.ttl_ms = 5_000;
        expiring_cfg.idle_timeout_ms = 5_000;
        let expiring = engine.create(expiring_cfg).await?;

        // Long-idle sandbox that JUST entered Snapshotting must NOT be failed prematurely.
        let active_snap = engine
            .create(test_config("sbx_snap_fresh", "alice")?)
            .await?;
        clock.advance_ms(STALE_TRANSITION_MS + 10_000);
        let now = clock.now_ms();
        store
            .transition_if_state(
                &active_snap.id,
                SandboxState::Running,
                SandboxState::Snapshotting,
                now,
                false,
            )
            .await?;

        // Another sandbox stuck in Snapshotting since t=1_000 MUST be recovered.
        let stuck_snap = engine
            .create(test_config("sbx_snap_stuck", "alice")?)
            .await?;
        store
            .transition_if_state(
                &stuck_snap.id,
                SandboxState::Running,
                SandboxState::Snapshotting,
                1_000,
                false,
            )
            .await?;

        assert!(driver.simulate_crash(&crashed.id).await);

        let report = engine.reconcile(None).await?;
        assert!(report.marked_failed.contains(&crashed.id));
        assert!(report.marked_failed.contains(&stuck_snap.id));
        assert!(!report.marked_failed.contains(&active_snap.id));
        assert_eq!(report.reaped_expired, vec![expiring.id.clone()]);

        assert_eq!(
            engine.get(&active_snap.id, None).await?.state,
            SandboxState::Snapshotting
        );
        assert_eq!(
            engine.get(&stuck_snap.id, None).await?.state,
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
        let failed = engine.get(&id, None).await?;
        assert_eq!(failed.state, SandboxState::Failed);
        assert!(failed.rootfs_path.is_none());
        assert!(failed.workspace_fork_path.is_none());
        Ok(())
    }

    #[tokio::test]
    async fn network_driver_injects_only_placeholder_and_detaches_on_stop_and_start_failure()
    -> Result<(), Box<dyn std::error::Error>> {
        use fleet_core::EgressPolicy;
        use fleet_net::{HostNetworkDriver, SecretVault};

        let tmp =
            TempDir(std::env::temp_dir().join(format!("fleet-eng-net-{}", uuid::Uuid::new_v4())));
        let certs_dir = tmp.0.join("certs");
        let vault = SecretVault::new();
        let raw_secret = "sk-live-super-secret-do-not-leak-99999";
        let binding =
            vault.register("OPENAI_API_KEY", raw_secret, vec!["api.openai.com".into()])?;
        let net = Arc::new(HostNetworkDriver::new(vault, &certs_dir));
        let driver = Arc::new(MockVmDriver::new());
        let engine = FleetEngine::new(driver.clone()).with_network(net);

        let mut cfg = test_config("sbx_net_secret", "alice")?;
        cfg.egress = EgressPolicy::Allowlist {
            hosts: vec!["api.openai.com".into()],
        };
        cfg.secrets = vec![binding.clone()];

        let record = engine.create(cfg).await?;
        let outcome = engine
            .exec(&record.id, None, ExecRequest::new(vec!["env".into()]))
            .await?;
        let env_text = String::from_utf8_lossy(&outcome.stdout);
        assert!(
            !env_text.contains(raw_secret),
            "raw secret must NEVER appear in guest environment"
        );
        assert!(env_text.contains(&format!("OPENAI_API_KEY={}", binding.placeholder)));
        assert!(env_text.contains("HTTP_PROXY=http://127.0.0.1:"));
        assert!(env_text.contains("HTTPS_PROXY=http://127.0.0.1:"));
        assert!(env_text.contains("SSL_CERT_FILE="));
        assert!(env_text.contains("NODE_EXTRA_CA_CERTS="));
        assert!(env_text.contains("CARGO_HTTP_CAINFO="));

        let expected_ca = certs_dir.join("sbx_net_secret-ca.pem");
        assert!(expected_ca.exists());

        engine.stop(&record.id, None).await?;
        assert!(
            !expected_ca.exists(),
            "ephemeral CA cert must be removed when sandbox stops"
        );

        // On failed driver.start, network attachment and CA file must also be rolled back.
        driver.fail_next_start();
        let mut fail_cfg = test_config("sbx_net_fail", "alice")?;
        fail_cfg.egress = EgressPolicy::Allowlist {
            hosts: vec!["api.openai.com".into()],
        };
        fail_cfg.secrets = vec![binding];
        assert!(engine.create(fail_cfg).await.is_err());
        assert!(!certs_dir.join("sbx_net_fail-ca.pem").exists());

        // Engine without a configured NetworkDriver must fail closed on egress allowlist.
        let unconfigured = FleetEngine::new(Arc::new(MockVmDriver::new()));
        let mut need_net = test_config("sbx_no_net_drv", "alice")?;
        need_net.egress = EgressPolicy::Allowlist {
            hosts: vec!["api.openai.com".into()],
        };
        assert!(matches!(
            unconfigured.create(need_net).await,
            Err(CoreError::Network(_))
        ));
        Ok(())
    }

    #[tokio::test]
    async fn open_pty_rejects_managed_env_overrides_and_invalid_fields()
    -> Result<(), Box<dyn std::error::Error>> {
        let driver = Arc::new(MockVmDriver::new());
        let engine = FleetEngine::new(driver);
        let owner = OwnerId::new("alice")?;
        let record = engine.create(test_config("sbx_pty_val", "alice")?).await?;

        let mut proxy_override = PtyOpenRequest::new_shell(80, 24);
        proxy_override
            .env
            .insert("http_proxy".into(), "http://evil:9999".into());
        assert!(matches!(
            engine
                .open_pty(&record.id, Some(&owner), proxy_override)
                .await,
            Err(CoreError::InvalidConfig(_))
        ));

        let mut ca_override = PtyOpenRequest::new_shell(80, 24);
        ca_override
            .env
            .insert("SSL_CERT_FILE".into(), "/tmp/bad.pem".into());
        assert!(matches!(
            engine.open_pty(&record.id, Some(&owner), ca_override).await,
            Err(CoreError::InvalidConfig(_))
        ));

        let mut empty_cwd = PtyOpenRequest::new_shell(80, 24);
        empty_cwd.cwd = Some(String::new());
        assert!(matches!(
            engine.open_pty(&record.id, Some(&owner), empty_cwd).await,
            Err(CoreError::InvalidConfig(_))
        ));

        let mut nul_term = PtyOpenRequest::new_shell(80, 24);
        nul_term.term = Some("xterm\0evil".into());
        assert!(matches!(
            engine.open_pty(&record.id, Some(&owner), nul_term).await,
            Err(CoreError::InvalidConfig(_))
        ));

        Ok(())
    }

    #[tokio::test]
    async fn tier3_live_memory_snapshot_persists_cow_forks_and_gates_abi_fallback()
    -> Result<(), Box<dyn std::error::Error>> {
        let tmp =
            TempDir(std::env::temp_dir().join(format!("fleet-tier3-mem-{}", uuid::Uuid::new_v4())));
        let db_path = tmp.0.join("state.db");
        let store_dir = tmp.0.join("store");
        let ws_dir = tmp.0.join("ws");
        std::fs::create_dir_all(&ws_dir)?;
        std::fs::write(ws_dir.join("app.txt"), b"v1")?;

        let mem_driver = Arc::new(MockVmDriver::with_memory_snapshots());
        let storage = Arc::new(LocalStorageDriver::open(&store_dir)?);
        storage.install_empty_image("ghcr.io/fleet/dev:latest")?;
        let store = Arc::new(SqliteSandboxStore::open(&db_path)?);
        let engine = FleetEngine::with_storage(
            mem_driver.clone(),
            store.clone(),
            storage.clone(),
            Arc::new(SystemClock),
        );

        let owner = OwnerId::new("alice")?;
        let mut cfg = test_config("sbx_mem_base", "alice")?;
        cfg.workspace_path = Some(ws_dir.to_string_lossy().into_owned());
        let base = engine.create(cfg).await?;

        // Capture Tier 3 disk + live memory snapshot.
        let snap_id = SnapshotId::new("snap_tier3_1")?;
        let snap = engine
            .snapshot_with_options(
                &base.id,
                snap_id.clone(),
                Some(&owner),
                SnapshotOptions {
                    include_memory: true,
                },
            )
            .await?;
        let mem_ref = snap
            .memory
            .as_ref()
            .ok_or("expected MemorySnapshotRef in Tier 3 snapshot")?;
        assert!(mem_ref.digest.starts_with("sha256:"));
        assert!(mem_ref.size_bytes > 0);
        assert_eq!(snap.backend_abi, mem_driver.backend_abi());

        // Reload snapshot from SQLite WAL to verify persistence of memory metadata + ABI.
        let reloaded = engine.get_snapshot(&snap_id, Some(&owner)).await?;
        assert_eq!(reloaded.memory, snap.memory);
        assert_eq!(reloaded.backend_abi, snap.backend_abi);

        // Two concurrent forks on matching driver/ABI share immutable `mem.bin` zero-copy
        // while receiving independent CoW-cloned `rootfs.ext4` images.
        let f1 = engine
            .fork_with_options(
                &snap_id,
                Some(&owner),
                test_config("sbx_mem_fork_1", "alice")?,
                ForkOptions {
                    require_memory: true,
                },
            )
            .await?;
        let f2 = engine
            .fork_with_options(
                &snap_id,
                Some(&owner),
                test_config("sbx_mem_fork_2", "alice")?,
                ForkOptions {
                    require_memory: true,
                },
            )
            .await?;
        let r1 = mem_driver
            .restored_from(&f1.id)
            .await
            .ok_or("fork 1 missing MemoryRestoreSpec")?;
        let r2 = mem_driver
            .restored_from(&f2.id)
            .await
            .ok_or("fork 2 missing MemoryRestoreSpec")?;
        assert_eq!(r1.digest, mem_ref.digest);
        assert_eq!(r2.digest, mem_ref.digest);
        // Zero-copy shared immutable `mem.bin` (Firecracker maps with MAP_PRIVATE CoW).
        assert_eq!(r1.mem_path, r2.mem_path);
        assert_ne!(r1.rootfs_image_path, r2.rootfs_image_path);

        // Stopped sandbox cannot take a live memory snapshot.
        engine.stop(&base.id, Some(&owner)).await?;
        assert!(matches!(
            engine
                .snapshot_with_options(
                    &base.id,
                    SnapshotId::new("snap_stopped_mem")?,
                    Some(&owner),
                    SnapshotOptions {
                        include_memory: true,
                    },
                )
                .await,
            Err(CoreError::UnexpectedState { .. })
        ));

        // On a driver without `live_memory_snapshot` (e.g., libkrun/default mock):
        let disk_only_driver = Arc::new(MockVmDriver::new());
        let disk_engine = FleetEngine::with_storage(
            disk_only_driver.clone(),
            store,
            storage,
            Arc::new(SystemClock),
        );
        // 1. `include_memory: true` fails closed with UnsupportedCapability.
        assert!(matches!(
            disk_engine
                .snapshot_with_options(
                    &f1.id,
                    SnapshotId::new("snap_unsupported_mem")?,
                    Some(&owner),
                    SnapshotOptions {
                        include_memory: true,
                    },
                )
                .await,
            Err(CoreError::UnsupportedCapability(_))
        ));
        // 2. `fork(require_memory: true)` fails closed with UnsupportedCapability.
        assert!(matches!(
            disk_engine
                .fork_with_options(
                    &snap_id,
                    Some(&owner),
                    test_config("sbx_mem_strict_fail", "alice")?,
                    ForkOptions {
                        require_memory: true,
                    },
                )
                .await,
            Err(CoreError::UnsupportedCapability(_))
        ));
        // 3. `fork(require_memory: false)` falls back gracefully to Tier 1 CoW disk boot.
        let fallback = disk_engine
            .fork_with_options(
                &snap_id,
                Some(&owner),
                test_config("sbx_mem_fallback", "alice")?,
                ForkOptions {
                    require_memory: false,
                },
            )
            .await?;
        assert_eq!(fallback.state, SandboxState::Running);
        assert!(disk_only_driver.restored_from(&fallback.id).await.is_none());
        Ok(())
    }

    /// Races from `specs/sandbox_lifecycle.qnt` (findings F1-F4) replayed against the engine.
    /// The driver tracks VMs by pid, so an old VM and a new VM of one sandbox are told apart,
    /// and it can pause inside `start` or `is_alive` until the test releases it.
    mod lifecycle_races {
        use std::collections::{HashSet, VecDeque};

        use super::*;

        #[derive(Clone, Default)]
        struct Gate {
            entered: Arc<Notify>,
            release: Arc<Notify>,
        }

        #[derive(Default)]
        struct RacingDriver {
            next_pid: AtomicU64,
            alive: Mutex<HashSet<u32>>,
            start_gates: Mutex<VecDeque<Gate>>,
            is_alive_gates: Mutex<VecDeque<Gate>>,
        }

        impl RacingDriver {
            /// The next `start` call pauses (after it booted the VM) until released.
            fn gate_next_start(&self) -> Gate {
                let gate = Gate::default();
                if let Ok(mut gates) = self.start_gates.lock() {
                    gates.push_back(gate.clone());
                }
                gate
            }

            /// The next `is_alive` call pauses (before it looks) until released.
            fn gate_next_is_alive(&self) -> Gate {
                let gate = Gate::default();
                if let Ok(mut gates) = self.is_alive_gates.lock() {
                    gates.push_back(gate.clone());
                }
                gate
            }

            fn alive_count(&self) -> usize {
                self.alive.lock().map_or(usize::MAX, |alive| alive.len())
            }

            async fn pass(gates: &Mutex<VecDeque<Gate>>) {
                let gate = gates.lock().ok().and_then(|mut gates| gates.pop_front());
                if let Some(gate) = gate {
                    gate.entered.notify_one();
                    gate.release.notified().await;
                }
            }
        }

        #[async_trait]
        impl VmDriver for RacingDriver {
            fn name(&self) -> &'static str {
                "racing-test"
            }

            fn capabilities(&self) -> VmCapabilities {
                VmCapabilities {
                    disk_snapshot: false,
                    live_memory_snapshot: false,
                    warm_pool: false,
                }
            }

            async fn start(&self, config: &SandboxConfig) -> Result<VmHandle, CoreError> {
                let pid = u32::try_from(self.next_pid.fetch_add(1, Ordering::SeqCst) + 1)
                    .map_err(|_| CoreError::Driver("pid overflow".into()))?;
                if let Ok(mut alive) = self.alive.lock() {
                    alive.insert(pid);
                }
                Self::pass(&self.start_gates).await;
                Ok(VmHandle {
                    sandbox_id: config.id.clone(),
                    driver: self.name().into(),
                    pid: Some(pid),
                    control_socket: None,
                })
            }

            async fn exec(
                &self,
                _handle: &VmHandle,
                _req: &ExecRequest,
            ) -> Result<ExecOutcome, CoreError> {
                Err(CoreError::Driver("not used".into()))
            }

            async fn exec_stream(
                &self,
                _handle: &VmHandle,
                _req: &ExecRequest,
                _on_chunk: ExecChunkSink,
            ) -> Result<ExecResult, CoreError> {
                Err(CoreError::Driver("not used".into()))
            }

            async fn open_pty(
                &self,
                _handle: &VmHandle,
                _req: &PtyOpenRequest,
            ) -> Result<PtySession, CoreError> {
                Err(CoreError::Driver("not used".into()))
            }

            async fn sync_fs(&self, _handle: &VmHandle) -> Result<(), CoreError> {
                Ok(())
            }

            async fn stop(&self, handle: &VmHandle) -> Result<(), CoreError> {
                if let (Some(pid), Ok(mut alive)) = (handle.pid, self.alive.lock()) {
                    alive.remove(&pid);
                }
                Ok(())
            }

            async fn is_alive(&self, handle: &VmHandle) -> Result<bool, CoreError> {
                Self::pass(&self.is_alive_gates).await;
                Ok(handle
                    .pid
                    .is_some_and(|pid| self.alive.lock().is_ok_and(|alive| alive.contains(&pid))))
            }
        }

        struct Rig {
            driver: Arc<RacingDriver>,
            store: Arc<InMemorySandboxStore>,
            clock: Arc<FixedClock>,
            engine: Arc<FleetEngine>,
        }

        fn rig() -> Rig {
            let driver = Arc::new(RacingDriver::default());
            let store = Arc::new(InMemorySandboxStore::new());
            let clock = Arc::new(FixedClock::new(1_000));
            let engine = Arc::new(FleetEngine::with_dependencies(
                driver.clone(),
                store.clone(),
                clock.clone(),
            ));
            Rig {
                driver,
                store,
                clock,
                engine,
            }
        }

        async fn state_of(store: &InMemorySandboxStore, id: &SandboxId) -> Option<SandboxState> {
            store
                .get(id)
                .await
                .ok()
                .flatten()
                .map(|row| row.record.state)
        }

        /// F1: the reconciler fails a `create` stuck in boot and `destroy` removes it; when the
        /// boot finishes, `create` must not write `Running` over the destroyed sandbox.
        #[tokio::test]
        async fn create_does_not_resurrect_a_sandbox_destroyed_while_booting()
        -> Result<(), CoreError> {
            let rig = rig();
            let gate = rig.driver.gate_next_start();
            let engine = Arc::clone(&rig.engine);
            let create =
                tokio::spawn(async move { engine.create(test_config("sbx_f1", "alice")?).await });
            gate.entered.notified().await;
            let id = SandboxId::new("sbx_f1")?;

            rig.clock.advance_ms(STALE_TRANSITION_MS + 1);
            let report = rig.engine.reconcile(None).await?;
            assert_eq!(report.marked_failed, vec![id.clone()]);
            rig.engine.destroy(&id, None, false).await?;

            gate.release.notify_one();
            let outcome = create
                .await
                .map_err(|err| CoreError::Driver(err.to_string()))?;
            assert!(matches!(
                outcome,
                Err(CoreError::ConcurrentModification { .. })
            ));
            assert_eq!(state_of(&rig.store, &id).await, None);
            assert_eq!(rig.driver.alive_count(), 0, "the booted VM must be stopped");
            Ok(())
        }

        /// F2: a `stop` while `create` is booting must not be undone by `create`'s final write.
        #[tokio::test]
        async fn stop_during_create_boot_is_not_undone() -> Result<(), CoreError> {
            let rig = rig();
            let gate = rig.driver.gate_next_start();
            let engine = Arc::clone(&rig.engine);
            let create =
                tokio::spawn(async move { engine.create(test_config("sbx_f2", "alice")?).await });
            gate.entered.notified().await;
            let id = SandboxId::new("sbx_f2")?;

            let stopped = rig.engine.stop(&id, None).await?;
            assert_eq!(stopped.state, SandboxState::Stopped);

            gate.release.notify_one();
            let outcome = create
                .await
                .map_err(|err| CoreError::Driver(err.to_string()))?;
            assert!(matches!(
                outcome,
                Err(CoreError::ConcurrentModification { .. })
            ));
            assert_eq!(state_of(&rig.store, &id).await, Some(SandboxState::Stopped));
            assert_eq!(rig.driver.alive_count(), 0, "the booted VM must be stopped");
            Ok(())
        }

        /// F3 (ABA on `Starting`): `start` #1 is booting when the sandbox is stopped and `start`
        /// #2 claims it, so the row is `Starting` again. `start` #1 must lose on the version and
        /// stop its VM, leaving exactly one VM.
        #[tokio::test]
        async fn start_finishes_only_on_its_own_claim() -> Result<(), CoreError> {
            let rig = rig();
            let id = rig.engine.create(test_config("sbx_f3", "alice")?).await?.id;
            rig.engine.stop(&id, None).await?;

            let first_gate = rig.driver.gate_next_start();
            let engine = Arc::clone(&rig.engine);
            let first_id = id.clone();
            let first = tokio::spawn(async move { engine.start(&first_id, None).await });
            first_gate.entered.notified().await;

            rig.engine.stop(&id, None).await?;
            let second_gate = rig.driver.gate_next_start();
            let engine = Arc::clone(&rig.engine);
            let second_id = id.clone();
            let second = tokio::spawn(async move { engine.start(&second_id, None).await });
            second_gate.entered.notified().await;
            assert_eq!(
                state_of(&rig.store, &id).await,
                Some(SandboxState::Starting)
            );

            first_gate.release.notify_one();
            let first = first
                .await
                .map_err(|err| CoreError::Driver(err.to_string()))?;
            assert!(matches!(
                first,
                Err(CoreError::ConcurrentModification { .. })
            ));

            second_gate.release.notify_one();
            let second = second
                .await
                .map_err(|err| CoreError::Driver(err.to_string()))??;
            assert_eq!(second.state, SandboxState::Running);
            assert_eq!(rig.driver.alive_count(), 1, "exactly one VM per sandbox");
            Ok(())
        }

        /// F4: the reconciler reads a `Running` row, and before it acts the sandbox is stopped and
        /// restarted on a new VM. The old handle is dead, but the healthy sandbox must stay
        /// `Running` with its new VM.
        #[tokio::test]
        async fn reconciler_does_not_fail_a_sandbox_restarted_since_it_listed()
        -> Result<(), CoreError> {
            let rig = rig();
            let id = rig.engine.create(test_config("sbx_f4", "alice")?).await?.id;

            let gate = rig.driver.gate_next_is_alive();
            let engine = Arc::clone(&rig.engine);
            let reconcile = tokio::spawn(async move { engine.reconcile(None).await });
            gate.entered.notified().await;

            rig.engine.stop(&id, None).await?;
            let restarted = rig.engine.start(&id, None).await?;

            gate.release.notify_one();
            let report = reconcile
                .await
                .map_err(|err| CoreError::Driver(err.to_string()))??;
            assert!(report.marked_failed.is_empty());
            let row = rig
                .store
                .get(&id)
                .await?
                .ok_or(CoreError::SandboxNotFound(id.clone()))?;
            assert_eq!(row.record.state, SandboxState::Running);
            assert_eq!(row.record.shim_pid, restarted.shim_pid);
            assert_eq!(rig.driver.alive_count(), 1);
            Ok(())
        }
    }

    /// ADR 0014: VMs registered in the sandbox directory are found and stopped even when no row
    /// records them, and no disk is deleted (or second VM booted) while one holds it.
    mod vm_registration {
        use super::*;

        struct Rig {
            _tmp: TempDir,
            driver: Arc<MockVmDriver>,
            store: Arc<InMemorySandboxStore>,
            storage: Arc<LocalStorageDriver>,
            clock: Arc<FixedClock>,
            engine: FleetEngine,
        }

        fn rig() -> Result<Rig, Box<dyn std::error::Error>> {
            let tmp = TempDir(
                std::env::temp_dir().join(format!("fleet-reg-eng-{}", uuid::Uuid::new_v4())),
            );
            let storage = Arc::new(LocalStorageDriver::open(tmp.0.join("store"))?);
            storage.install_empty_image("ghcr.io/fleet/dev:latest")?;
            let driver = Arc::new(MockVmDriver::new());
            let store = Arc::new(InMemorySandboxStore::new());
            let clock = Arc::new(FixedClock::new(1_000));
            let engine = FleetEngine::with_storage(
                driver.clone(),
                store.clone(),
                storage.clone(),
                clock.clone(),
            );
            Ok(Rig {
                _tmp: tmp,
                driver,
                store,
                storage,
                clock,
                engine,
            })
        }

        /// Makes the row forget its running VM, as a failed `driver.stop` (F5) or a killed engine
        /// process (F6) leaves it. Returns the forgotten VM's handle.
        async fn forget_vm(
            rig: &Rig,
            id: &SandboxId,
            next: SandboxState,
        ) -> Result<VmHandle, Box<dyn std::error::Error>> {
            let row = rig.store.get(id).await?.ok_or("missing row")?;
            let handle = row.handle.ok_or("missing handle")?;
            rig.store
                .transition_if_state(id, SandboxState::Running, next, rig.clock.now_ms(), true)
                .await?
                .ok_or("transition refused")?;
            assert!(rig.driver.is_alive(&handle).await?, "the VM keeps running");
            Ok(handle)
        }

        /// F5/F6: `destroy` of a row that lost track of its VM stops the VM before it deletes
        /// the disk, and storage alone refuses to delete under it.
        #[tokio::test]
        async fn destroy_stops_an_unrecorded_vm_before_deleting_its_disk()
        -> Result<(), Box<dyn std::error::Error>> {
            let rig = rig()?;
            let id = rig
                .engine
                .create(test_config("sbx_orphan", "alice")?)
                .await?
                .id;
            let handle = forget_vm(&rig, &id, SandboxState::Failed).await?;
            let dir = PathBuf::from(rig.storage.sandbox_dir(&id));

            assert!(
                rig.storage.cleanup_sandbox(&id).await.is_err(),
                "storage must not delete a directory a VM holds"
            );
            assert!(dir.exists());

            rig.engine.destroy(&id, None, false).await?;
            assert!(!rig.driver.is_alive(&handle).await?);
            assert!(!dir.exists());
            assert!(rig.store.get(&id).await?.is_none());
            Ok(())
        }

        /// F3: while a VM holds the sandbox directory, a second VM cannot boot on it.
        #[tokio::test]
        async fn a_second_vm_cannot_boot_on_a_held_directory()
        -> Result<(), Box<dyn std::error::Error>> {
            let rig = rig()?;
            let id = rig
                .engine
                .create(test_config("sbx_twice", "alice")?)
                .await?
                .id;
            // The row says `Stopped`, but the first VM still runs (the F2/F3 interleaving).
            let handle = forget_vm(&rig, &id, SandboxState::Stopping).await?;
            rig.store
                .transition_if_state(
                    &id,
                    SandboxState::Stopping,
                    SandboxState::Stopped,
                    rig.clock.now_ms(),
                    true,
                )
                .await?;

            assert!(matches!(
                rig.engine.start(&id, None).await,
                Err(CoreError::ConcurrentModification { .. })
            ));
            assert!(
                rig.driver.is_alive(&handle).await?,
                "the first VM is untouched"
            );
            assert_eq!(
                rig.store.get(&id).await?.map(|row| row.record.state),
                Some(SandboxState::Failed)
            );

            rig.engine.destroy(&id, None, false).await?;
            assert!(!rig.driver.is_alive(&handle).await?);
            Ok(())
        }

        /// F6: an engine process died mid-operation, leaving a stuck row with no handle and its
        /// VM running. The reconciler fails the row and stops the VM it finds registered.
        #[tokio::test]
        async fn reconciler_stops_the_registered_vm_of_a_stuck_row()
        -> Result<(), Box<dyn std::error::Error>> {
            let rig = rig()?;
            let id = rig
                .engine
                .create(test_config("sbx_crashed", "alice")?)
                .await?
                .id;
            let handle = forget_vm(&rig, &id, SandboxState::Stopping).await?;

            rig.clock.advance_ms(STALE_TRANSITION_MS + 1);
            let report = rig.engine.reconcile(None).await?;
            assert_eq!(report.marked_failed, vec![id.clone()]);
            assert!(!rig.driver.is_alive(&handle).await?);

            rig.engine.destroy(&id, None, false).await?;
            assert!(!PathBuf::from(rig.storage.sandbox_dir(&id)).exists());
            Ok(())
        }
    }
}
