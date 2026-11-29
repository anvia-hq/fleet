//! Shared engine bootstrap for transport binaries (`fleet-server`, `fleet-mcp`).
//!
//! Keeps driver selection, storage/state wiring, startup reconciliation, and the background
//! reaper in one place so every transport enforces identical lifecycle behavior (ADR 0001).

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use clap::ValueEnum;
use fleet_core::{CoreError, VmDriver};
use fleet_core::{IpCidr, OperatorNetPolicy};
use fleet_engine::{FleetEngine, SqliteSandboxStore, SystemClock};
use fleet_net::{HostNetworkDriver, SecretVault};
use fleet_storage::LocalStorageDriver;
use fleet_vmm::{MockVmDriver, ShimDriverConfig, ShimVmDriver, resolve_agent_binary};
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tracing::{info, warn};

#[derive(Debug, Clone, Copy, Default, ValueEnum)]
pub enum DriverKind {
    #[default]
    Shim,
    Libkrun,
    Firecracker,
    Mock,
}

/// Operator network flags shared by `fleet-server` and `fleet-mcp` (ADR 0009). Sandbox owners
/// cannot set any of these.
#[derive(Debug, Clone, Default, clap::Args)]
pub struct NetworkArgs {
    /// CIDR or IP that sandboxes may reach even though it is normally blocked (loopback, LAN,
    /// 100.64.0.0/10 mesh). Repeatable or comma separated. Everything else stays blocked.
    #[arg(
        long = "allow-egress-cidr",
        env = "FLEET_ALLOW_EGRESS_CIDRS",
        value_delimiter = ','
    )]
    pub allow_egress_cidrs: Vec<String>,

    /// Extra `CONNECT` port sandboxes may tunnel to besides 443 (repeatable or comma separated).
    #[arg(
        long = "allow-connect-port",
        env = "FLEET_ALLOW_CONNECT_PORTS",
        value_delimiter = ','
    )]
    pub allow_connect_ports: Vec<u16>,

    /// Let API/MCP clients create sandboxes with `egress.mode = "unrestricted"` (disabled by default).
    #[arg(long, env = "FLEET_ALLOW_UNRESTRICTED_EGRESS")]
    pub allow_unrestricted_egress: bool,
}

impl NetworkArgs {
    /// Parses the CIDR list into the engine-facing policy, rejecting malformed entries.
    pub fn operator_policy(&self) -> Result<OperatorNetPolicy, String> {
        let mut allowed_cidrs = Vec::with_capacity(self.allow_egress_cidrs.len());
        for raw in &self.allow_egress_cidrs {
            let cidr = raw
                .parse::<IpCidr>()
                .map_err(|err| format!("invalid --allow-egress-cidr '{raw}': {err}"))?;
            allowed_cidrs.push(cidr);
        }
        if self.allow_connect_ports.contains(&0) {
            return Err("--allow-connect-port must not be 0".into());
        }
        Ok(OperatorNetPolicy {
            allowed_cidrs,
            extra_connect_ports: self.allow_connect_ports.clone(),
        })
    }
}

/// Driver and storage options resolved from CLI flags or environment variables.
#[derive(Debug, Clone, Default)]
pub struct RuntimeOptions {
    pub driver: DriverKind,
    pub data_dir: Option<PathBuf>,
    pub shim_bin: Option<PathBuf>,
    pub agent_bin: Option<PathBuf>,
    pub firecracker_bin: Option<PathBuf>,
    pub firecracker_kernel: Option<PathBuf>,
    pub firecracker_initrd: Option<PathBuf>,
    pub firecracker_rootfs: Option<PathBuf>,
    pub run_dir: Option<PathBuf>,
    pub operator_net: OperatorNetPolicy,
    /// Pull a missing image when a sandbox is created instead of failing with `image_not_found`.
    pub auto_pull_images: bool,
}

/// Fully wired engine plus the secret vault that backs its network driver.
pub struct Runtime {
    pub engine: Arc<FleetEngine>,
    pub vault: SecretVault,
}

/// Builds the engine and runs immediate startup crash-recovery reconciliation (ADR 0005).
pub async fn build_runtime(opts: RuntimeOptions) -> Result<Runtime, Box<dyn std::error::Error>> {
    let data_dir = opts.data_dir.clone().unwrap_or_else(default_data_dir);
    let vm_driver = build_vm_driver(&opts)?;

    let vault = SecretVault::new();
    let store = Arc::new(SqliteSandboxStore::open(data_dir.join("state.db"))?);
    let storage = Arc::new(LocalStorageDriver::open(data_dir.join("store"))?);
    let network = Arc::new(
        HostNetworkDriver::new(vault.clone(), data_dir.join("certs"))
            .with_operator_policy(opts.operator_net.clone()),
    );
    let engine = Arc::new(
        FleetEngine::with_storage(vm_driver, store, storage, Arc::new(SystemClock))
            .with_network(network)
            .with_auto_pull_images(opts.auto_pull_images),
    );

    match engine.reconcile(None).await {
        Ok(report) => {
            if !report.marked_failed.is_empty() || !report.reaped_expired.is_empty() {
                info!(
                    marked_failed = report.marked_failed.len(),
                    reaped_expired = report.reaped_expired.len(),
                    "startup reconciliation completed"
                );
            }
        }
        Err(err) => warn!(error = %err, "startup reconciliation failed"),
    }

    Ok(Runtime { engine, vault })
}

fn build_vm_driver(opts: &RuntimeOptions) -> Result<Arc<dyn VmDriver>, CoreError> {
    let driver: Arc<dyn VmDriver> = match opts.driver {
        DriverKind::Mock => Arc::new(MockVmDriver::new()),
        DriverKind::Shim => {
            let binary = resolve_shim_binary(opts.shim_bin.clone())?;
            let run_dir = opts.run_dir.clone().unwrap_or_else(default_run_dir);
            Arc::new(ShimVmDriver::new(ShimDriverConfig::new(
                binary, run_dir, "mock",
            )))
        }
        DriverKind::Libkrun => {
            let binary = resolve_shim_binary(opts.shim_bin.clone())?;
            let run_dir = opts.run_dir.clone().unwrap_or_else(default_run_dir);
            let mut cfg = ShimDriverConfig::new(binary, run_dir, "libkrun");
            if let Some(agent) = resolve_agent_binary(opts.agent_bin.clone()) {
                cfg = cfg.with_agent_binary(agent);
            }
            Arc::new(ShimVmDriver::new(cfg))
        }
        DriverKind::Firecracker => {
            let binary = resolve_shim_binary(opts.shim_bin.clone())?;
            let run_dir = opts.run_dir.clone().unwrap_or_else(default_run_dir);
            let cfg = ShimDriverConfig::new(binary, run_dir, "firecracker").with_firecracker(
                opts.firecracker_bin.clone(),
                opts.firecracker_kernel.clone(),
                opts.firecracker_initrd.clone(),
                opts.firecracker_rootfs.clone(),
            );
            Arc::new(ShimVmDriver::new(cfg))
        }
    };
    Ok(driver)
}

/// Spawns the periodic TTL/idle reaper and crash reconciler; returns `None` when disabled.
pub fn spawn_reaper(
    engine: Arc<FleetEngine>,
    interval_secs: u64,
    mut shutdown_rx: watch::Receiver<bool>,
) -> Option<JoinHandle<()>> {
    if interval_secs == 0 {
        return None;
    }
    let interval = Duration::from_secs(interval_secs);
    Some(tokio::spawn(async move {
        let mut ticker = tokio::time::interval(interval);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        ticker.tick().await;
        loop {
            tokio::select! {
                _ = ticker.tick() => {
                    match engine.reconcile(None).await {
                        Ok(report) if !report.marked_failed.is_empty() || !report.reaped_expired.is_empty() => {
                            info!(
                                marked_failed = report.marked_failed.len(),
                                reaped_expired = report.reaped_expired.len(),
                                "background reaper reconciled sandboxes"
                            );
                        }
                        Ok(_) => {}
                        Err(err) => warn!(error = %err, "background reaper error"),
                    }
                }
                changed = shutdown_rx.changed() => {
                    if changed.is_err() || *shutdown_rx.borrow() {
                        break;
                    }
                }
            }
        }
    }))
}

#[must_use]
pub fn default_data_dir() -> PathBuf {
    if let Ok(xdg) = std::env::var("XDG_DATA_HOME") {
        if !xdg.trim().is_empty() {
            return PathBuf::from(xdg).join("fleet");
        }
    }
    if let Ok(home) = std::env::var("HOME") {
        if !home.trim().is_empty() {
            return PathBuf::from(home).join(".local/share/fleet");
        }
    }
    PathBuf::from(format!("/tmp/fleet-server-data-{}", user_slug()))
}

#[must_use]
pub fn default_run_dir() -> PathBuf {
    if let Ok(xdg) = std::env::var("XDG_RUNTIME_DIR") {
        if !xdg.trim().is_empty() {
            let candidate = PathBuf::from(xdg).join("fleet");
            if candidate.as_os_str().len() <= 64 {
                return candidate;
            }
        }
    }
    PathBuf::from(format!("/tmp/fleet-server-{}", user_slug()))
}

/// Filesystem- and `OwnerId`-safe slug derived from `$USER` (falls back to `local`).
#[must_use]
pub fn user_slug() -> String {
    let raw = std::env::var("USER").unwrap_or_default();
    let mapped: String = raw
        .chars()
        .map(|ch| {
            if ch.is_ascii_alphanumeric() || ch == '-' || ch == '_' {
                ch
            } else {
                '-'
            }
        })
        .collect();
    let trimmed = mapped.trim_start_matches(|c: char| !c.is_ascii_alphanumeric());
    let slug: String = trimmed.chars().take(24).collect();
    if slug.is_empty() {
        "local".to_string()
    } else {
        slug
    }
}

fn resolve_shim_binary(explicit: Option<PathBuf>) -> Result<PathBuf, CoreError> {
    if let Some(path) = explicit {
        return Ok(path);
    }
    let current = std::env::current_exe()
        .map_err(|err| CoreError::Driver(format!("unable to locate current executable: {err}")))?;
    let sibling = current
        .parent()
        .map(|dir| dir.join("fleet-shim"))
        .unwrap_or_else(|| PathBuf::from("fleet-shim"));
    Ok(sibling)
}
